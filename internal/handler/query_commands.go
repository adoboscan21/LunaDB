package handler

import (
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

var (
	errQueryBadRequest   = errors.New("bad query request")
	errQueryUnauthorized = errors.New("unauthorized query access")
)

// =========================================================
// BOUNDED LRU REGEX CACHE (P2-04)
// =========================================================

const maxRegexCacheEntries = 512

type regexLRUEntry struct {
	pattern string
	re      *regexp.Regexp
}

type boundedRegexCache struct {
	mu    sync.Mutex
	ll    *list.List
	items map[string]*list.Element
	cap   int
}

var regexCache = &boundedRegexCache{
	ll:    list.New(),
	items: make(map[string]*list.Element, maxRegexCacheEntries),
	cap:   maxRegexCacheEntries,
}

func getCompiledLikeRegex(likePattern string) (*regexp.Regexp, error) {
	escaped := strings.ReplaceAll(regexp.QuoteMeta(likePattern), "%", ".*")
	regexExpr := "(?i)^" + escaped + "$"

	regexCache.mu.Lock()
	if elem, ok := regexCache.items[regexExpr]; ok {
		regexCache.ll.MoveToFront(elem)
		re := elem.Value.(*regexLRUEntry).re
		regexCache.mu.Unlock()
		return re, nil
	}
	regexCache.mu.Unlock()

	re, err := regexp.Compile(regexExpr)
	if err != nil {
		return nil, err
	}

	regexCache.mu.Lock()
	if elem, ok := regexCache.items[regexExpr]; ok {
		regexCache.ll.MoveToFront(elem)
		regexCache.mu.Unlock()
		return elem.Value.(*regexLRUEntry).re, nil
	}
	if regexCache.ll.Len() >= regexCache.cap {
		oldest := regexCache.ll.Back()
		if oldest != nil {
			regexCache.ll.Remove(oldest)
			delete(regexCache.items, oldest.Value.(*regexLRUEntry).pattern)
		}
	}
	elem := regexCache.ll.PushFront(&regexLRUEntry{pattern: regexExpr, re: re})
	regexCache.items[regexExpr] = elem
	regexCache.mu.Unlock()

	return re, nil
}

// =========================================================
// STRICT BSON CATEGORY COMPARATOR (P1-02)
// =========================================================

type bsonCategory int

const (
	catNil      bsonCategory = 0
	catNumber   bsonCategory = 1
	catString   bsonCategory = 2
	catBool     bsonCategory = 3
	catDateTime bsonCategory = 4
	catOther    bsonCategory = 5

	twoPow63Float = 9223372036854775808.0 // +2^63 exacto en float64
)

func classifyValue(v any) bsonCategory {
	if v == nil {
		return catNil
	}
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return catNumber
	case string:
		return catString
	case bool:
		return catBool
	case time.Time, primitive.DateTime:
		return catDateTime
	default:
		return catOther
	}
}

func asExactNumber(v any) (iVal int64, fVal float64, isInt bool, ok bool) {
	switch n := v.(type) {
	case int:
		return int64(n), 0, true, true
	case int8:
		return int64(n), 0, true, true
	case int16:
		return int64(n), 0, true, true
	case int32:
		return int64(n), 0, true, true
	case int64:
		return n, 0, true, true
	case uint:
		if uint64(n) <= math.MaxInt64 {
			return int64(n), 0, true, true
		}
		return 0, float64(n), false, true
	case uint8:
		return int64(n), 0, true, true
	case uint16:
		return int64(n), 0, true, true
	case uint32:
		return int64(n), 0, true, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), 0, true, true
		}
		return 0, float64(n), false, true
	case float32:
		return 0, float64(n), false, true
	case float64:
		return 0, n, false, true
	default:
		// CERO coerción de string, bool o DateTime a número.
		return 0, 0, false, false
	}
}

func toStrictFloat64(v any) (float64, bool) {
	iVal, fVal, isInt, ok := asExactNumber(v)
	if !ok {
		return 0, false
	}
	if isInt {
		return float64(iVal), true
	}
	return fVal, true
}

func asTimeUTC(v any) (time.Time, bool) {
	switch t := v.(type) {
	case time.Time:
		return t.UTC(), true
	case primitive.DateTime:
		return t.Time().UTC(), true
	default:
		return time.Time{}, false
	}
}

// compareInt64WithFloat64 compara exactamente un int64 contra un float64 sin perder precisión por encima de 2^53.
func compareInt64WithFloat64(i int64, f float64) int {
	if math.IsNaN(f) {
		return 1 // NaN ordena antes de cualquier número finito
	}
	if math.IsInf(f, -1) {
		return 1
	}
	if math.IsInf(f, 1) {
		return -1
	}
	if f >= twoPow63Float {
		// Todo int64 es <= 2^63 - 1 < 2^63
		return -1
	}
	if f < -twoPow63Float {
		// Todo int64 es >= -2^63
		return 1
	}

	intPartF, frac := math.Modf(f)
	intPart := int64(intPartF)
	if i < intPart {
		return -1
	}
	if i > intPart {
		return 1
	}
	if frac > 0 {
		return -1
	}
	if frac < 0 {
		return 1
	}
	return 0
}

func compareNumbersExact(a, b any) int {
	iA, fA, isIntA, _ := asExactNumber(a)
	iB, fB, isIntB, _ := asExactNumber(b)

	switch {
	case isIntA && isIntB:
		if iA < iB {
			return -1
		}
		if iA > iB {
			return 1
		}
		return 0

	case !isIntA && !isIntB:
		nanA, nanB := math.IsNaN(fA), math.IsNaN(fB)
		if nanA && nanB {
			return 0
		}
		if nanA {
			return -1
		}
		if nanB {
			return 1
		}
		if fA < fB {
			return -1
		}
		if fA > fB {
			return 1
		}
		return 0 // -0.0 == +0.0

	case isIntA && !isIntB:
		return compareInt64WithFloat64(iA, fB)

	default: // !isIntA && isIntB
		return -compareInt64WithFloat64(iB, fA)
	}
}

// compareValuesSameCategory compara dos valores solo si pertenecen a la misma categoría BSON.
// Si son de categorías distintas (ej. string "00123" vs int 123), retorna (0, false).
func compareValuesSameCategory(a, b any) (int, bool) {
	catA := classifyValue(a)
	catB := classifyValue(b)
	if catA != catB {
		return 0, false
	}

	switch catA {
	case catNil:
		return 0, true
	case catNumber:
		return compareNumbersExact(a, b), true
	case catString:
		return strings.Compare(a.(string), b.(string)), true
	case catBool:
		bA, bB := a.(bool), b.(bool)
		if bA == bB {
			return 0, true
		}
		if !bA && bB {
			return -1, true
		}
		return 1, true
	case catDateTime:
		tA, _ := asTimeUTC(a)
		tB, _ := asTimeUTC(b)
		msA, msB := tA.UnixMilli(), tB.UnixMilli()
		if msA < msB {
			return -1, true
		}
		if msA > msB {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

// compareForSort provee un orden débil estricto y transitivo total sobre todas las categorías BSON,
// alineado 1:1 con el orden lexicográfico de bytes en index_disk.go:
// Nil < Number < String < Bool < DateTime < Other.
func compareForSort(a, b any) int {
	catA := classifyValue(a)
	catB := classifyValue(b)
	if catA != catB {
		if catA < catB {
			return -1
		}
		return 1
	}
	if catA == catOther {
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
	}
	cmp, _ := compareValuesSameCategory(a, b)
	return cmp
}

// =========================================================
// ENTRADA PRINCIPAL DE CONSULTAS
// =========================================================

// handleCollectionQuery procesa el comando CmdCollectionQuery.
func (h *ConnectionHandler) handleCollectionQuery(r io.Reader, conn net.Conn) {
	collectionName, queryBSONBytes, err := protocol.ReadCollectionQueryCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read COLLECTION_QUERY command payload", "error", err, "remote_addr", remoteAddrString(conn))
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid COLLECTION_QUERY command format", nil)
		return
	}
	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionRead) {
		slog.Warn("Unauthorized query attempt",
			"user", h.AuthenticatedUser,
			"collection", collectionName,
			"remote_addr", remoteAddrString(conn),
		)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have read permission for collection '%s'", collectionName), nil)
		return
	}

	query := queryPool.Get().(*Query)
	defer func() {
		query.Reset()
		queryPool.Put(query)
	}()

	if err := bson.Unmarshal(queryBSONBytes, query); err != nil {
		slog.Warn("Failed to unmarshal query BSON",
			"user", h.AuthenticatedUser,
			"collection", collectionName,
			"error", err,
		)
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid query BSON format", nil)
		return
	}

	if query.MinLSN > 0 {
		if eng := store.GetEngine(); eng != nil {
			if !eng.WaitForLSN(context.Background(), query.MinLSN, 40*time.Millisecond) {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", store.ErrReplicaLagExceeded), store.ErrReplicaLagExceeded)
				return
			}
			if rErr := eng.CheckReadable(); rErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", rErr), rErr)
				return
			}
			if eng.IsReplica() && !h.CollectionManager.CollectionExists(collectionName) {
				_ = h.CollectionManager.InitializeFromDisk()
			}
		}
	}

	if !h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist for query", collectionName), nil)
		return
	}

	if err := h.validateAndAuthorizeQuery(query); err != nil {
		if errors.Is(err, errQueryUnauthorized) {
			h.writeResponse(conn, protocol.StatusUnauthorized, err.Error(), nil)
			return
		}
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	isAggregationOrCount := len(query.Aggregations) > 0 || len(query.GroupBy) > 0 || query.Count || query.Distinct != ""

	// Solo aplicar límite por defecto de 1000 y ORDER BY _id a consultas documentales (jamás truncar COUNT, DISTINCT o agregaciones, P0-13).
	if !isAggregationOrCount {
		maxLimit := 1000
		if query.Limit == nil || *query.Limit > maxLimit {
			query.Limit = &maxLimit
		}
		if len(query.OrderBy) == 0 && query.Search == nil && query.VectorSearch == nil {
			query.OrderBy = []OrderByClause{
				{Field: globalconst.ID, Direction: globalconst.SortAsc},
			}
		}
	}

	queryStart := time.Now()
	results, nextCursor, err := h.processCollectionQueryEx(collectionName, query)
	logSlowQuery(collectionName, time.Since(queryStart), query)
	if err != nil {
		if errors.Is(err, errQueryUnauthorized) {
			h.writeResponse(conn, protocol.StatusUnauthorized, err.Error(), nil)
			return
		}
		if errors.Is(err, errQueryBadRequest) || errors.Is(err, store.ErrInvalidIndexField) {
			h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
			return
		}
		if errors.Is(err, store.ErrTimeout) || errors.Is(err, store.ErrResourceExhausted) || errors.Is(err, store.ErrQuotaExceeded) || errors.Is(err, store.ErrDiskFull) {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", err), err)
			return
		}
		slog.Error("Error processing collection query",
			"user", h.AuthenticatedUser,
			"collection", collectionName,
			"error", err,
		)
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("Failed to execute query: %v", err), nil)
		return
	}

	var responseBytes []byte
	if rawDocs, isRaw := results.([]bson.Raw); isRaw {
		responseBytes = marshalRawResultsEnvelopeWithCursor(rawDocs, nextCursor)
	} else {
		var mErr error
		env := bson.M{"results": results}
		if nextCursor != "" {
			env["next_cursor"] = nextCursor
		}
		responseBytes, mErr = bson.Marshal(env)
		if mErr != nil {
			slog.Error("Error marshalling query results",
				"user", h.AuthenticatedUser,
				"collection", collectionName,
				"error", mErr,
			)
			h.writeResponse(conn, protocol.StatusError, "Failed to marshal query results", nil)
			return
		}
	}

	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Query executed on collection '%s'", collectionName), responseBytes)
}

// marshalRawResultsEnvelope ensambla directamente el documento BSON {"results": [doc0, doc1, ...]}
// a partir de []bson.Raw ya validados en disco, eliminando el ciclo bson.Unmarshal -> bson.M -> bson.Marshal.
func marshalRawResultsEnvelope(rawDocs []bson.Raw) []byte {
	var idxBuf [20]byte
	arrayBodyLen := 0
	validCount := 0
	for _, doc := range rawDocs {
		if len(doc) < 5 {
			continue
		}
		idxBytes := strconv.AppendInt(idxBuf[:0], int64(validCount), 10)
		// 1 (bsontype.EmbeddedDocument) + len(idx) + 1 (0x00) + len(doc)
		arrayBodyLen += 1 + len(idxBytes) + 1 + len(doc)
		validCount++
	}
	arrayLen := 4 + arrayBodyLen + 1
	// 4 (doc len) + 1 (0x04 Array) + len("results") + 1 (0x00) + arrayLen + 1 (0x00)
	totalLen := 4 + 1 + 7 + 1 + arrayLen + 1

	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(totalLen))
	buf[4] = byte(bsontype.Array)
	copy(buf[5:12], "results")
	buf[12] = 0x00
	binary.LittleEndian.PutUint32(buf[13:17], uint32(arrayLen))

	pos := 17
	idx := 0
	for _, doc := range rawDocs {
		if len(doc) < 5 {
			continue
		}
		buf[pos] = byte(bsontype.EmbeddedDocument)
		pos++
		idxBytes := strconv.AppendInt(idxBuf[:0], int64(idx), 10)
		copy(buf[pos:], idxBytes)
		pos += len(idxBytes)
		buf[pos] = 0x00
		pos++
		copy(buf[pos:], doc)
		pos += len(doc)
		idx++
	}
	buf[pos] = 0x00   // fin del array "results"
	buf[pos+1] = 0x00 // fin del documento envolvente
	return buf
}

func (h *ConnectionHandler) validateAndAuthorizeQuery(query *Query) error {
	if query.Offset < 0 {
		return fmt.Errorf("%w: offset cannot be negative (%d)", errQueryBadRequest, query.Offset)
	}
	if query.Limit != nil && *query.Limit < 0 {
		return fmt.Errorf("%w: limit cannot be negative (%d)", errQueryBadRequest, *query.Limit)
	}

	for _, ob := range query.OrderBy {
		if strings.TrimSpace(ob.Field) == "" {
			return fmt.Errorf("%w: order_by field cannot be empty", errQueryBadRequest)
		}
		dir := strings.ToLower(strings.TrimSpace(ob.Direction))
		if dir != "" && dir != globalconst.SortAsc && dir != globalconst.SortDesc {
			return fmt.Errorf("%w: invalid sort direction '%s'", errQueryBadRequest, ob.Direction)
		}
	}

	for alias, agg := range query.Aggregations {
		if strings.TrimSpace(alias) == "" || strings.TrimSpace(agg.Field) == "" {
			return fmt.Errorf("%w: aggregation alias and field cannot be empty", errQueryBadRequest)
		}
		switch agg.Func {
		case globalconst.AggCount, globalconst.AggSum, globalconst.AggAvg, globalconst.AggMin, globalconst.AggMax:
		default:
			return fmt.Errorf("%w: unsupported aggregation function '%s'", errQueryBadRequest, agg.Func)
		}
	}

	for _, lk := range query.Lookups {
		if err := ValidateUserCollectionName(lk.FromCollection); err != nil {
			return fmt.Errorf("%w: invalid lookup target collection '%s': %v", errQueryUnauthorized, lk.FromCollection, err)
		}
		if !h.hasPermission(lk.FromCollection, globalconst.PermissionRead) {
			return fmt.Errorf("%w: UNAUTHORIZED: You do not have read permission for lookup collection '%s'", errQueryUnauthorized, lk.FromCollection)
		}
		if strings.TrimSpace(lk.LocalField) == "" || strings.TrimSpace(lk.ForeignField) == "" || strings.TrimSpace(lk.As) == "" {
			return fmt.Errorf("%w: lookup requires non-empty localField, foreignField, and as", errQueryBadRequest)
		}
	}

	if err := validateFilterRegexes(query.Filter); err != nil {
		return err
	}
	if err := validateFilterRegexes(query.Having); err != nil {
		return err
	}
	if err := validateHybridSearchClauses(query); err != nil {
		return err
	}

	return nil
}

func validateFilterRegexes(filter map[string]any) error {
	if len(filter) == 0 {
		return nil
	}
	for _, logicalKey := range []string{globalconst.OpAnd, globalconst.OpOr} {
		if rawList, exists := filter[logicalKey]; exists {
			for _, elem := range asSlice(rawList) {
				if subMap, ok := asMap(elem); ok {
					if err := validateFilterRegexes(subMap); err != nil {
						return err
					}
				}
			}
		}
	}
	if notRaw, exists := filter[globalconst.OpNot]; exists {
		if subMap, ok := asMap(notRaw); ok {
			if err := validateFilterRegexes(subMap); err != nil {
				return err
			}
		}
	}
	if op, ok := filter["op"].(string); ok && op == globalconst.OpLike {
		if pat, isStr := filter["value"].(string); isStr {
			if _, err := getCompiledLikeRegex(pat); err != nil {
				return fmt.Errorf("%w: invalid LIKE pattern: %v", errQueryBadRequest, err)
			}
		}
	}
	return nil
}

func safePreallocCap(requested int) int {
	if requested <= 0 {
		return 0
	}
	return min(requested, 4096)
}

func applyDistinctPostProcessing(values []any, query *Query) []any {
	if len(query.OrderBy) > 0 {
		desc := strings.EqualFold(query.OrderBy[0].Direction, globalconst.SortDesc)
		sort.Slice(values, func(i, j int) bool {
			cmp := compareForSort(values[i], values[j])
			if desc {
				return cmp > 0
			}
			return cmp < 0
		})
	}
	offset := min(max(query.Offset, 0), len(values))
	values = values[offset:]
	if query.Limit != nil && *query.Limit >= 0 && *query.Limit < len(values) {
		values = values[:*query.Limit]
	}
	return values
}

func applyAggregatedPostProcessing(rows []bson.M, query *Query) []bson.M {
	if len(query.OrderBy) > 0 && len(rows) > 1 {
		sort.Slice(rows, func(i, j int) bool {
			for _, ob := range query.OrderBy {
				valA, _ := getNestedValue(rows[i], ob.Field)
				valB, _ := getNestedValue(rows[j], ob.Field)
				cmp := compareForSort(valA, valB)
				if cmp != 0 {
					if strings.EqualFold(ob.Direction, globalconst.SortDesc) {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}
	offset := min(max(query.Offset, 0), len(rows))
	rows = rows[offset:]
	if query.Limit != nil && *query.Limit >= 0 && *query.Limit < len(rows) {
		rows = rows[:*query.Limit]
	}
	return rows
}

func (h *ConnectionHandler) processCollectionQuery(collectionName string, query *Query) (any, error) {
	res, _, err := h.processCollectionQueryEx(collectionName, query)
	return res, err
}

func (h *ConnectionHandler) processCollectionQueryEx(collectionName string, query *Query) (any, string, error) {
	colStore := h.CollectionManager.GetCollection(collectionName)
	return h.processCollectionQueryWithStoreEx(collectionName, colStore, query)
}

func (h *ConnectionHandler) processCollectionQueryWithStore(collectionName string, colStore store.DataStore, query *Query) (any, error) {
	res, _, err := h.processCollectionQueryWithStoreEx(collectionName, colStore, query)
	return res, err
}

func (h *ConnectionHandler) processCollectionQueryWithStoreEx(collectionName string, colStore store.DataStore, query *Query) (any, string, error) {
	return h.processCollectionQueryWithContextEx(context.Background(), collectionName, colStore, query)
}

func (h *ConnectionHandler) processCollectionQueryWithContextEx(parentCtx context.Context, collectionName string, colStore store.DataStore, query *Query) (any, string, error) {
	budget := newQueryBudget(parentCtx, query)
	defer budget.Close()

	if query.Explain {
		res, err := h.explainQuery(collectionName, colStore, query)
		return res, "", err
	}

	// 0. NATIVE FULL-TEXT (BM25) & VECTOR (HNSW) HYBRID SEARCH (v2.2+)
	if query.Search != nil || query.VectorSearch != nil {
		return h.executeHybridSearchQuery(budget, colStore, query)
	}

	// 1. INDEX-ONLY SCAN: DISTINCT sin filtro
	if query.Distinct != "" && len(query.Filter) == 0 {
		if distinctVals, ok := colStore.GetDistinctValues(query.Distinct); ok {
			return applyDistinctPostProcessing(distinctVals, query), "", nil
		}
	}

	// 2. INDEX-ONLY SCAN: GROUP BY simple con solo COUNT(*)
	if len(query.GroupBy) == 1 && !strings.Contains(query.GroupBy[0], ".") && len(query.Filter) == 0 && len(query.Having) == 0 {
		isOnlyCountStar := len(query.Aggregations) > 0
		for _, agg := range query.Aggregations {
			if agg.Func != globalconst.AggCount || agg.Field != "*" {
				isOnlyCountStar = false
				break
			}
		}
		if isOnlyCountStar {
			if groupedCounts, ok := colStore.GetGroupedCount(query.GroupBy[0]); ok {
				results := make([]bson.M, 0, len(groupedCounts))
				for val, count := range groupedCounts {
					row := bson.M{query.GroupBy[0]: val}
					for aggName := range query.Aggregations {
						row[aggName] = count
					}
					results = append(results, row)
				}
				return applyAggregatedPostProcessing(results, query), "", nil
			}
		}
	}

	// 3. LOCK-FREE PARALLEL STREAMING AGGREGATION (zero mutexes during Pebble scan!)
	isPureAggregation := len(query.Filter) == 0 && len(query.Lookups) == 0 && len(query.Projection) == 0 &&
		(len(query.Aggregations) > 0 || len(query.GroupBy) > 0) && query.Distinct == "" && !query.Count
	if isPureAggregation {
		if eng := store.GetEngine(); eng != nil {
			releaseAnalytical, semErr := eng.AcquireAnalyticalScan(budget.ctx)
			if semErr != nil {
				return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, semErr)
			}
			defer releaseAnalytical()
		}
		rows, err := h.streamAggregationsLockFree(budget, colStore, query)
		if err != nil {
			return nil, "", err
		}
		return applyAggregatedPostProcessing(rows, query), "", nil
	}

	// Memoizador de cardinalidad por consulta usando la identidad real del mapa (uintptr) para evitar escaneos redundantes (P2-03).
	cardCache := make(map[uintptr]int)
	const maxInt = int(^uint(0) >> 1)

	isAggregationOrCount := len(query.Aggregations) > 0 || len(query.GroupBy) > 0 || query.Count || query.Distinct != ""
	if isAggregationOrCount {
		if eng := store.GetEngine(); eng != nil {
			releaseAnalytical, semErr := eng.AcquireAnalyticalScan(budget.ctx)
			if semErr != nil {
				return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, semErr)
			}
			defer releaseAnalytical()
		}
	}
	canShortCircuit := query.Limit != nil && !isAggregationOrCount && len(query.OrderBy) == 0

	var limitTarget int
	if canShortCircuit {
		// Evitar overflow entero si Offset es enorme.
		if *query.Limit > maxInt-query.Offset {
			limitTarget = maxInt
		} else {
			limitTarget = *query.Limit + query.Offset
		}
	}

	var paginatedRaw []bson.Raw
	var nextCursor string
	usedFastPath := false

	// 3.5. COMPOSITE, COVERING & KEYSET CURSOR INDEX FAST PATH (O(log N) seek + zero NSData reads when covering!)
	if !isAggregationOrCount {
		var cursorIdxName string
		var afterKey []byte
		if query.AfterCursor != "" {
			var cErr error
			cursorIdxName, afterKey, cErr = decodeKeysetCursor(query.AfterCursor)
			if cErr != nil {
				return nil, "", cErr
			}
		}
		plan, planErr := planCompositeIndexScan(colStore, query, cursorIdxName)
		if planErr != nil {
			return nil, "", planErr
		}
		if plan != nil {
			res, nc, handled, execErr := h.executeCompositeIndexPlan(budget, colStore, query, plan, afterKey)
			if execErr != nil {
				return nil, "", execErr
			}
			if handled {
				if plan.IsCovering {
					return res, nc, nil
				}
				paginatedRaw = res.([]bson.Raw)
				nextCursor = nc
				usedFastPath = true
			}
		}
	}

	// Permite reutilizar llaves ya obtenidas en el sondeo rápido (1 solo escaneo de índice en igualdad / LIKE prefijo).
	var precomputedKeys []string
	var hasPrecomputedKeys bool
	var precomputedRemaining map[string]any

	// 4. OPTIMIZACIÓN DE PAGINACIÓN PROFUNDA: B-TREE ORDER SCAN FAST PATH + INDEX-ONLY OFFSET SKIPPING (P2-02)
	if !usedFastPath && len(query.OrderBy) == 1 && !isAggregationOrCount {
		orderField := query.OrderBy[0].Field
		isDesc := strings.EqualFold(query.OrderBy[0].Direction, globalconst.SortDesc)

		if colStore.HasIndex(orderField) {
			orderBounds, residualFilter := extractOrderFieldBounds(query.Filter, orderField)

			if orderBounds.empty {
				paginatedRaw = []bson.Raw{}
				usedFastPath = true
			} else if len(residualFilter) == 0 {
				// El filtro (vacío o 100% acotado sobre orderField) se satisface íntegramente con el índice:
				// saltar OFFSET directamente en el K-Way Merge sin leer ni descomprimir documentos del bucket principal.
				limit := -1
				if query.Limit != nil {
					limit = *query.Limit
				}
				if limit == 0 {
					paginatedRaw = []bson.Raw{}
					usedFastPath = true
				} else {
					offset := query.Offset
					seenKeys := make(map[string]struct{}, safePreallocCap(offset+max(limit, 0)))
					var targetKeys []string
					if limit > 0 {
						targetKeys = make([]string, 0, safePreallocCap(limit))
					}
					matchCount := 0
					stoppedEarly := false
					var memErr error

					streamFn := func(cb func(string) bool) (bool, error) {
						if orderBounds.hasBounds {
							return colStore.StreamByIndexRangeContext(budget.ctx, orderField, orderBounds.low, orderBounds.high, orderBounds.lInc, orderBounds.hInc, isDesc, cb)
						}
						return colStore.StreamByIndexContext(budget.ctx, orderField, isDesc, cb)
					}

					streamOk, sErr := streamFn(func(key string) bool {
						if _, seen := seenKeys[key]; seen {
							return true
						}
						if err := budget.AddMem(int64(len(key) + 32)); err != nil {
							memErr = err
							return false
						}
						seenKeys[key] = struct{}{}
						matchCount++
						if matchCount > offset {
							targetKeys = append(targetKeys, key)
							if limit != -1 && len(targetKeys) >= limit {
								stoppedEarly = true
								return false
							}
						}
						return true
					})
					if memErr != nil {
						return nil, "", memErr
					}
					if sErr != nil {
						if errors.Is(sErr, context.DeadlineExceeded) || errors.Is(sErr, context.Canceled) {
							return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, sErr)
						}
						return nil, "", sErr
					}
					if streamOk {
						if len(targetKeys) > 0 {
							fetchedDocs := colStore.GetMany(targetKeys)
							paginatedRaw = make([]bson.Raw, 0, len(targetKeys))
							for _, k := range targetKeys {
								if vBytes, found := fetchedDocs[k]; found {
									if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
										return nil, "", err
									}
									paginatedRaw = append(paginatedRaw, bson.Raw(vBytes))
								}
							}
						} else {
							paginatedRaw = []bson.Raw{}
						}

						// Si una eliminación concurrente borró alguna llave entre el índice y GetMany,
						// ejecutar respaldo con verificación viva para garantizar exactitud de LIMIT/OFFSET.
						if stoppedEarly && limit != -1 && len(paginatedRaw) < limit {
							paginatedRaw = make([]bson.Raw, 0, safePreallocCap(limit))
							seenFallback := make(map[string]struct{}, safePreallocCap(offset+limit))
							liveCount := 0
							_, fbErr := streamFn(func(key string) bool {
								if _, seen := seenFallback[key]; seen {
									return true
								}
								if err := budget.AddMem(int64(len(key) + 32)); err != nil {
									memErr = err
									return false
								}
								seenFallback[key] = struct{}{}
								vBytes, found := colStore.Get(key)
								if !found {
									return true
								}
								liveCount++
								if liveCount > offset {
									if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
										memErr = err
										return false
									}
									paginatedRaw = append(paginatedRaw, bson.Raw(vBytes))
									if len(paginatedRaw) >= limit {
										return false
									}
								}
								return true
							})
							if memErr != nil {
								return nil, "", memErr
							}
							if fbErr != nil {
								if errors.Is(fbErr, context.DeadlineExceeded) || errors.Is(fbErr, context.Canceled) {
									return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, fbErr)
								}
								return nil, "", fbErr
							}
						}
						usedFastPath = true
					}
				}
			} else {
				// El filtro tiene predicados residuales fuera de orderField.
				// Sondeo de 1 sola pasada para filtros simples indexados (=, IS_NULL, LIKE prefijo):
				// si caben en <= 5000 llaves, evitamos el doble escaneo IndexCount + Lookup.
				useOrderScan := false
				if keys, rem, handled, truncated, lErr := h.trySinglePassCappedLookupContext(budget.ctx, colStore, query.Filter, 5000); lErr != nil {
					if errors.Is(lErr, context.DeadlineExceeded) || errors.Is(lErr, context.Canceled) {
						return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, lErr)
					}
					return nil, "", lErr
				} else if handled {
					if truncated {
						useOrderScan = true
					} else {
						precomputedKeys = keys
						precomputedRemaining = rem
						hasPrecomputedKeys = true
					}
				} else {
					filterCost := h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
					if filterCost > 5000 || filterCost == maxInt {
						useOrderScan = true
					}
				}

				if useOrderScan {
					limit := -1
					if query.Limit != nil {
						limit = *query.Limit
					}
					if limit == 0 {
						paginatedRaw = []bson.Raw{}
						usedFastPath = true
					} else {
						offset := query.Offset
						matchCount := 0
						seenKeys := make(map[string]struct{})
						compiledEvaluator := h.compileFilter(residualFilter)

						// Micro-batched point reads (GetMany) over Pebble storage.
						const fetchChunkSize = 128
						pendingKeys := make([]string, 0, fetchChunkSize)
						done := false
						var memErr error

						flushPending := func() bool {
							if len(pendingKeys) == 0 {
								return true
							}
							fetched := colStore.GetMany(pendingKeys)
							for _, k := range pendingKeys {
								vBytes, found := fetched[k]
								if !found {
									continue
								}
								rawDoc := bson.Raw(vBytes)
								if !compiledEvaluator(rawDoc) {
									continue
								}
								matchCount++
								if matchCount > offset {
									if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
										memErr = err
										done = true
										pendingKeys = pendingKeys[:0]
										return false
									}
									paginatedRaw = append(paginatedRaw, rawDoc)
									if limit != -1 && len(paginatedRaw) >= limit {
										done = true
										pendingKeys = pendingKeys[:0]
										return false
									}
								}
							}
							pendingKeys = pendingKeys[:0]
							return true
						}

						streamFn := func(cb func(string) bool) (bool, error) {
							if orderBounds.hasBounds {
								return colStore.StreamByIndexRangeContext(budget.ctx, orderField, orderBounds.low, orderBounds.high, orderBounds.lInc, orderBounds.hInc, isDesc, cb)
							}
							return colStore.StreamByIndexContext(budget.ctx, orderField, isDesc, cb)
						}

						streamOk, sErr := streamFn(func(key string) bool {
							if _, seen := seenKeys[key]; seen {
								return true
							}
							if err := budget.AddMem(int64(len(key) + 32)); err != nil {
								memErr = err
								return false
							}
							seenKeys[key] = struct{}{}
							pendingKeys = append(pendingKeys, key)
							if len(pendingKeys) >= fetchChunkSize {
								return flushPending()
							}
							return true
						})
						if memErr != nil {
							return nil, "", memErr
						}
						if sErr != nil {
							if errors.Is(sErr, context.DeadlineExceeded) || errors.Is(sErr, context.Canceled) {
								return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, sErr)
							}
							return nil, "", sErr
						}
						if streamOk {
							if !done {
								flushPending()
								if memErr != nil {
									return nil, "", memErr
								}
							}
							usedFastPath = true
						}
					}
				}
			}
		}
	}

	var finalRawResults []bson.Raw

	if !usedFastPath {
		var candidateKeys []string
		var usedIndex bool
		var remainingFilter map[string]any

		if hasPrecomputedKeys {
			candidateKeys = precomputedKeys
			usedIndex = true
			remainingFilter = precomputedRemaining
		} else {
			_, hasOr := query.Filter[globalconst.OpOr]

			if canShortCircuit && hasOr {
				usedIndex = false
				remainingFilter = query.Filter
			} else {
				var candErr error
				candidateKeys, usedIndex, remainingFilter, candErr = h.findCandidateKeysFromFilterContext(budget.ctx, colStore, query.Filter, cardCache)
				if candErr != nil {
					if errors.Is(candErr, context.DeadlineExceeded) || errors.Is(candErr, context.Canceled) {
						return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, candErr)
					}
					return nil, "", candErr
				}
			}
		}

		compiledEvaluator := h.compileFilter(remainingFilter)

		if usedIndex {
			if err := budget.AddMem(int64(len(candidateKeys)) * 40); err != nil {
				return nil, "", err
			}
			uniqueKeys := make(map[string]struct{}, len(candidateKeys))
			dedupedKeys := make([]string, 0, len(candidateKeys))
			for _, k := range candidateKeys {
				if _, exists := uniqueKeys[k]; !exists {
					uniqueKeys[k] = struct{}{}
					dedupedKeys = append(dedupedKeys, k)
				}
			}
			candidateKeys = dedupedKeys
			numKeys := len(candidateKeys)
			needFilter := len(remainingFilter) > 0

			if numKeys == 0 {
				finalRawResults = []bson.Raw{}
			} else if query.Count && len(query.Aggregations) == 0 && len(query.GroupBy) == 0 {
				// Streaming O(1) RAM indexed COUNT(*) without materializing finalRawResults!
				const batchChunk = 512
				matchedCount := 0
				for start := 0; start < numKeys; start += batchChunk {
					if err := budget.CheckCtx(); err != nil {
						return nil, "", err
					}
					runtime.Gosched()
					end := min(start+batchChunk, numKeys)
					chunk := candidateKeys[start:end]
					if !needFilter {
						fetched := colStore.GetMany(chunk)
						matchedCount += len(fetched)
						continue
					}
					fetched := colStore.GetMany(chunk)
					for idx, k := range chunk {
						if idx > 0 && idx&255 == 0 {
							if err := budget.CheckCtx(); err != nil {
								return nil, "", err
							}
							runtime.Gosched()
						}
						if vBytes, found := fetched[k]; found && compiledEvaluator(bson.Raw(vBytes)) {
							matchedCount++
						}
					}
				}
				return bson.M{globalconst.AggCount: matchedCount}, "", nil
			} else if !isAggregationOrCount && len(query.OrderBy) > 0 && !canShortCircuit {
				// Stream indexed matches directly into externalSorter so allow_disk_use spills early within max_query_memory_mb!
				sorter, sErr := newExternalSorter(budget, query.OrderBy)
				if sErr != nil {
					return nil, "", sErr
				}
				defer sorter.Cleanup()

				const batchChunk = 512
				for start := 0; start < numKeys; start += batchChunk {
					if err := budget.CheckCtx(); err != nil {
						return nil, "", err
					}
					runtime.Gosched()
					end := min(start+batchChunk, numKeys)
					chunk := candidateKeys[start:end]
					fetched := colStore.GetMany(chunk)
					for idx, k := range chunk {
						if idx > 0 && idx&255 == 0 {
							if err := budget.CheckCtx(); err != nil {
								return nil, "", err
							}
							runtime.Gosched()
						}
						if vBytes, found := fetched[k]; found {
							rawDoc := bson.Raw(vBytes)
							if !needFilter || compiledEvaluator(rawDoc) {
								if err := sorter.Add(rawDoc); err != nil {
									return nil, "", err
								}
							}
						}
					}
				}
				sortedPage, finErr := sorter.Finalize(query.Offset, query.Limit)
				if finErr != nil {
					return nil, "", finErr
				}
				paginatedRaw = sortedPage
				usedFastPath = true
			} else if !canShortCircuit {
				const batchChunk = 512
				initCap := safePreallocCap(numKeys)
				finalRawResults = make([]bson.Raw, 0, initCap)

				for start := 0; start < numKeys; start += batchChunk {
					if err := budget.CheckCtx(); err != nil {
						return nil, "", err
					}
					runtime.Gosched()
					end := min(start+batchChunk, numKeys)
					chunk := candidateKeys[start:end]
					fetched := colStore.GetMany(chunk)
					for idx, k := range chunk {
						if idx > 0 && idx&255 == 0 {
							if err := budget.CheckCtx(); err != nil {
								return nil, "", err
							}
							runtime.Gosched()
						}
						if vBytes, found := fetched[k]; found {
							rawDoc := bson.Raw(vBytes)
							if !needFilter || compiledEvaluator(rawDoc) {
								if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
									return nil, "", err
								}
								finalRawResults = append(finalRawResults, rawDoc)
							}
						}
					}
				}
			} else {
				initCap := safePreallocCap(limitTarget)
				finalRawResults = make([]bson.Raw, 0, initCap)
				const batchChunk = 128

				for start := 0; start < numKeys && len(finalRawResults) < limitTarget; start += batchChunk {
					if err := budget.CheckCtx(); err != nil {
						return nil, "", err
					}
					end := min(start+batchChunk, numKeys)
					chunk := candidateKeys[start:end]
					fetched := colStore.GetMany(chunk)
					for _, k := range chunk {
						if vBytes, found := fetched[k]; found {
							rawDoc := bson.Raw(vBytes)
							if !needFilter || compiledEvaluator(rawDoc) {
								if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
									return nil, "", err
								}
								finalRawResults = append(finalRawResults, rawDoc)
								if len(finalRawResults) >= limitTarget {
									break
								}
							}
						}
					}
				}
			}
		} else {
			// O(1) RAM streaming COUNT(*) when unindexed filter has no GROUP BY / aggregations
			if query.Count && len(query.Aggregations) == 0 && len(query.GroupBy) == 0 {
				matchedCount := 0
				scanErr := colStore.StreamAllContext(budget.ctx, func(_ string, vBytes []byte) bool {
					if compiledEvaluator(bson.Raw(vBytes)) {
						matchedCount++
					}
					return true
				})
				if scanErr != nil {
					if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
						return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
					}
					return nil, "", scanErr
				}
				return bson.M{globalconst.AggCount: matchedCount}, "", nil
			}

			// Streaming External K-Way Merge Sort directly during unindexed scan when ORDER BY is present!
			if !isAggregationOrCount && len(query.OrderBy) > 0 {
				sorter, sErr := newExternalSorter(budget, query.OrderBy)
				if sErr != nil {
					return nil, "", sErr
				}
				defer sorter.Cleanup()

				var sortAddErr error
				scanErr := colStore.StreamAllContext(budget.ctx, func(_ string, vBytes []byte) bool {
					rawDoc := bson.Raw(vBytes)
					if compiledEvaluator(rawDoc) {
						safeCopy := make([]byte, len(vBytes))
						copy(safeCopy, vBytes)
						if err := sorter.Add(bson.Raw(safeCopy)); err != nil {
							sortAddErr = err
							return false
						}
					}
					return true
				})
				if sortAddErr != nil {
					return nil, "", sortAddErr
				}
				if scanErr != nil {
					if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
						return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
					}
					return nil, "", scanErr
				}
				sortedPage, finErr := sorter.Finalize(query.Offset, query.Limit)
				if finErr != nil {
					return nil, "", finErr
				}
				paginatedRaw = sortedPage
				usedFastPath = true
			} else {
				initCap := 256
				if canShortCircuit {
					initCap = safePreallocCap(limitTarget)
				}
				finalRawResults = make([]bson.Raw, 0, initCap)

				var memErr error
				scanErr := colStore.StreamAllContext(budget.ctx, func(_ string, vBytes []byte) bool {
					rawDoc := bson.Raw(vBytes)
					if compiledEvaluator(rawDoc) {
						if canShortCircuit && len(finalRawResults) >= limitTarget {
							return false
						}
						if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
							memErr = err
							return false
						}
						safeCopy := make([]byte, len(vBytes))
						copy(safeCopy, vBytes)
						finalRawResults = append(finalRawResults, bson.Raw(safeCopy))
						if canShortCircuit && len(finalRawResults) >= limitTarget {
							return false
						}
					}
					return true
				})
				if memErr != nil {
					return nil, "", memErr
				}
				if scanErr != nil {
					if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
						return nil, "", fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
					}
					return nil, "", scanErr
				}
			}
		}

		if !usedFastPath {
			// DISTINCT filtrado
			if query.Distinct != "" {
				distinctKeys := make(map[string]struct{})
				var resultList []any
				parsedPath := strings.Split(query.Distinct, ".")
				var keyBuf []byte

				for _, raw := range finalRawResults {
					rv, err := raw.LookupErr(parsedPath...)
					if err != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
						continue
					}
					keyBuf, val := appendCanonicalGroupValue(keyBuf[:0], rv)
					if val == nil {
						continue
					}
					token := string(keyBuf)
					if _, seen := distinctKeys[token]; !seen {
						distinctKeys[token] = struct{}{}
						resultList = append(resultList, val)
					}
				}
				return applyDistinctPostProcessing(resultList, query), "", nil
			}

			// COUNT(*)
			if query.Count && len(query.Aggregations) == 0 && len(query.GroupBy) == 0 {
				return bson.M{globalconst.AggCount: len(finalRawResults)}, "", nil
			}

			// Agregaciones / GROUP BY filtrados
			if len(query.Aggregations) > 0 || len(query.GroupBy) > 0 {
				rows, err := h.performRawAggregations(budget, finalRawResults, query)
				if err != nil {
					return nil, "", err
				}
				return applyAggregatedPostProcessing(rows, query), "", nil
			}

			// Ordenamiento (en RAM o External K-Way Merge Sort si allow_disk_use=true) y paginación
			if len(query.OrderBy) > 0 {
				sorter, sErr := newExternalSorter(budget, query.OrderBy)
				if sErr != nil {
					return nil, "", sErr
				}
				defer sorter.Cleanup()
				for i, raw := range finalRawResults {
					if i&255 == 0 {
						if err := budget.CheckCtx(); err != nil {
							return nil, "", err
						}
						if i > 0 {
							runtime.Gosched()
						}
					}
					if err := sorter.Add(raw); err != nil {
						return nil, "", err
					}
				}
				sortedPage, finErr := sorter.Finalize(query.Offset, query.Limit)
				if finErr != nil {
					return nil, "", finErr
				}
				paginatedRaw = sortedPage
			} else {
				paginatedRaw = finalRawResults
				offset := min(max(query.Offset, 0), len(paginatedRaw))
				paginatedRaw = paginatedRaw[offset:]
				if query.Limit != nil && *query.Limit >= 0 && *query.Limit < len(paginatedRaw) {
					paginatedRaw = paginatedRaw[:*query.Limit]
				}
			}
		}
	}

	// --- ZERO-COPY RAW BSON FAST PATH (sin Lookups ni Projection) ---
	if len(query.Lookups) == 0 && len(query.Projection) == 0 {
		if paginatedRaw == nil {
			return []bson.Raw{}, nextCursor, nil
		}
		return paginatedRaw, nextCursor, nil
	}

	// --- LATE UNMARSHAL ---
	finalDocs := make([]bson.M, 0, len(paginatedRaw))
	for _, raw := range paginatedRaw {
		var doc bson.M
		if err := bson.Unmarshal(raw, &doc); err == nil && doc != nil {
			finalDocs = append(finalDocs, doc)
		}
	}

	// --- SAFE RBAC-VALIDATED 1-TO-N JOINS (LOOKUPS) ---
	if len(query.Lookups) > 0 {
		if err := h.executeLookups(budget, finalDocs, query.Lookups); err != nil {
			return nil, "", err
		}
	}

	// --- PROJECTION ---
	if len(query.Projection) > 0 {
		projectedResults := make([]bson.M, 0, len(finalDocs))
		for _, fullDoc := range finalDocs {
			projectedDoc := make(bson.M)
			for _, fieldPath := range query.Projection {
				if value, ok := getNestedValue(fullDoc, fieldPath); ok {
					setNestedValue(projectedDoc, fieldPath, value)
				}
			}
			projectedResults = append(projectedResults, projectedDoc)
		}
		return projectedResults, nextCursor, nil
	}

	return finalDocs, nextCursor, nil
}

// =========================================================
// SAFE 1-TO-N & CHAINED LOOKUPS (P0-02, P0-14, P1-05)
// =========================================================

// joinKeyToken genera un token string comparable para cualquier valor escalar BSON (evitando panics por slices/mapas).
func joinKeyToken(val any) (string, bool) {
	switch classifyValue(val) {
	case catNumber:
		var buf [17]byte
		buf[0] = 'n'
		iVal, fVal, isInt, _ := asExactNumber(val)
		if isInt {
			f := float64(iVal)
			var delta int64
			if f >= twoPow63Float {
				delta = (iVal - math.MaxInt64) - 1
			} else {
				delta = iVal - int64(f)
			}
			binary.BigEndian.PutUint64(buf[1:9], math.Float64bits(normalizeZero(f)))
			binary.BigEndian.PutUint64(buf[9:17], uint64(delta))
		} else {
			if math.IsNaN(fVal) {
				return "n:NaN", true
			}
			binary.BigEndian.PutUint64(buf[1:9], math.Float64bits(normalizeZero(fVal)))
			binary.BigEndian.PutUint64(buf[9:17], 0)
		}
		return string(buf[:]), true

	case catString:
		return "s:" + val.(string), true

	case catBool:
		if val.(bool) {
			return "b:1", true
		}
		return "b:0", true

	case catDateTime:
		t, _ := asTimeUTC(val)
		var buf [10]byte
		buf[0] = 't'
		buf[1] = ':'
		binary.BigEndian.PutUint64(buf[2:10], uint64(t.UnixMilli()))
		return string(buf[:]), true

	default:
		return "", false
	}
}

func normalizeZero(f float64) float64 {
	if f == 0 {
		return 0
	}
	return f
}

// extractScalarJoinTargets extrae uno o múltiples valores escalares (ej. cuando localField atraviesa un lookup 1-a-N previo).
func extractScalarJoinTargets(doc bson.M, fieldPath string) []any {
	val, ok := getNestedValue(doc, fieldPath)
	if !ok || val == nil {
		return nil
	}
	switch v := val.(type) {
	case bson.A:
		out := make([]any, 0, len(v))
		for _, elem := range v {
			if _, ok := joinKeyToken(elem); ok {
				out = append(out, elem)
			}
		}
		return out
	case []any:
		out := make([]any, 0, len(v))
		for _, elem := range v {
			if _, ok := joinKeyToken(elem); ok {
				out = append(out, elem)
			}
		}
		return out
	default:
		if _, ok := joinKeyToken(val); ok {
			return []any{val}
		}
		return nil
	}
}

func (h *ConnectionHandler) executeLookups(budget *queryBudget, finalDocs []bson.M, lookups []LookupClause) error {
	totalFanout := 0
	for _, lookupSpec := range lookups {
		if err := budget.CheckCtx(); err != nil {
			return err
		}
		if err := ValidateUserCollectionName(lookupSpec.FromCollection); err != nil {
			return fmt.Errorf("%w: invalid lookup collection '%s': %v", errQueryUnauthorized, lookupSpec.FromCollection, err)
		}
		if !h.hasPermission(lookupSpec.FromCollection, globalconst.PermissionRead) {
			return fmt.Errorf("%w: UNAUTHORIZED: You do not have read permission for lookup collection '%s'", errQueryUnauthorized, lookupSpec.FromCollection)
		}

		if len(finalDocs) == 0 {
			continue
		}

		if !h.CollectionManager.CollectionExists(lookupSpec.FromCollection) {
			for i := range finalDocs {
				finalDocs[i][lookupSpec.As] = []bson.M{}
			}
			continue
		}

		foreignColStore := h.CollectionManager.GetCollection(lookupSpec.FromCollection)

		// Recolectar todos los valores locales únicos indexados por su token seguro (sin usar map[any] que causa panic).
		tokenToSampleVal := make(map[string]any)
		docTokens := make([][]string, len(finalDocs))

		for i := range finalDocs {
			targets := extractScalarJoinTargets(finalDocs[i], lookupSpec.LocalField)
			for _, tVal := range targets {
				if tok, ok := joinKeyToken(tVal); ok {
					docTokens[i] = append(docTokens[i], tok)
					if _, exists := tokenToSampleVal[tok]; !exists {
						tokenToSampleVal[tok] = tVal
					}
				}
			}
		}

		if len(tokenToSampleVal) == 0 {
			for i := range finalDocs {
				finalDocs[i][lookupSpec.As] = []bson.M{}
			}
			continue
		}

		tokenToDocs := make(map[string][]bson.M, len(tokenToSampleVal))

		if lookupSpec.ForeignField == globalconst.ID {
			neededForeignIDs := make([]string, 0, len(tokenToSampleVal))
			tokenToID := make(map[string]string, len(tokenToSampleVal))
			for tok, sampleVal := range tokenToSampleVal {
				if idStr, isStr := sampleVal.(string); isStr && idStr != "" {
					tokenToID[tok] = idStr
					neededForeignIDs = append(neededForeignIDs, idStr)
				}
			}
			fetchedBytes := foreignColStore.GetMany(neededForeignIDs)
			for tok, fID := range tokenToID {
				if rawBytes, exists := fetchedBytes[fID]; exists {
					if err := budget.AddMem(int64(len(rawBytes)*2 + 128)); err != nil {
						return err
					}
					var fDoc bson.M
					if err := bson.Unmarshal(rawBytes, &fDoc); err == nil && fDoc != nil {
						tokenToDocs[tok] = []bson.M{fDoc}
					}
				}
			}
		} else if foreignColStore.HasIndex(lookupSpec.ForeignField) {
			neededIDsMap := make(map[string]struct{})
			tokenToForeignIDs := make(map[string][]string, len(tokenToSampleVal))

			for tok, sampleVal := range tokenToSampleVal {
				fKeys, used, lErr := foreignColStore.LookupContext(budget.ctx, lookupSpec.ForeignField, sampleVal)
				if lErr != nil {
					if errors.Is(lErr, context.DeadlineExceeded) || errors.Is(lErr, context.Canceled) {
						return fmt.Errorf("%w: %v", store.ErrTimeout, lErr)
					}
					return lErr
				}
				if used && len(fKeys) > 0 {
					if err := budget.AddMem(int64(len(fKeys)) * 32); err != nil {
						return err
					}
					sort.Strings(fKeys)
					dedup := make([]string, 0, len(fKeys))
					for idx, fk := range fKeys {
						if idx == 0 || fk != fKeys[idx-1] {
							dedup = append(dedup, fk)
							neededIDsMap[fk] = struct{}{}
						}
					}
					tokenToForeignIDs[tok] = dedup
				}
			}

			neededIDs := make([]string, 0, len(neededIDsMap))
			for id := range neededIDsMap {
				neededIDs = append(neededIDs, id)
			}
			fetchedBytes := foreignColStore.GetMany(neededIDs)
			decodedForeign := make(map[string]bson.M, len(fetchedBytes))
			for id, rawBytes := range fetchedBytes {
				if err := budget.AddMem(int64(len(rawBytes)*2 + 128)); err != nil {
					return err
				}
				var fDoc bson.M
				if err := bson.Unmarshal(rawBytes, &fDoc); err == nil && fDoc != nil {
					decodedForeign[id] = fDoc
				}
			}

			for tok, fIDs := range tokenToForeignIDs {
				matched := make([]bson.M, 0, len(fIDs))
				for _, id := range fIDs {
					if fDoc, ok := decodedForeign[id]; ok {
						matched = append(matched, fDoc)
					}
				}
				tokenToDocs[tok] = matched
			}
		} else {
			// Hash Join seguro en memoria cuando el campo foráneo no tiene índice secundario.
			var joinMemErr error
			scanErr := foreignColStore.StreamAllContext(budget.ctx, func(_ string, vBytes []byte) bool {
				fVal, ok := getRawValue(bson.Raw(vBytes), lookupSpec.ForeignField)
				if !ok || fVal == nil {
					return true
				}
				tok, ok := joinKeyToken(fVal)
				if !ok {
					return true
				}
				if _, needed := tokenToSampleVal[tok]; !needed {
					return true
				}
				if err := budget.AddMem(int64(len(vBytes)*2 + 128)); err != nil {
					joinMemErr = err
					return false
				}
				var fDoc bson.M
				if err := bson.Unmarshal(vBytes, &fDoc); err == nil && fDoc != nil {
					tokenToDocs[tok] = append(tokenToDocs[tok], fDoc)
				}
				return true
			})
			if joinMemErr != nil {
				return joinMemErr
			}
			if scanErr != nil {
				if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
					return fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
				}
				return scanErr
			}
		}

		// Ensamblar resultado 1-a-N como []bson.M (coherente con models.go y encadenable con getNestedValue).
		for i := range finalDocs {
			joined := make([]bson.M, 0)
			seenDocIDs := make(map[string]struct{})
			for _, tok := range docTokens[i] {
				for _, fDoc := range tokenToDocs[tok] {
					if idStr, hasID := fDoc[globalconst.ID].(string); hasID && idStr != "" {
						if _, dup := seenDocIDs[idStr]; dup {
							continue
						}
						seenDocIDs[idStr] = struct{}{}
					}
					totalFanout++
					if budget != nil && budget.maxFanout > 0 && totalFanout > budget.maxFanout {
						return fmt.Errorf("%w: lookup fanout exceeded limit (%d joined documents)", store.ErrResourceExhausted, budget.maxFanout)
					}
					joined = append(joined, fDoc)
				}
			}
			finalDocs[i][lookupSpec.As] = joined
		}
	}
	return nil
}

// =========================================================
// QUERY OPTIMIZER, BOUNDED ORDER SCAN & CI LIKE PREFIX INDEX
// =========================================================

type orderRangeBounds struct {
	hasBounds bool
	low       any
	high      any
	lInc      bool
	hInc      bool
	empty     bool
}

func isValidRangeBoundValue(v any) bool {
	cat := classifyValue(v)
	if cat == catNil || cat == catOther {
		return false
	}
	if cat == catNumber {
		if _, f, isInt, ok := asExactNumber(v); !ok || (!isInt && math.IsNaN(f)) {
			return false
		}
	}
	return true
}

func intersectOrderBounds(cur *orderRangeBounds, low, high any, lInc, hInc bool) bool {
	var newCat bsonCategory
	if low != nil {
		if !isValidRangeBoundValue(low) {
			return false
		}
		newCat = classifyValue(low)
	}
	if high != nil {
		if !isValidRangeBoundValue(high) {
			return false
		}
		hCat := classifyValue(high)
		if newCat == 0 {
			newCat = hCat
		} else if newCat != hCat {
			return false
		}
	}
	if newCat == 0 {
		return false
	}

	if cur.hasBounds {
		var curCat bsonCategory
		if cur.low != nil {
			curCat = classifyValue(cur.low)
		} else if cur.high != nil {
			curCat = classifyValue(cur.high)
		}
		if curCat != 0 && curCat != newCat {
			cur.empty = true
			return true
		}
	}

	if low != nil {
		if cur.low == nil {
			cur.low = low
			cur.lInc = lInc
		} else {
			cmp, ok := compareValuesSameCategory(low, cur.low)
			if !ok {
				cur.empty = true
				return true
			}
			if cmp > 0 || (cmp == 0 && !lInc) {
				cur.low = low
				cur.lInc = lInc
			}
		}
	}

	if high != nil {
		if cur.high == nil {
			cur.high = high
			cur.hInc = hInc
		} else {
			cmp, ok := compareValuesSameCategory(high, cur.high)
			if !ok {
				cur.empty = true
				return true
			}
			if cmp < 0 || (cmp == 0 && !hInc) {
				cur.high = high
				cur.hInc = hInc
			}
		}
	}

	cur.hasBounds = true
	if cur.low != nil && cur.high != nil {
		cmp, ok := compareValuesSameCategory(cur.low, cur.high)
		if !ok || cmp > 0 || (cmp == 0 && (!cur.lInc || !cur.hInc)) {
			cur.empty = true
		}
	}
	return true
}

func absorbLeafOrderBound(leaf map[string]any, orderField string, cur *orderRangeBounds) bool {
	if _, hasNot := leaf[globalconst.OpNot]; hasNot {
		return false
	}
	if _, hasAnd := leaf[globalconst.OpAnd]; hasAnd {
		return false
	}
	if _, hasOr := leaf[globalconst.OpOr]; hasOr {
		return false
	}
	field, fieldOk := leaf["field"].(string)
	op, opOk := leaf["op"].(string)
	if !fieldOk || !opOk || field != orderField {
		return false
	}
	val := leaf["value"]
	switch op {
	case globalconst.OpGreaterThan:
		return intersectOrderBounds(cur, val, nil, false, false)
	case globalconst.OpGreaterThanOrEqual:
		return intersectOrderBounds(cur, val, nil, true, false)
	case globalconst.OpLessThan:
		return intersectOrderBounds(cur, nil, val, false, false)
	case globalconst.OpLessThanOrEqual:
		return intersectOrderBounds(cur, nil, val, false, true)
	case globalconst.OpEqual:
		return intersectOrderBounds(cur, val, val, true, true)
	case globalconst.OpBetween:
		bounds := asSlice(val)
		if len(bounds) != 2 {
			return false
		}
		return intersectOrderBounds(cur, bounds[0], bounds[1], true, true)
	default:
		return false
	}
}

// extractOrderFieldBounds extrae límites de rango/igualdad sobre orderField (directos o dentro de un AND)
// y devuelve el filtro residual que no quedó cubierto por el índice de ordenamiento.
func extractOrderFieldBounds(filter map[string]any, orderField string) (orderRangeBounds, map[string]any) {
	var bounds orderRangeBounds
	if len(filter) == 0 {
		return bounds, nil
	}

	if absorbLeafOrderBound(filter, orderField, &bounds) {
		return bounds, nil
	}

	if andRaw, hasAnd := filter[globalconst.OpAnd]; hasAnd && len(filter) == 1 {
		andConditions := asSlice(andRaw)
		if len(andConditions) > 0 {
			remaining := make(bson.A, 0, len(andConditions))
			absorbedAny := false
			for i, cond := range andConditions {
				condMap, ok := asMap(cond)
				if !ok {
					remaining = append(remaining, cond)
					continue
				}
				andConditions[i] = condMap
				if absorbLeafOrderBound(condMap, orderField, &bounds) {
					absorbedAny = true
				} else {
					remaining = append(remaining, condMap)
				}
			}
			if absorbedAny {
				if len(remaining) == 0 {
					return bounds, nil
				}
				if len(remaining) == 1 {
					if singleMap, ok := asMap(remaining[0]); ok {
						return bounds, singleMap
					}
				}
				return bounds, map[string]any{globalconst.OpAnd: remaining}
			}
		}
	}

	return bounds, filter
}

// extractLikePrefix extrae el prefijo literal inicial de un patrón LIKE (antes del primer '%').
// Si el patrón empieza con '%' o está vacío, devuelve ok=false (no acelerable por prefijo B-Tree).
func extractLikePrefix(pattern string) (prefix string, isPurePrefix bool, ok bool) {
	if pattern == "" {
		return "", false, false
	}
	pctIdx := strings.IndexByte(pattern, '%')
	if pctIdx == 0 {
		return "", false, false
	}
	if pctIdx == -1 {
		return pattern, false, true
	}
	return pattern[:pctIdx], pctIdx == len(pattern)-1, true
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func asciiEqualLower(s, lowerNeedle string) bool {
	if len(s) != len(lowerNeedle) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerNeedle[i] {
			return false
		}
	}
	return true
}

func asciiContainsLower(s, lowerNeedle string) bool {
	n := len(lowerNeedle)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	firstLow := lowerNeedle[0]
	firstUp := firstLow
	if firstLow >= 'a' && firstLow <= 'z' {
		firstUp = firstLow - ('a' - 'A')
	}
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c == firstLow || c == firstUp {
			if asciiEqualLower(s[i:i+n], lowerNeedle) {
				return true
			}
		}
	}
	return false
}

// buildFastLikeMatcher construye un evaluador LIKE libre de regex (0 asignaciones en ASCII)
// para los patrones comunes (exact, prefix%, %suffix, %contains%) manteniendo 100% equivalencia
// con (?i)^...$ (incluida exclusión de '\n' y equivalencia unicode.SimpleFold).
func buildFastLikeMatcher(pattern string) (func(string) bool, bool) {
	if strings.IndexByte(pattern, '\n') >= 0 {
		return nil, false
	}
	pctCount := strings.Count(pattern, "%")
	switch {
	case pctCount == 0:
		folded := store.CanonicalCaseFold(pattern)
		if isASCIIString(pattern) {
			return func(s string) bool {
				if strings.IndexByte(s, '\n') >= 0 {
					return false
				}
				if isASCIIString(s) {
					return asciiEqualLower(s, folded)
				}
				return store.CanonicalCaseFold(s) == folded
			}, true
		}
		return func(s string) bool {
			return strings.IndexByte(s, '\n') < 0 && store.CanonicalCaseFold(s) == folded
		}, true

	case pctCount == 1 && strings.HasSuffix(pattern, "%"):
		raw := pattern[:len(pattern)-1]
		folded := store.CanonicalCaseFold(raw)
		if isASCIIString(raw) {
			return func(s string) bool {
				if strings.IndexByte(s, '\n') >= 0 {
					return false
				}
				if isASCIIString(s) {
					return len(s) >= len(folded) && asciiEqualLower(s[:len(folded)], folded)
				}
				return strings.HasPrefix(store.CanonicalCaseFold(s), folded)
			}, true
		}
		return func(s string) bool {
			return strings.IndexByte(s, '\n') < 0 && strings.HasPrefix(store.CanonicalCaseFold(s), folded)
		}, true

	case pctCount == 1 && strings.HasPrefix(pattern, "%"):
		raw := pattern[1:]
		folded := store.CanonicalCaseFold(raw)
		if isASCIIString(raw) {
			return func(s string) bool {
				if strings.IndexByte(s, '\n') >= 0 {
					return false
				}
				if isASCIIString(s) {
					return len(s) >= len(folded) && asciiEqualLower(s[len(s)-len(folded):], folded)
				}
				return strings.HasSuffix(store.CanonicalCaseFold(s), folded)
			}, true
		}
		return func(s string) bool {
			return strings.IndexByte(s, '\n') < 0 && strings.HasSuffix(store.CanonicalCaseFold(s), folded)
		}, true

	case pctCount == 2 && strings.HasPrefix(pattern, "%") && strings.HasSuffix(pattern, "%"):
		raw := pattern[1 : len(pattern)-1]
		if raw == "" {
			return func(s string) bool { return strings.IndexByte(s, '\n') < 0 }, true
		}
		folded := store.CanonicalCaseFold(raw)
		if isASCIIString(raw) {
			return func(s string) bool {
				if strings.IndexByte(s, '\n') >= 0 {
					return false
				}
				if isASCIIString(s) {
					return asciiContainsLower(s, folded)
				}
				return strings.Contains(store.CanonicalCaseFold(s), folded)
			}, true
		}
		return func(s string) bool {
			return strings.IndexByte(s, '\n') < 0 && strings.Contains(store.CanonicalCaseFold(s), folded)
		}, true

	default:
		return nil, false
	}
}

// trySinglePassCappedLookup ejecuta en una sola pasada (sin IndexCount previo) filtros simples indexados
// (=, IS_NULL, LIKE prefijo), evitando el doble escaneo B-Tree en la ruta más caliente de consultas.
func (h *ConnectionHandler) trySinglePassCappedLookup(
	colStore store.DataStore,
	filter map[string]any,
	maxKeys int,
) (keys []string, remainingFilter map[string]any, handled bool, truncated bool) {
	keys, remainingFilter, handled, truncated, _ = h.trySinglePassCappedLookupContext(context.Background(), colStore, filter, maxKeys)
	return keys, remainingFilter, handled, truncated
}

func (h *ConnectionHandler) trySinglePassCappedLookupContext(
	ctx context.Context,
	colStore store.DataStore,
	filter map[string]any,
	maxKeys int,
) (keys []string, remainingFilter map[string]any, handled bool, truncated bool, err error) {
	if len(filter) == 0 {
		return nil, nil, false, false, nil
	}
	if _, hasAnd := filter[globalconst.OpAnd]; hasAnd {
		return nil, nil, false, false, nil
	}
	if _, hasOr := filter[globalconst.OpOr]; hasOr {
		return nil, nil, false, false, nil
	}
	_, hasNot := filter[globalconst.OpNot]
	field, fieldOk := filter["field"].(string)
	op, opOk := filter["op"].(string)
	if !fieldOk || !opOk || !colStore.HasIndex(field) {
		return nil, nil, false, false, nil
	}
	value := filter["value"]

	switch op {
	case globalconst.OpEqual:
		var lookupVal any
		if value == nil {
			lookupVal = store.IndexNull()
		} else {
			lookupVal = value
		}
		foundKeys, used, trunc, lErr := colStore.LookupCappedContext(ctx, field, lookupVal, maxKeys+1)
		if lErr != nil {
			return nil, nil, false, false, lErr
		}
		if !used {
			return nil, nil, false, false, nil
		}
		if trunc {
			return nil, nil, true, true, nil
		}
		if hasNot {
			return foundKeys, filter, true, false, nil
		}
		return foundKeys, nil, true, false, nil

	case globalconst.OpIsNull:
		foundKeys, used, trunc, lErr := colStore.LookupCappedContext(ctx, field, store.IndexNull(), maxKeys+1)
		if lErr != nil {
			return nil, nil, false, false, lErr
		}
		if !used {
			return nil, nil, false, false, nil
		}
		if trunc {
			return nil, nil, true, true, nil
		}
		if hasNot {
			return foundKeys, filter, true, false, nil
		}
		return foundKeys, nil, true, false, nil

	case globalconst.OpLike:
		strVal, isStr := value.(string)
		if !isStr {
			return nil, nil, false, false, nil
		}
		prefix, _, ok := extractLikePrefix(strVal)
		if !ok {
			return nil, nil, false, false, nil
		}
		foundKeys, used, trunc, lErr := colStore.LookupPrefixCICappedContext(ctx, field, prefix, maxKeys+1)
		if lErr != nil {
			return nil, nil, false, false, lErr
		}
		if !used {
			return nil, nil, false, false, nil
		}
		if trunc {
			return nil, nil, true, true, nil
		}
		return foundKeys, filter, true, false, nil
	}

	return nil, nil, false, false, nil
}

func (h *ConnectionHandler) findCandidateKeysFromFilter(
	colStore store.DataStore,
	filter map[string]any,
	cardCache map[uintptr]int,
) (keys []string, usedIndex bool, remainingFilter map[string]any) {
	keys, usedIndex, remainingFilter, _ = h.findCandidateKeysFromFilterContext(context.Background(), colStore, filter, cardCache)
	return keys, usedIndex, remainingFilter
}

func (h *ConnectionHandler) findCandidateKeysFromFilterContext(
	ctx context.Context,
	colStore store.DataStore,
	filter map[string]any,
	cardCache map[uintptr]int,
) (keys []string, usedIndex bool, remainingFilter map[string]any, err error) {
	if ctx != nil {
		if cErr := ctx.Err(); cErr != nil {
			return nil, false, filter, cErr
		}
	}
	if len(filter) == 0 {
		return nil, false, filter, nil
	}

	hasExtraTopKeys := func(allowedKey string) bool {
		for k := range filter {
			if k != allowedKey {
				return true
			}
		}
		return false
	}

	if orRaw, exists := filter[globalconst.OpOr]; exists {
		orConditions := asSlice(orRaw)
		if len(orConditions) > 0 {
			unionKeys := make(map[string]struct{})
			allConditionsAreIndexable := true
			hasAnyRemainingFilter := hasExtraTopKeys(globalconst.OpOr)

			for i, cond := range orConditions {
				condMap, isMap := asMap(cond)
				if !isMap {
					allConditionsAreIndexable = false
					break
				}
				orConditions[i] = condMap
				subKeys, subIndexUsed, subRemainingFilter, subErr := h.findCandidateKeysFromFilterContext(ctx, colStore, condMap, cardCache)
				if subErr != nil {
					return nil, false, filter, subErr
				}
				if !subIndexUsed {
					allConditionsAreIndexable = false
					break
				}
				if len(subRemainingFilter) > 0 {
					hasAnyRemainingFilter = true
				}
				for _, key := range subKeys {
					unionKeys[key] = struct{}{}
				}
			}

			if allConditionsAreIndexable {
				finalKeys := make([]string, 0, len(unionKeys))
				for k := range unionKeys {
					finalKeys = append(finalKeys, k)
				}
				if hasAnyRemainingFilter {
					return finalKeys, true, filter, nil
				}
				return finalKeys, true, nil, nil
			}
		}
	}

	if andRaw, exists := filter[globalconst.OpAnd]; exists {
		andConditions := asSlice(andRaw)
		if len(andConditions) > 0 {
			const maxInt = int(^uint(0) >> 1)
			bestIdx := -1
			minCost := maxInt

			for i, cond := range andConditions {
				condMap, isMap := asMap(cond)
				if !isMap {
					continue
				}
				andConditions[i] = condMap
				cost := h.estimateFilterCardinalityCached(colStore, condMap, cardCache)
				if cost < minCost {
					minCost = cost
					bestIdx = i
				}
			}

			if bestIdx != -1 && minCost != maxInt {
				bestCond, _ := asMap(andConditions[bestIdx])
				subKeys, subIndexUsed, subRemainingFilter, subErr := h.findCandidateKeysFromFilterContext(ctx, colStore, bestCond, cardCache)
				if subErr != nil {
					return nil, false, filter, subErr
				}

				if subIndexUsed {
					if hasExtraTopKeys(globalconst.OpAnd) {
						return subKeys, true, filter, nil
					}
					nonIndexedConditions := make(bson.A, 0, len(andConditions))
					if len(subRemainingFilter) > 0 {
						nonIndexedConditions = append(nonIndexedConditions, subRemainingFilter)
					}
					for i, cond := range andConditions {
						if i != bestIdx {
							nonIndexedConditions = append(nonIndexedConditions, cond)
						}
					}
					if len(nonIndexedConditions) == 0 {
						return subKeys, true, nil, nil
					}
					return subKeys, true, map[string]any{globalconst.OpAnd: nonIndexedConditions}, nil
				}
			}
			return nil, false, filter, nil
		}
	}

	// Si el filtro también contiene 'not', no podemos descartar el filtro restante tras usar un índice simple.
	_, hasNotSibling := filter[globalconst.OpNot]

	field, fieldOk := filter["field"].(string)
	op, opOk := filter["op"].(string)
	value := filter["value"]

	if fieldOk && opOk && colStore.HasIndex(field) {
		var foundKeys []string
		var used bool
		var lErr error
		keepFilterForPostCheck := hasNotSibling

		switch op {
		case globalconst.OpEqual:
			if value == nil {
				foundKeys, used, lErr = colStore.LookupContext(ctx, field, store.IndexNull())
			} else {
				foundKeys, used, lErr = colStore.LookupContext(ctx, field, value)
			}

		case globalconst.OpIsNull:
			foundKeys, used, lErr = colStore.LookupContext(ctx, field, store.IndexNull())

		case globalconst.OpIn:
			values := asSlice(value)
			if values != nil {
				unionKeys := make(map[string]struct{})
				allLookupable := true
				for _, v := range values {
					var lookupKeys []string
					var ok bool
					if v == nil {
						lookupKeys, ok, lErr = colStore.LookupContext(ctx, field, store.IndexNull())
					} else {
						lookupKeys, ok, lErr = colStore.LookupContext(ctx, field, v)
					}
					if lErr != nil {
						return nil, false, filter, lErr
					}
					if !ok {
						allLookupable = false
						break
					}
					for _, key := range lookupKeys {
						unionKeys[key] = struct{}{}
					}
				}
				if allLookupable {
					foundKeys = make([]string, 0, len(unionKeys))
					for k := range unionKeys {
						foundKeys = append(foundKeys, k)
					}
					used = true
				}
			}

		case globalconst.OpGreaterThan:
			foundKeys, used, lErr = colStore.LookupRangeContext(ctx, field, value, nil, false, false)

		case globalconst.OpGreaterThanOrEqual:
			foundKeys, used, lErr = colStore.LookupRangeContext(ctx, field, value, nil, true, false)

		case globalconst.OpLessThan:
			foundKeys, used, lErr = colStore.LookupRangeContext(ctx, field, nil, value, false, false)

		case globalconst.OpLessThanOrEqual:
			foundKeys, used, lErr = colStore.LookupRangeContext(ctx, field, nil, value, false, true)

		case globalconst.OpBetween:
			bounds := asSlice(value)
			if len(bounds) == 2 {
				foundKeys, used, lErr = colStore.LookupRangeContext(ctx, field, bounds[0], bounds[1], true, true)
			}

		case globalconst.OpLike:
			if strVal, isStr := value.(string); isStr {
				if prefix, _, ok := extractLikePrefix(strVal); ok {
					foundKeys, used, _, lErr = colStore.LookupPrefixCICappedContext(ctx, field, prefix, 0)
					if used {
						keepFilterForPostCheck = true
					}
				}
			}
		}

		if lErr != nil {
			return nil, false, filter, lErr
		}
		if used {
			if keepFilterForPostCheck {
				return foundKeys, true, filter, nil
			}
			return foundKeys, true, nil, nil
		}
	}

	return nil, false, filter, nil
}

// =========================================================
// UNIFIED FILTER COMPILER (P0-12, P0-14, P0-15)
// =========================================================

func (h *ConnectionHandler) compileFilter(filter map[string]any) func(bson.Raw) bool {
	if len(filter) == 0 {
		return func(bson.Raw) bool { return true }
	}

	var predicates []func(bson.Raw) bool

	if andRaw, exists := filter[globalconst.OpAnd]; exists {
		andConditions := asSlice(andRaw)
		compiledConds := make([]func(bson.Raw) bool, 0, len(andConditions))
		for _, cond := range andConditions {
			condMap, isM := asMap(cond)
			if !isM {
				compiledConds = append(compiledConds, func(bson.Raw) bool { return false })
				continue
			}
			compiledConds = append(compiledConds, h.compileFilter(condMap))
		}
		predicates = append(predicates, func(doc bson.Raw) bool {
			for _, fn := range compiledConds {
				if !fn(doc) {
					return false
				}
			}
			return true
		})
	}

	if orRaw, exists := filter[globalconst.OpOr]; exists {
		orConditions := asSlice(orRaw)
		compiledConds := make([]func(bson.Raw) bool, 0, len(orConditions))
		for _, cond := range orConditions {
			condMap, isM := asMap(cond)
			if !isM {
				continue
			}
			compiledConds = append(compiledConds, h.compileFilter(condMap))
		}
		predicates = append(predicates, func(doc bson.Raw) bool {
			for _, fn := range compiledConds {
				if fn(doc) {
					return true
				}
			}
			return false
		})
	}

	if notRaw, exists := filter[globalconst.OpNot]; exists {
		notMap, isM := asMap(notRaw)
		if !isM {
			predicates = append(predicates, func(bson.Raw) bool { return false })
		} else {
			inner := h.compileFilter(notMap)
			predicates = append(predicates, func(doc bson.Raw) bool {
				return !inner(doc)
			})
		}
	}

	field, fieldOk := filter["field"].(string)
	op, opOk := filter["op"].(string)
	if fieldOk || opOk {
		if !fieldOk || !opOk || field == "" {
			predicates = append(predicates, func(bson.Raw) bool { return false })
		} else {
			value := filter["value"]
			predicates = append(predicates, compileLeafCondition(strings.Split(field, "."), op, value))
		}
	}

	if len(predicates) == 0 {
		return func(bson.Raw) bool { return false }
	}
	if len(predicates) == 1 {
		return predicates[0]
	}
	return func(doc bson.Raw) bool {
		for _, fn := range predicates {
			if !fn(doc) {
				return false
			}
		}
		return true
	}
}

func decodeRawValueForPredicate(val bson.RawValue) (any, bool) {
	if val.Type == bsontype.Null || val.Type == bsontype.Undefined {
		return nil, false
	}
	switch val.Type {
	case bsontype.Double:
		return val.Double(), true
	case bsontype.String:
		return val.StringValue(), true
	case bsontype.Int32:
		return int64(val.Int32()), true
	case bsontype.Int64:
		return val.Int64(), true
	case bsontype.Boolean:
		return val.Boolean(), true
	case bsontype.DateTime:
		return val.Time().UTC(), true
	default:
		// Return bson.RawValue so classifyValue returns catOther (never coercing EmbeddedDocument/Array/Binary to catString).
		return val, true
	}
}

// evalScalarOrMultikey evaluates a scalar predicate against either a scalar BSON field or any element of a BSON Array (Multikey parity).
func evalScalarOrMultikey(doc bson.Raw, keys []string, matchFn func(itemVal any, exists bool) bool) bool {
	rawVal, err := doc.LookupErr(keys...)
	if err != nil || rawVal.Type == bsontype.Null || rawVal.Type == bsontype.Undefined {
		return matchFn(nil, false)
	}
	if rawVal.Type == bsontype.Array {
		elems, aErr := rawVal.Array().Values()
		if aErr != nil {
			return false
		}
		if len(elems) == 0 {
			return matchFn(nil, false)
		}
		for _, el := range elems {
			v, ok := decodeRawValueForPredicate(el)
			if matchFn(v, ok) {
				return true
			}
		}
		return false
	}
	v, ok := decodeRawValueForPredicate(rawVal)
	return matchFn(v, ok)
}

func compileLeafCondition(keys []string, op string, value any) func(bson.Raw) bool {
	switch op {
	case globalconst.OpIsNull:
		return func(doc bson.Raw) bool {
			rawVal, err := doc.LookupErr(keys...)
			return err != nil || rawVal.Type == bsontype.Null || rawVal.Type == bsontype.Undefined
		}

	case globalconst.OpIsNotNull:
		return func(doc bson.Raw) bool {
			rawVal, err := doc.LookupErr(keys...)
			return err == nil && rawVal.Type != bsontype.Null && rawVal.Type != bsontype.Undefined
		}

	case globalconst.OpEqual:
		return func(doc bson.Raw) bool {
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return value == nil
				}
				if value == nil {
					return false
				}
				cmp, comparable := compareValuesSameCategory(itemVal, value)
				return comparable && cmp == 0
			})
		}

	case globalconst.OpNotEqual:
		return func(doc bson.Raw) bool {
			rawVal, err := doc.LookupErr(keys...)
			if err != nil || rawVal.Type == bsontype.Null || rawVal.Type == bsontype.Undefined {
				return false
			}
			if rawVal.Type == bsontype.Array {
				elems, aErr := rawVal.Array().Values()
				if aErr != nil {
					return false
				}
				for _, el := range elems {
					v, ok := decodeRawValueForPredicate(el)
					if !ok {
						if value == nil {
							return false
						}
						continue
					}
					if value != nil {
						if cmp, comparable := compareValuesSameCategory(v, value); comparable && cmp == 0 {
							return false
						}
					}
				}
				return true
			}
			itemVal, exists := decodeRawValueForPredicate(rawVal)
			if !exists {
				return false
			}
			if value == nil {
				return true
			}
			cmp, comparable := compareValuesSameCategory(itemVal, value)
			if !comparable {
				return true
			}
			return cmp != 0
		}

	case globalconst.OpGreaterThan:
		return func(doc bson.Raw) bool {
			if value == nil {
				return false
			}
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				cmp, comparable := compareValuesSameCategory(itemVal, value)
				return comparable && cmp > 0
			})
		}

	case globalconst.OpGreaterThanOrEqual:
		return func(doc bson.Raw) bool {
			if value == nil {
				return false
			}
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				cmp, comparable := compareValuesSameCategory(itemVal, value)
				return comparable && cmp >= 0
			})
		}

	case globalconst.OpLessThan:
		return func(doc bson.Raw) bool {
			if value == nil {
				return false
			}
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				cmp, comparable := compareValuesSameCategory(itemVal, value)
				return comparable && cmp < 0
			})
		}

	case globalconst.OpLessThanOrEqual:
		return func(doc bson.Raw) bool {
			if value == nil {
				return false
			}
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				cmp, comparable := compareValuesSameCategory(itemVal, value)
				return comparable && cmp <= 0
			})
		}

	case globalconst.OpBetween:
		bounds := asSlice(value)
		if len(bounds) != 2 || bounds[0] == nil || bounds[1] == nil {
			return func(bson.Raw) bool { return false }
		}
		b0, b1 := bounds[0], bounds[1]
		return func(doc bson.Raw) bool {
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				cLow, okLow := compareValuesSameCategory(itemVal, b0)
				if !okLow || cLow < 0 {
					return false
				}
				cHigh, okHigh := compareValuesSameCategory(itemVal, b1)
				return okHigh && cHigh <= 0
			})
		}

	case globalconst.OpIn:
		valuesList := asSlice(value)
		if len(valuesList) == 0 {
			return func(bson.Raw) bool { return false }
		}
		return func(doc bson.Raw) bool {
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					for _, v := range valuesList {
						if v == nil {
							return true
						}
					}
					return false
				}
				for _, v := range valuesList {
					if v == nil {
						continue
					}
					if cmp, ok := compareValuesSameCategory(itemVal, v); ok && cmp == 0 {
						return true
					}
				}
				return false
			})
		}

	case globalconst.OpLike:
		pattern, isStrPattern := value.(string)
		if !isStrPattern {
			return func(bson.Raw) bool { return false }
		}
		// Caminos rápidos sin regex (0 asignaciones en ASCII) con semántica 100% idéntica a (?i)^...$ (incl. exclusión de '\n').
		if fastMatcher, ok := buildFastLikeMatcher(pattern); ok {
			return func(doc bson.Raw) bool {
				return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
					if !exists {
						return false
					}
					s, isS := itemVal.(string)
					return isS && fastMatcher(s)
				})
			}
		}
		re, err := getCompiledLikeRegex(pattern)
		if err != nil || re == nil {
			slog.Warn("Error compiling LIKE regex", "pattern", pattern, "error", err)
			return func(bson.Raw) bool { return false }
		}
		return func(doc bson.Raw) bool {
			return evalScalarOrMultikey(doc, keys, func(itemVal any, exists bool) bool {
				if !exists {
					return false
				}
				s, isS := itemVal.(string)
				return isS && re.MatchString(s)
			})
		}

	default:
		return func(bson.Raw) bool { return false }
	}
}

func (h *ConnectionHandler) matchFilter(itemBSON []byte, filter map[string]any) bool {
	if len(filter) == 0 {
		return true
	}
	return h.compileFilter(filter)(bson.Raw(itemBSON))
}

func lookupTypedRawValue(doc bson.Raw, keys []string) (any, bool) {
	val, err := doc.LookupErr(keys...)
	if err != nil {
		return nil, false
	}
	return decodeRawValueForPredicate(val)
}

func getRawValue(doc bson.Raw, path string) (any, bool) {
	return lookupTypedRawValue(doc, strings.Split(path, "."))
}

// =========================================================
// NESTED PATH TRAVERSAL (SUPPORTS bson.M, []bson.M, bson.Raw)
// =========================================================

func getNestedValue(data map[string]any, path string) (any, bool) {
	return traverseNestedValue(data, strings.Split(path, "."))
}

func traverseNestedValue(current any, parts []string) (any, bool) {
	for idx, part := range parts {
		if current == nil {
			return nil, false
		}

		switch typed := current.(type) {
		case bson.M:
			val, found := typed[part]
			if !found {
				return nil, false
			}
			current = val

		case map[string]any:
			val, found := typed[part]
			if !found {
				return nil, false
			}
			current = val

		case bson.Raw:
			return lookupTypedRawValue(typed, parts[idx:])

		case []bson.M:
			if len(typed) == 0 {
				return nil, false
			}
			if len(typed) == 1 {
				return traverseNestedValue(typed[0], parts[idx:])
			}
			projectedSlice := make([]any, 0, len(typed))
			for _, subDoc := range typed {
				if subVal, ok := traverseNestedValue(subDoc, parts[idx:]); ok {
					projectedSlice = append(projectedSlice, subVal)
				}
			}
			if len(projectedSlice) == 0 {
				return nil, false
			}
			return projectedSlice, true

		case bson.A:
			if len(typed) == 0 {
				return nil, false
			}
			if len(typed) == 1 {
				return traverseNestedValue(typed[0], parts[idx:])
			}
			projectedSlice := make([]any, 0, len(typed))
			for _, subElem := range typed {
				if subVal, ok := traverseNestedValue(subElem, parts[idx:]); ok {
					projectedSlice = append(projectedSlice, subVal)
				}
			}
			if len(projectedSlice) == 0 {
				return nil, false
			}
			return projectedSlice, true

		case []any:
			if len(typed) == 0 {
				return nil, false
			}
			if len(typed) == 1 {
				return traverseNestedValue(typed[0], parts[idx:])
			}
			projectedSlice := make([]any, 0, len(typed))
			for _, subElem := range typed {
				if subVal, ok := traverseNestedValue(subElem, parts[idx:]); ok {
					projectedSlice = append(projectedSlice, subVal)
				}
			}
			if len(projectedSlice) == 0 {
				return nil, false
			}
			return projectedSlice, true

		default:
			return nil, false
		}
	}

	return current, true
}

func setNestedValue(data map[string]any, path string, value any) {
	parts := strings.Split(path, ".")
	currentMap := data

	for i, key := range parts {
		if i == len(parts)-1 {
			currentMap[key] = value
			return
		}

		if _, ok := currentMap[key]; !ok {
			currentMap[key] = make(bson.M)
		}

		switch next := currentMap[key].(type) {
		case bson.M:
			currentMap = next
		case map[string]any:
			currentMap = next
		default:
			fresh := make(bson.M)
			currentMap[key] = fresh
			currentMap = fresh
		}
	}
}

// =========================================================
// SORTING & TOP-K HEAP
// =========================================================

type SortItem struct {
	Raw    bson.Raw
	Values []any
}

type RawResultHeap struct {
	items   []SortItem
	orderBy []OrderByClause
}

func (h *RawResultHeap) Len() int      { return len(h.items) }
func (h *RawResultHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *RawResultHeap) Push(x any)    { h.items = append(h.items, x.(SortItem)) }
func (h *RawResultHeap) Pop() any {
	old := h.items
	n := len(old)
	item := old[n-1]
	h.items = old[:n-1]
	return item
}
func (h *RawResultHeap) Less(i, j int) bool { return !h.LessItem(h.items[i], h.items[j]) }

func (h *RawResultHeap) LessItem(a, b SortItem) bool {
	for idx, ob := range h.orderBy {
		cmp := compareForSort(a.Values[idx], b.Values[idx])
		if cmp != 0 {
			if strings.EqualFold(ob.Direction, globalconst.SortDesc) {
				return cmp > 0
			}
			return cmp < 0
		}
	}
	return false
}

func sortRawResults(results []SortItem, orderBy []OrderByClause) {
	sort.Slice(results, func(i, j int) bool {
		for idx, ob := range orderBy {
			cmp := compareForSort(results[i].Values[idx], results[j].Values[idx])
			if cmp != 0 {
				if strings.EqualFold(ob.Direction, globalconst.SortDesc) {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return false
	})
}

// =========================================================
// AGGREGATIONS & CANONICAL COLLISION-FREE GROUPING (P1-04, P2-11)
// =========================================================

type aggOp struct {
	Alias      string
	Func       string
	Field      string
	ParsedPath []string
}

type aggAccumulator struct {
	GroupValues  []any
	NonNullCount []int
	NumericCount []int
	Sums         []float64
	Mins         []float64
	Maxs         []float64
}

// appendCanonicalGroupKeyOnly appends the exact canonical group key bytes for val into buf
// with ZERO heap allocations (no string conversion or boxing), enabling zero-alloc map lookups.
func appendCanonicalGroupKeyOnly(buf []byte, val bson.RawValue) []byte {
	var lenBytes [4]byte

	switch val.Type {
	case bsontype.Null, bsontype.Undefined:
		return append(buf, byte(catNil))

	case bsontype.Int32:
		return appendCanonicalInt64Group(buf, int64(val.Int32()))

	case bsontype.Int64:
		return appendCanonicalInt64Group(buf, val.Int64())

	case bsontype.Double:
		f := val.Double()
		buf = append(buf, byte(catNumber))
		var numBytes [16]byte
		if math.IsNaN(f) {
			binary.BigEndian.PutUint64(numBytes[0:8], 0)
			binary.BigEndian.PutUint64(numBytes[8:16], 0)
		} else {
			fNorm := normalizeZero(f)
			bits := math.Float64bits(fNorm)
			if math.Signbit(fNorm) {
				bits = ^bits
			} else {
				bits ^= 0x8000000000000000
			}
			binary.BigEndian.PutUint64(numBytes[0:8], bits)
			binary.BigEndian.PutUint64(numBytes[8:16], 0x8000000000000000)
		}
		return append(buf, numBytes[:]...)

	case bsontype.String:
		// Zero-copy BSON UTF-8 string body extraction: [int32 len LE (incl NUL)][utf8...][0x00]
		if len(val.Value) >= 5 {
			l := int(binary.LittleEndian.Uint32(val.Value[0:4]))
			if l >= 1 && 4+l <= len(val.Value) && val.Value[4+l-1] == 0x00 {
				rawStr := val.Value[4 : 4+l-1]
				buf = append(buf, byte(catString))
				binary.BigEndian.PutUint32(lenBytes[:], uint32(len(rawStr)))
				buf = append(buf, lenBytes[:]...)
				return append(buf, rawStr...)
			}
		}
		s := val.StringValue()
		buf = append(buf, byte(catString))
		binary.BigEndian.PutUint32(lenBytes[:], uint32(len(s)))
		buf = append(buf, lenBytes[:]...)
		return append(buf, s...)

	case bsontype.Boolean:
		buf = append(buf, byte(catBool))
		if val.Boolean() {
			return append(buf, 1)
		}
		return append(buf, 0)

	case bsontype.DateTime:
		buf = append(buf, byte(catDateTime))
		var tBytes [8]byte
		binary.BigEndian.PutUint64(tBytes[:], uint64(val.DateTime()))
		return append(buf, tBytes[:]...)

	default:
		buf = append(buf, byte(catOther), byte(val.Type))
		binary.BigEndian.PutUint32(lenBytes[:], uint32(len(val.Value)))
		buf = append(buf, lenBytes[:]...)
		return append(buf, val.Value...)
	}
}

// extractGroupDisplayValue materializes the Go group value for val (invoked ONLY on first sight of a new group).
func extractGroupDisplayValue(val bson.RawValue) any {
	switch val.Type {
	case bsontype.Null, bsontype.Undefined:
		return nil
	case bsontype.Int32:
		return int64(val.Int32())
	case bsontype.Int64:
		return val.Int64()
	case bsontype.Double:
		return val.Double()
	case bsontype.String:
		return val.StringValue()
	case bsontype.Boolean:
		return val.Boolean()
	case bsontype.DateTime:
		return val.Time().UTC()
	default:
		return val.String()
	}
}

// appendCanonicalGroupValue serializes a bson.RawValue with length prefix and exact numeric normalization
// so int32(5), int64(5), and float64(5.0) land in the same group without '|' delimiter collisions.
func appendCanonicalGroupValue(buf []byte, val bson.RawValue) ([]byte, any) {
	return appendCanonicalGroupKeyOnly(buf, val), extractGroupDisplayValue(val)
}

func appendCanonicalInt64Group(buf []byte, i int64) []byte {
	f := normalizeZero(float64(i))
	var delta int64
	if f >= twoPow63Float {
		delta = (i - math.MaxInt64) - 1
	} else {
		delta = i - int64(f)
	}
	bits := math.Float64bits(f)
	if math.Signbit(f) {
		bits = ^bits
	} else {
		bits ^= 0x8000000000000000
	}
	var numBytes [16]byte
	binary.BigEndian.PutUint64(numBytes[0:8], bits)
	binary.BigEndian.PutUint64(numBytes[8:16], uint64(delta)^0x8000000000000000)
	buf = append(buf, byte(catNumber))
	return append(buf, numBytes[:]...)
}

func accumulateDocIntoGroup(acc *aggAccumulator, item bson.Raw, ops []aggOp) {
	for i, op := range ops {
		if op.Field == "*" {
			if op.Func == globalconst.AggCount {
				acc.NonNullCount[i]++
			}
			continue
		}

		val, err := item.LookupErr(op.ParsedPath...)
		if err != nil || val.Type == bsontype.Null || val.Type == bsontype.Undefined {
			continue
		}

		acc.NonNullCount[i]++
		if op.Func == globalconst.AggCount {
			continue
		}

		var num float64
		switch val.Type {
		case bsontype.Double:
			num = val.Double()
		case bsontype.Int32:
			num = float64(val.Int32())
		case bsontype.Int64:
			num = float64(val.Int64())
		default:
			continue
		}
		if math.IsNaN(num) {
			continue
		}

		prevNumeric := acc.NumericCount[i]
		acc.NumericCount[i]++

		switch op.Func {
		case globalconst.AggSum, globalconst.AggAvg:
			acc.Sums[i] += num
		case globalconst.AggMin:
			if prevNumeric == 0 || num < acc.Mins[i] {
				acc.Mins[i] = num
			}
		case globalconst.AggMax:
			if prevNumeric == 0 || num > acc.Maxs[i] {
				acc.Maxs[i] = num
			}
		}
	}
}

func finalizeAccumulatorRow(acc *aggAccumulator, groupFields []string, ops []aggOp) bson.M {
	resultRow := make(bson.M)
	for i, field := range groupFields {
		setNestedValue(resultRow, field, acc.GroupValues[i])
	}

	for i, op := range ops {
		var finalVal any
		switch op.Func {
		case globalconst.AggCount:
			finalVal = acc.NonNullCount[i]
		case globalconst.AggSum:
			if acc.NumericCount[i] > 0 {
				finalVal = acc.Sums[i]
			} else {
				finalVal = nil
			}
		case globalconst.AggAvg:
			if acc.NumericCount[i] > 0 {
				finalVal = acc.Sums[i] / float64(acc.NumericCount[i])
			} else {
				finalVal = nil
			}
		case globalconst.AggMin:
			if acc.NumericCount[i] > 0 {
				finalVal = acc.Mins[i]
			} else {
				finalVal = nil
			}
		case globalconst.AggMax:
			if acc.NumericCount[i] > 0 {
				finalVal = acc.Maxs[i]
			} else {
				finalVal = nil
			}
		}
		resultRow[op.Alias] = finalVal
	}
	return resultRow
}

func buildAggOps(query *Query) ([]aggOp, [][]string, error) {
	ops := make([]aggOp, 0, len(query.Aggregations))
	for alias, agg := range query.Aggregations {
		switch agg.Func {
		case globalconst.AggCount, globalconst.AggSum, globalconst.AggAvg, globalconst.AggMin, globalconst.AggMax:
		default:
			return nil, nil, fmt.Errorf("%w: unsupported aggregation function '%s'", errQueryBadRequest, agg.Func)
		}
		var parsed []string
		if agg.Field != "*" {
			parsed = strings.Split(agg.Field, ".")
		}
		ops = append(ops, aggOp{Alias: alias, Func: agg.Func, Field: agg.Field, ParsedPath: parsed})
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Alias < ops[j].Alias })

	parsedGroupPaths := make([][]string, len(query.GroupBy))
	for i, field := range query.GroupBy {
		parsedGroupPaths[i] = strings.Split(field, ".")
	}
	return ops, parsedGroupPaths, nil
}

func (h *ConnectionHandler) performRawAggregations(budget *queryBudget, items []bson.Raw, query *Query) ([]bson.M, error) {
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	groups := make(map[string]*aggAccumulator)
	keyBuffer := make([]byte, 0, 128)
	tempVals := make([]any, len(query.GroupBy))

	for i, item := range items {
		if i&255 == 0 {
			if err := budget.CheckCtx(); err != nil {
				return nil, err
			}
			if i > 0 {
				runtime.Gosched()
			}
		}
		keyBuffer = keyBuffer[:0]

		if len(query.GroupBy) == 0 {
			keyBuffer = append(keyBuffer, "_no_group_"...)
		} else {
			for i := range parsedGroupPaths {
				val, lookErr := item.LookupErr(parsedGroupPaths[i]...)
				if lookErr != nil {
					keyBuffer = append(keyBuffer, byte(catNil))
					tempVals[i] = nil
				} else {
					var extracted any
					keyBuffer, extracted = appendCanonicalGroupValue(keyBuffer, val)
					tempVals[i] = extracted
				}
			}
		}

		acc, exists := groups[string(keyBuffer)]
		if !exists {
			groupVals := make([]any, len(query.GroupBy))
			copy(groupVals, tempVals)
			acc = &aggAccumulator{
				GroupValues:  groupVals,
				NonNullCount: make([]int, len(ops)),
				NumericCount: make([]int, len(ops)),
				Sums:         make([]float64, len(ops)),
				Mins:         make([]float64, len(ops)),
				Maxs:         make([]float64, len(ops)),
			}
			groups[string(keyBuffer)] = acc
		}

		accumulateDocIntoGroup(acc, item, ops)
	}

	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	aggregatedResults := make([]bson.M, 0, len(groups))
	for _, acc := range groups {
		resultRow := finalizeAccumulatorRow(acc, query.GroupBy, ops)
		if havingEvaluator != nil {
			rowBytes, mErr := bson.Marshal(resultRow)
			if mErr != nil {
				return nil, mErr
			}
			if !havingEvaluator(bson.Raw(rowBytes)) {
				continue
			}
		}
		aggregatedResults = append(aggregatedResults, resultRow)
	}

	return aggregatedResults, nil
}

// =========================================================
// CARDINALITY ESTIMATOR, STREAMING KEY EXECUTION & EXPLAIN
// =========================================================

func asMap(val any) (bson.M, bool) {
	switch m := val.(type) {
	case bson.M:
		return m, true
	case map[string]any:
		return m, true
	case bson.D:
		return m.Map(), true
	default:
		return nil, false
	}
}

func asSlice(val any) []any {
	switch s := val.(type) {
	case bson.A:
		return s
	case []any:
		return s
	default:
		return nil
	}
}

func (h *ConnectionHandler) estimateFilterCardinalityCached(
	colStore store.DataStore,
	filter map[string]any,
	cache map[uintptr]int,
) int {
	var mapID uintptr
	if cache != nil && filter != nil {
		mapID = reflect.ValueOf(filter).Pointer()
		if cached, ok := cache[mapID]; ok {
			return cached
		}
	}
	cost := h.estimateFilterCardinality(colStore, filter, cache)
	if cache != nil && mapID != 0 {
		cache[mapID] = cost
	}
	return cost
}

func (h *ConnectionHandler) estimateFilterCardinality(
	colStore store.DataStore,
	filter map[string]any,
	cache map[uintptr]int,
) int {
	const maxInt = int(^uint(0) >> 1)
	if len(filter) == 0 {
		return maxInt
	}
	if _, hasNot := filter[globalconst.OpNot]; hasNot {
		return maxInt
	}

	if andRaw, exists := filter[globalconst.OpAnd]; exists {
		andConditions := asSlice(andRaw)
		minCard := maxInt
		for i, cond := range andConditions {
			if condMap, isM := asMap(cond); isM {
				andConditions[i] = condMap
				card := h.estimateFilterCardinalityCached(colStore, condMap, cache)
				if card < minCard {
					minCard = card
				}
			}
		}
		return minCard
	}

	if orRaw, exists := filter[globalconst.OpOr]; exists {
		orConditions := asSlice(orRaw)
		if len(orConditions) == 0 {
			return maxInt
		}
		sumCard := 0
		for i, cond := range orConditions {
			condMap, isM := asMap(cond)
			if !isM {
				return maxInt
			}
			orConditions[i] = condMap
			card := h.estimateFilterCardinalityCached(colStore, condMap, cache)
			if card == maxInt || card > maxInt-sumCard {
				return maxInt
			}
			sumCard += card
		}
		return sumCard
	}

	field, fieldOk := filter["field"].(string)
	op, opOk := filter["op"].(string)
	value := filter["value"]

	if fieldOk && opOk && colStore.HasIndex(field) {
		switch op {
		case globalconst.OpEqual:
			if value == nil {
				return colStore.IndexCount(field, store.IndexNull())
			}
			if classifyValue(value) == catOther {
				return maxInt
			}
			return colStore.IndexCount(field, value)

		case globalconst.OpIsNull:
			return colStore.IndexCount(field, store.IndexNull())

		case globalconst.OpIn:
			values := asSlice(value)
			if values != nil {
				sum := 0
				for _, v := range values {
					var c int
					if v == nil {
						c = colStore.IndexCount(field, store.IndexNull())
					} else {
						if classifyValue(v) == catOther {
							return maxInt
						}
						c = colStore.IndexCount(field, v)
					}
					if c > maxInt-sum {
						return maxInt
					}
					sum += c
				}
				return sum
			}

		case globalconst.OpGreaterThan:
			if classifyValue(value) == catNil || classifyValue(value) == catOther {
				return maxInt
			}
			return colStore.IndexRangeCount(field, value, nil, false, false)

		case globalconst.OpGreaterThanOrEqual:
			if classifyValue(value) == catNil || classifyValue(value) == catOther {
				return maxInt
			}
			return colStore.IndexRangeCount(field, value, nil, true, false)

		case globalconst.OpLessThan:
			if classifyValue(value) == catNil || classifyValue(value) == catOther {
				return maxInt
			}
			return colStore.IndexRangeCount(field, nil, value, false, false)

		case globalconst.OpLessThanOrEqual:
			if classifyValue(value) == catNil || classifyValue(value) == catOther {
				return maxInt
			}
			return colStore.IndexRangeCount(field, nil, value, false, true)

		case globalconst.OpBetween:
			bounds := asSlice(value)
			if len(bounds) == 2 && classifyValue(bounds[0]) != catNil && classifyValue(bounds[0]) == classifyValue(bounds[1]) {
				return colStore.IndexRangeCount(field, bounds[0], bounds[1], true, true)
			}

		case globalconst.OpLike:
			if strVal, isStr := value.(string); isStr {
				if prefix, _, ok := extractLikePrefix(strVal); ok {
					return colStore.IndexPrefixCICount(field, prefix)
				}
			}
		}
	}
	return maxInt
}

// streamMatchingKeys procesa llaves coincidentes en lotes de memoria constante O(batchSize) (P2-05),
// protegiendo la concurrencia con sync.Mutex (P0-08).
func (h *ConnectionHandler) streamMatchingKeys(
	collectionName string,
	query *Query,
	batchSize int,
	onBatch func(batchKeys []string) error,
) error {
	if err := h.validateAndAuthorizeQuery(query); err != nil {
		return err
	}
	if batchSize <= 0 {
		batchSize = 10000
	}

	// Si el query especifica OrderBy, Offset o Limit, necesitamos materializar/recortar de forma determinista.
	if len(query.OrderBy) > 0 || query.Offset > 0 || query.Limit != nil {
		keys, err := h.executeQueryForKeys(collectionName, query)
		if err != nil {
			return err
		}
		for i := 0; i < len(keys); i += batchSize {
			end := min(i+batchSize, len(keys))
			if err := onBatch(keys[i:end]); err != nil {
				return err
			}
		}
		return nil
	}

	colStore := h.CollectionManager.GetCollection(collectionName)
	cardCache := make(map[uintptr]int)
	candidateKeys, usedIndex, remainingFilter := h.findCandidateKeysFromFilter(colStore, query.Filter, cardCache)
	compiledEvaluator := h.compileFilter(remainingFilter)

	if usedIndex {
		uniqueKeys := make(map[string]struct{}, min(len(candidateKeys), batchSize))
		batch := make([]string, 0, min(len(candidateKeys), batchSize))
		needFilter := len(remainingFilter) > 0

		for _, k := range candidateKeys {
			if _, seen := uniqueKeys[k]; seen {
				continue
			}
			uniqueKeys[k] = struct{}{}

			if !needFilter {
				batch = append(batch, k)
			} else if vBytes, found := colStore.Get(k); found && compiledEvaluator(bson.Raw(vBytes)) {
				batch = append(batch, k)
			}

			if len(batch) >= batchSize {
				if err := onBatch(batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			return onBatch(batch)
		}
		return nil
	}

	var mu sync.Mutex
	batch := make([]string, 0, min(batchSize, 1024))
	var batchErr error

	colStore.StreamAll(func(k string, vBytes []byte) bool {
		if !compiledEvaluator(bson.Raw(vBytes)) {
			return true
		}
		var toFlush []string
		mu.Lock()
		if batchErr != nil {
			mu.Unlock()
			return false
		}
		batch = append(batch, k)
		if len(batch) >= batchSize {
			toFlush = make([]string, len(batch))
			copy(toFlush, batch)
			batch = batch[:0]
		}
		mu.Unlock()

		if len(toFlush) > 0 {
			if err := onBatch(toFlush); err != nil {
				mu.Lock()
				if batchErr == nil {
					batchErr = err
				}
				mu.Unlock()
				return false
			}
		}
		return true
	})

	if batchErr != nil {
		return batchErr
	}
	if len(batch) > 0 {
		return onBatch(batch)
	}
	return nil
}

// executeQueryForKeys devuelve las llaves que cumplen el filtro respetando OrderBy, Offset y Limit con sync.Mutex (P0-08).
func (h *ConnectionHandler) executeQueryForKeys(collectionName string, query *Query) ([]string, error) {
	if err := h.validateAndAuthorizeQuery(query); err != nil {
		return nil, err
	}

	colStore := h.CollectionManager.GetCollection(collectionName)
	var matchKeys []string

	cardCache := make(map[uintptr]int)
	candidateKeys, usedIndex, remainingFilter := h.findCandidateKeysFromFilter(colStore, query.Filter, cardCache)
	compiledEvaluator := h.compileFilter(remainingFilter)

	if len(query.OrderBy) > 0 {
		// Si hay ORDER BY explícito con Offset/Limit en UPDATE_WHERE/DELETE_WHERE, ordenar primero.
		var matchingRaw []SortItem
		var mu sync.Mutex

		collectItem := func(k string, vBytes []byte) {
			vals := make([]any, len(query.OrderBy)+1)
			for i, ob := range query.OrderBy {
				if val, ok := getRawValue(bson.Raw(vBytes), ob.Field); ok {
					vals[i] = val
				}
			}
			// Guardar la clave física al final para extraerla tras ordenar.
			rawCopy := make([]byte, len(vBytes))
			copy(rawCopy, vBytes)
			vals[len(query.OrderBy)] = k
			mu.Lock()
			matchingRaw = append(matchingRaw, SortItem{Raw: bson.Raw(rawCopy), Values: vals})
			mu.Unlock()
		}

		if usedIndex {
			uniqueKeys := make(map[string]struct{}, len(candidateKeys))
			needFilter := len(remainingFilter) > 0
			for _, k := range candidateKeys {
				if _, seen := uniqueKeys[k]; seen {
					continue
				}
				uniqueKeys[k] = struct{}{}
				if vBytes, found := colStore.Get(k); found {
					if !needFilter || compiledEvaluator(bson.Raw(vBytes)) {
						collectItem(k, vBytes)
					}
				}
			}
		} else {
			colStore.StreamAll(func(k string, vBytes []byte) bool {
				if compiledEvaluator(bson.Raw(vBytes)) {
					collectItem(k, vBytes)
				}
				return true
			})
		}

		sortRawResults(matchingRaw, query.OrderBy)
		matchKeys = make([]string, len(matchingRaw))
		for i, item := range matchingRaw {
			matchKeys[i] = item.Values[len(query.OrderBy)].(string)
		}
	} else if usedIndex {
		uniqueKeys := make(map[string]struct{}, len(candidateKeys))
		needFilter := len(remainingFilter) > 0
		for _, k := range candidateKeys {
			if _, exists := uniqueKeys[k]; !exists {
				uniqueKeys[k] = struct{}{}
				if !needFilter {
					matchKeys = append(matchKeys, k)
				} else if vBytes, found := colStore.Get(k); found && compiledEvaluator(bson.Raw(vBytes)) {
					matchKeys = append(matchKeys, k)
				}
			}
		}
	} else {
		var mu sync.Mutex
		colStore.StreamAll(func(k string, vBytes []byte) bool {
			if compiledEvaluator(bson.Raw(vBytes)) {
				mu.Lock()
				matchKeys = append(matchKeys, k)
				mu.Unlock()
			}
			return true
		})
	}

	offset := min(max(query.Offset, 0), len(matchKeys))
	matchKeys = matchKeys[offset:]
	if query.Limit != nil && *query.Limit >= 0 && *query.Limit < len(matchKeys) {
		matchKeys = matchKeys[:*query.Limit]
	}

	return matchKeys, nil
}

// explainQuery genera el plan de ejecución alineado 1:1 con processCollectionQuery sin materializar llaves de disco (P2-03).
func (h *ConnectionHandler) explainQuery(collectionName string, colStore store.DataStore, query *Query) (any, error) {
	startTime := time.Now()
	if query.Search != nil || query.VectorSearch != nil {
		return h.explainHybridSearchQuery(collectionName, colStore, query, startTime)
	}
	const maxInt = int(^uint(0) >> 1)

	indexOnlyScan := false
	scanType := "Full Table Scan (Sequential)"
	indexUsed := ""
	filterCost := maxInt
	usedIndexMerge := false

	// 1. Index-Only Distinct Scan
	if query.Distinct != "" && len(query.Filter) == 0 && colStore.HasIndex(query.Distinct) {
		indexOnlyScan = true
		scanType = "Index-Only Distinct Scan"
		indexUsed = query.Distinct
	}

	// 2. Index-Only Group-By Scan
	if !indexOnlyScan && len(query.GroupBy) == 1 && !strings.Contains(query.GroupBy[0], ".") && len(query.Filter) == 0 && len(query.Having) == 0 {
		isOnlyCountStar := len(query.Aggregations) > 0
		for _, agg := range query.Aggregations {
			if agg.Func != globalconst.AggCount || agg.Field != "*" {
				isOnlyCountStar = false
				break
			}
		}
		if isOnlyCountStar && colStore.HasIndex(query.GroupBy[0]) {
			indexOnlyScan = true
			scanType = "Index-Only Group-By Scan"
			indexUsed = query.GroupBy[0]
		}
	}

	// 3. Streaming Aggregation Scan (Lock-Free Parallel)
	isPureAggregation := len(query.Filter) == 0 && len(query.Lookups) == 0 && len(query.Projection) == 0 &&
		(len(query.Aggregations) > 0 || len(query.GroupBy) > 0) && query.Distinct == "" && !query.Count
	if !indexOnlyScan && isPureAggregation {
		scanType = "Streaming Aggregation Scan (Lock-Free Parallel)"
	}

	isAggregationOrCount := len(query.Aggregations) > 0 || len(query.GroupBy) > 0 || query.Count || query.Distinct != ""
	cardCache := make(map[uintptr]int)

	// 3.5. Composite / Covering / Keyset Cursor Index Plan
	indexOnlyOffsetSkip := false
	caseInsensitiveIndex := false
	coveringIndex := false
	statsAvailable := false
	if !indexOnlyScan && !isPureAggregation && !isAggregationOrCount {
		var cursorIdx string
		if query.AfterCursor != "" {
			idx, _, cErr := decodeKeysetCursor(query.AfterCursor)
			if cErr != nil {
				return nil, cErr
			}
			cursorIdx = idx
		}
		if plan, pErr := planCompositeIndexScan(colStore, query, cursorIdx); pErr == nil && plan != nil {
			indexUsed = plan.Spec.Name
			if _, okSt := colStore.GetStats(plan.Spec.ID); okSt {
				statsAvailable = true
			}
			if plan.IsCovering {
				coveringIndex = true
				indexOnlyScan = true
				indexOnlyOffsetSkip = true
				scanType = "Covering Index-Only Scan"
			} else if len(plan.Spec.Fields) > 1 {
				indexOnlyOffsetSkip = len(plan.ResidualFilter) == 0
				scanType = "Composite Index Scan"
			} else if len(plan.ResidualFilter) == 0 {
				indexOnlyOffsetSkip = true
				if len(plan.EqPrefix) > 0 && !plan.HasRange {
					scanType = "Index Lookup Scan"
				} else {
					scanType = "B-Tree Order Scan (Deep Pagination Fast Path)"
				}
			} else {
				scanType = "B-Tree Order Scan (Deep Pagination Fast Path)"
			}
		}
	}

	// 4. B-Tree Order Scan Fast Path (acotado y con Index-Only Offset Skipping)
	if !indexOnlyScan && !isPureAggregation && scanType == "Full Table Scan (Sequential)" && len(query.OrderBy) == 1 && !isAggregationOrCount {
		orderField := query.OrderBy[0].Field
		if colStore.HasIndex(orderField) {
			_, residualFilter := extractOrderFieldBounds(query.Filter, orderField)
			if len(residualFilter) == 0 {
				scanType = "B-Tree Order Scan (Deep Pagination Fast Path)"
				indexUsed = orderField
				indexOnlyOffsetSkip = true
			} else {
				filterCost = h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
				if filterCost > 5000 || filterCost == maxInt {
					scanType = "B-Tree Order Scan (Deep Pagination Fast Path)"
					indexUsed = orderField
				}
			}
		}
	}

	// 5. Index Lookup Scan / Case-Insensitive Index Prefix Scan / Index Merge / Filtered Full Scan
	if !indexOnlyScan && scanType == "Full Table Scan (Sequential)" {
		_, hasOr := query.Filter[globalconst.OpOr]
		canShortCircuit := query.Limit != nil && !isAggregationOrCount && len(query.OrderBy) == 0

		if !(canShortCircuit && hasOr) && len(query.Filter) > 0 {
			estCost := h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
			selectedIdx, usedCIPrefix := h.determineSelectedFilterIndexWithMode(colStore, query.Filter, cardCache)
			if estCost != maxInt {
				filterCost = estCost
				indexUsed = selectedIdx
				if hasOr && len(asSlice(query.Filter[globalconst.OpOr])) > 0 {
					usedIndexMerge = true
					scanType = "Index Merge (OR) Scan"
				} else if usedCIPrefix {
					caseInsensitiveIndex = true
					scanType = "Case-Insensitive Index Prefix Scan"
				} else {
					scanType = "Index Lookup Scan"
				}
			} else {
				scanType = "Full Table Scan (Filtered)"
			}
		} else if len(query.Filter) > 0 {
			scanType = "Full Table Scan (Filtered)"
		}
	}

	explainResult := bson.M{
		"collection":             collectionName,
		"index_only_scan":        indexOnlyScan,
		"covering_index":         coveringIndex,
		"index_only_offset_skip": indexOnlyOffsetSkip,
		"case_insensitive_index": caseInsensitiveIndex,
		"scan_type":              scanType,
		"index_used":             indexUsed,
		"estimated_filter_cost":  filterCost,
		"estimated_doc_count":    int64(colStore.EstimatedDocCount()),
		"stats_available":        statsAvailable,
		"used_index_merge":       usedIndexMerge,
		"execution_time":         time.Since(startTime).String(),
	}

	return []bson.M{explainResult}, nil
}

func (h *ConnectionHandler) determineSelectedFilterIndex(
	colStore store.DataStore,
	filter map[string]any,
	cardCache map[uintptr]int,
) string {
	idx, _ := h.determineSelectedFilterIndexWithMode(colStore, filter, cardCache)
	return idx
}

func (h *ConnectionHandler) determineSelectedFilterIndexWithMode(
	colStore store.DataStore,
	filter map[string]any,
	cardCache map[uintptr]int,
) (string, bool) {
	if len(filter) == 0 {
		return "", false
	}
	const maxInt = int(^uint(0) >> 1)

	if orRaw, exists := filter[globalconst.OpOr]; exists {
		orConds := asSlice(orRaw)
		if len(orConds) > 0 {
			var parts []string
			anyCI := false
			for i, c := range orConds {
				cm, ok := asMap(c)
				if !ok {
					return "", false
				}
				orConds[i] = cm
				sub, subCI := h.determineSelectedFilterIndexWithMode(colStore, cm, cardCache)
				if sub == "" {
					return "", false
				}
				if subCI {
					anyCI = true
				}
				parts = append(parts, sub)
			}
			return strings.Join(parts, ","), anyCI
		}
	}

	if andRaw, exists := filter[globalconst.OpAnd]; exists {
		andConditions := asSlice(andRaw)
		bestIdx := -1
		minCost := maxInt
		for i, cond := range andConditions {
			condMap, isMap := asMap(cond)
			if !isMap {
				continue
			}
			andConditions[i] = condMap
			cost := h.estimateFilterCardinalityCached(colStore, condMap, cardCache)
			if cost < minCost {
				minCost = cost
				bestIdx = i
			}
		}
		if bestIdx != -1 && minCost != maxInt {
			bestCond, _ := asMap(andConditions[bestIdx])
			return h.determineSelectedFilterIndexWithMode(colStore, bestCond, cardCache)
		}
	}

	if field, ok := filter["field"].(string); ok && colStore.HasIndex(field) {
		if op, okOp := filter["op"].(string); okOp && op == globalconst.OpLike {
			if pat, isStr := filter["value"].(string); isStr {
				if _, _, hasPref := extractLikePrefix(pat); hasPref {
					return field, true
				}
			}
		}
		return field, false
	}
	return "", false
}
