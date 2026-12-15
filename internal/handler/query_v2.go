package handler

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/obs"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// =========================================================================
// QUERY RUNTIME BUDGET & COOPERATIVE CANCELLATION
// =========================================================================

var (
	defaultMaxQueryMemoryBytes  atomic.Int64
	defaultMaxQueryDurationNs   atomic.Int64
	defaultSlowQueryThresholdNs atomic.Int64
	externalSortRunSeq          atomic.Uint64
)

func init() {
	defaultMaxQueryMemoryBytes.Store(64 << 20) // 64 MiB
	defaultMaxQueryDurationNs.Store(int64(30 * time.Second))
	defaultSlowQueryThresholdNs.Store(int64(100 * time.Millisecond))
}

// ConfigureQueryRuntime sets global defaults for query memory budget, max duration, and slow-query logging.
func ConfigureQueryRuntime(maxMemoryBytes int64, maxDuration, slowThreshold time.Duration) {
	if maxMemoryBytes > 0 {
		defaultMaxQueryMemoryBytes.Store(maxMemoryBytes)
	}
	if maxDuration > 0 {
		defaultMaxQueryDurationNs.Store(int64(maxDuration))
	}
	if slowThreshold >= 0 {
		defaultSlowQueryThresholdNs.Store(int64(slowThreshold))
	}
}

// GetQueryRuntimeConfig returns the active query budget defaults, respecting dynamic /admin/quota MaxQueryMemoryMB.
func GetQueryRuntimeConfig() (maxMemoryBytes int64, maxDuration, slowThreshold time.Duration) {
	maxMem := defaultMaxQueryMemoryBytes.Load()
	if eng := store.GetEngine(); eng != nil {
		if q := eng.GetQuota(); q.MaxQueryMemoryMB > 0 {
			maxMem = q.MaxQueryMemoryMB << 20
		}
	}
	return maxMem,
		time.Duration(defaultMaxQueryDurationNs.Load()),
		time.Duration(defaultSlowQueryThresholdNs.Load())
}

// queryBudget enforces memory limits, fanout caps, and cooperative cancellation for a single query.
type queryBudget struct {
	ctx          context.Context
	cancel       context.CancelFunc
	maxMemBytes  int64
	memUsed      atomic.Int64
	allowDiskUse bool
	maxFanout    int
}

func newQueryBudget(parent context.Context, q *Query) *queryBudget {
	if parent == nil {
		parent = context.Background()
	}
	maxMem, maxDur, _ := GetQueryRuntimeConfig()
	if q != nil && q.MaxTimeMs > 0 {
		reqDur := time.Duration(q.MaxTimeMs) * time.Millisecond
		if maxDur <= 0 || reqDur < maxDur {
			maxDur = reqDur
		}
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if maxDur > 0 {
		ctx, cancel = context.WithTimeout(parent, maxDur)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	return &queryBudget{
		ctx:          ctx,
		cancel:       cancel,
		maxMemBytes:  maxMem,
		allowDiskUse: q != nil && q.AllowDiskUse,
		maxFanout:    200000,
	}
}

func (b *queryBudget) Close() {
	if b != nil && b.cancel != nil {
		b.cancel()
	}
}

func (b *queryBudget) AddMem(delta int64) error {
	if b == nil || delta <= 0 {
		return nil
	}
	used := b.memUsed.Add(delta)
	if b.maxMemBytes > 0 && used > b.maxMemBytes {
		return fmt.Errorf("%w: query memory budget exceeded (%d > %d bytes; set allow_disk_use=true for external sort)",
			store.ErrResourceExhausted, used, b.maxMemBytes)
	}
	return nil
}

func (b *queryBudget) CheckCtx() error {
	if b == nil || b.ctx == nil {
		return nil
	}
	if err := b.ctx.Err(); err != nil {
		return fmt.Errorf("%w: %v", store.ErrTimeout, err)
	}
	return nil
}

// =========================================================================
// KEYSET CURSOR PAGINATION (O(log N) SEEK)
// =========================================================================

const cursorFormatVersion byte = 0x01

func encodeKeysetCursor(indexName string, rawIndexKey []byte) string {
	if indexName == "" || len(rawIndexKey) == 0 {
		return ""
	}
	buf := make([]byte, 1+2+len(indexName)+len(rawIndexKey))
	buf[0] = cursorFormatVersion
	binary.LittleEndian.PutUint16(buf[1:3], uint16(len(indexName)))
	copy(buf[3:3+len(indexName)], indexName)
	copy(buf[3+len(indexName):], rawIndexKey)
	return base64.RawURLEncoding.EncodeToString(buf)
}

func decodeKeysetCursor(token string) (indexName string, rawIndexKey []byte, err error) {
	if token == "" {
		return "", nil, nil
	}
	raw, decErr := base64.RawURLEncoding.DecodeString(token)
	if decErr != nil || len(raw) < 4 || raw[0] != cursorFormatVersion {
		return "", nil, fmt.Errorf("%w: invalid after_cursor token", errQueryBadRequest)
	}
	nameLen := int(binary.LittleEndian.Uint16(raw[1:3]))
	if nameLen == 0 || 3+nameLen >= len(raw) {
		return "", nil, fmt.Errorf("%w: truncated after_cursor token", errQueryBadRequest)
	}
	indexName = string(raw[3 : 3+nameLen])
	rawIndexKey = append([]byte(nil), raw[3+nameLen:]...)
	return indexName, rawIndexKey, nil
}

// marshalRawResultsEnvelopeWithCursor builds {"results": [...], "next_cursor": "..."} without intermediate bson.M copies.
func marshalRawResultsEnvelopeWithCursor(rawDocs []bson.Raw, nextCursor string) []byte {
	if nextCursor == "" {
		return marshalRawResultsEnvelope(rawDocs)
	}
	var idxBuf [20]byte
	arrayBodyLen := 0
	validCount := 0
	for _, doc := range rawDocs {
		if len(doc) < 5 {
			continue
		}
		idxBytes := strconv.AppendInt(idxBuf[:0], int64(validCount), 10)
		arrayBodyLen += 1 + len(idxBytes) + 1 + len(doc)
		validCount++
	}
	arrayLen := 4 + arrayBodyLen + 1
	// "next_cursor" BSON string element: 1 (0x02) + len("next_cursor") + 1 (0x00) + 4 (strLen+1) + len(cursor) + 1 (0x00)
	cursorElemLen := 1 + len("next_cursor") + 1 + 4 + len(nextCursor) + 1
	totalLen := 4 + 1 + 7 + 1 + arrayLen + cursorElemLen + 1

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
	buf[pos] = 0x00
	pos++

	buf[pos] = byte(bsontype.String)
	pos++
	copy(buf[pos:], "next_cursor")
	pos += len("next_cursor")
	buf[pos] = 0x00
	pos++
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(nextCursor)+1))
	pos += 4
	copy(buf[pos:], nextCursor)
	pos += len(nextCursor)
	buf[pos] = 0x00
	pos++
	buf[pos] = 0x00
	return buf
}

// =========================================================================
// COMPOSITE + COVERING INDEX PLANNER & EXECUTOR
// =========================================================================

type compositeIndexPlan struct {
	Spec           store.IndexSpec
	EqPrefix       []any
	HasRange       bool
	Low            any
	High           any
	LowInc         bool
	HighInc        bool
	EmptyResult    bool
	LogicalDesc    bool // passed to StreamByIndexEx
	OrderSatisfied bool
	IsCovering     bool
	ResidualFilter map[string]any
	Score          int
}

// flattenAndLeaves splits a flat leaf or top-level AND filter into leaf clauses.
func flattenAndLeaves(filter map[string]any) ([]map[string]any, bool) {
	if len(filter) == 0 {
		return nil, true
	}
	if _, hasOr := filter[globalconst.OpOr]; hasOr {
		return nil, false
	}
	if _, hasNot := filter[globalconst.OpNot]; hasNot {
		return nil, false
	}
	if andRaw, hasAnd := filter[globalconst.OpAnd]; hasAnd {
		if len(filter) != 1 {
			return nil, false
		}
		elems := asSlice(andRaw)
		out := make([]map[string]any, 0, len(elems))
		for _, el := range elems {
			m, ok := asMap(el)
			if !ok {
				return nil, false
			}
			// Nested AND can be flattened recursively; OR/NOT stay intact as opaque residual clause.
			if _, subAnd := m[globalconst.OpAnd]; subAnd && len(m) == 1 {
				sub, okSub := flattenAndLeaves(m)
				if !okSub {
					out = append(out, m)
				} else {
					out = append(out, sub...)
				}
			} else {
				out = append(out, m)
			}
		}
		return out, true
	}
	return []map[string]any{filter}, true
}

func rebuildResidualFilter(remaining []map[string]any) map[string]any {
	if len(remaining) == 0 {
		return nil
	}
	if len(remaining) == 1 {
		return remaining[0]
	}
	arr := make(bson.A, len(remaining))
	for i, c := range remaining {
		arr[i] = c
	}
	return map[string]any{globalconst.OpAnd: arr}
}

// filterImpliesPartial conservatively verifies that every document matching queryFilter also matches partialFilter.
func filterImpliesPartial(queryFilter, partialFilter map[string]any) bool {
	if len(partialFilter) == 0 {
		return true
	}
	if len(queryFilter) == 0 {
		return false
	}
	qLeaves, okQ := flattenAndLeaves(queryFilter)
	pLeaves, okP := flattenAndLeaves(partialFilter)
	if !okQ || !okP || len(pLeaves) == 0 {
		return false
	}
	for _, pl := range pLeaves {
		pField, fOk := pl["field"].(string)
		pOp, oOk := pl["op"].(string)
		if !fOk || !oOk {
			// Support shorthand partial filter {"active": true}
			matchedAll := true
			for k, v := range pl {
				if !leafListContainsExact(qLeaves, k, globalconst.OpEqual, v) {
					matchedAll = false
					break
				}
			}
			if !matchedAll {
				return false
			}
			continue
		}
		if !leafListContainsExact(qLeaves, pField, pOp, pl["value"]) {
			return false
		}
	}
	return true
}

func leafListContainsExact(leaves []map[string]any, field, op string, val any) bool {
	for _, l := range leaves {
		lf, _ := l["field"].(string)
		lo, _ := l["op"].(string)
		if lf != field || lo != op {
			continue
		}
		if op == globalconst.OpIsNull || op == globalconst.OpIsNotNull {
			return true
		}
		cmp, same := compareValuesSameCategory(l["value"], val)
		if same && cmp == 0 {
			return true
		}
	}
	return false
}

// isProjectionCoveredByIndex checks if all projected fields exist in {_id} U spec.Fields U spec.Include.
// Requires len(spec.Include) > 0 so CoveringBSON preserves exact BSON types for all fields!
func isProjectionCoveredByIndex(spec store.IndexSpec, projection []string) bool {
	if len(projection) == 0 || len(spec.Include) == 0 {
		return false
	}
	avail := make(map[string]struct{}, 1+len(spec.Fields)+len(spec.Include))
	avail[globalconst.ID] = struct{}{}
	for _, f := range spec.Fields {
		avail[f.Field] = struct{}{}
	}
	for _, inc := range spec.Include {
		avail[inc] = struct{}{}
	}
	for _, p := range projection {
		if _, ok := avail[p]; !ok {
			return false
		}
	}
	return true
}

// planCompositeIndexScan evaluates all ready indexes on colStore and returns the optimal composite/covering/order plan.
// If forcedIndexName != "" (from after_cursor), only that index is considered.
func planCompositeIndexScan(
	colStore store.DataStore,
	query *Query,
	forcedIndexName string,
) (*compositeIndexPlan, error) {
	specs := colStore.ListIndexSpecs()
	if len(specs) == 0 {
		return nil, nil
	}

	leaves, canFlatten := flattenAndLeaves(query.Filter)
	var best *compositeIndexPlan

	for _, spec := range specs {
		if spec.State != store.IndexStateReady || len(spec.Fields) == 0 {
			continue
		}
		if forcedIndexName != "" && spec.Name != forcedIndexName {
			continue
		}
		if len(spec.PartialFilter) > 0 && !filterImpliesPartial(query.Filter, spec.PartialFilter) {
			continue
		}

		// Track which leaf clauses are consumed by this index.
		consumed := make([]bool, len(leaves))
		var eqPrefix []any
		eqFields := make(map[string]struct{}, len(spec.Fields))
		contradiction := false

		if canFlatten && len(leaves) > 0 {
			// Step 1: match leftmost equality prefix
			for _, fSpec := range spec.Fields {
				foundEq := false
				var eqVal any
				for idx, leaf := range leaves {
					if consumed[idx] {
						continue
					}
					lf, _ := leaf["field"].(string)
					lo, _ := leaf["op"].(string)
					if lf != fSpec.Field {
						continue
					}
					if lo == globalconst.OpEqual {
						v := leaf["value"]
						if v == nil {
							v = store.IndexNull()
						}
						if len(storage.EncodeScalar(v, false)) == 0 {
							continue
						}
						if !foundEq {
							foundEq = true
							eqVal = v
						} else {
							c, same := compareValuesSameCategory(eqVal, v)
							if !same || c != 0 {
								contradiction = true
							}
						}
						consumed[idx] = true
					} else if lo == globalconst.OpIsNull {
						if !foundEq {
							foundEq = true
							eqVal = store.IndexNull()
						} else if !storage.IsIndexNull(eqVal) {
							contradiction = true
						}
						consumed[idx] = true
					}
				}
				if !foundEq {
					break
				}
				eqPrefix = append(eqPrefix, eqVal)
				eqFields[fSpec.Field] = struct{}{}
			}
		}

		// Step 2: optional range bounds on the next column spec.Fields[len(eqPrefix)]
		var rangeBounds orderRangeBounds
		rangeColIdx := len(eqPrefix)
		if !contradiction && canFlatten && rangeColIdx < len(spec.Fields) {
			rangeField := spec.Fields[rangeColIdx].Field
			for idx, leaf := range leaves {
				if consumed[idx] {
					continue
				}
				if absorbLeafOrderBound(leaf, rangeField, &rangeBounds) {
					consumed[idx] = true
				}
			}
		}
		if rangeBounds.empty {
			contradiction = true
		}

		// Build residual filter from unconsumed clauses.
		var residual map[string]any
		if !canFlatten {
			residual = query.Filter
		} else {
			var rem []map[string]any
			for idx, leaf := range leaves {
				if !consumed[idx] {
					rem = append(rem, leaf)
				}
			}
			residual = rebuildResidualFilter(rem)
		}

		// Step 3: verify whether index order satisfies query.OrderBy (forward or reverse scan!)
		orderSatisfied := false
		logicalDesc := false

		// Filter out OrderBy fields already fixed to a single value by eqPrefix.
		var activeOrder []OrderByClause
		for _, ob := range query.OrderBy {
			if _, fixed := eqFields[ob.Field]; !fixed {
				activeOrder = append(activeOrder, ob)
			}
		}

		if len(activeOrder) == 0 {
			orderSatisfied = true
			if rangeColIdx < len(spec.Fields) {
				logicalDesc = spec.Fields[rangeColIdx].IsDesc()
			}
		} else if len(activeOrder) == 1 && activeOrder[0].Field == globalconst.ID && len(eqPrefix) == len(spec.Fields) && !spec.Multikey {
			// Full equality match on non-multikey index yields docIDs in exact lexicographical ASC order!
			orderSatisfied = true
			logicalDesc = strings.EqualFold(activeOrder[0].Direction, globalconst.SortDesc)
		} else if rangeColIdx+len(activeOrder) <= len(spec.Fields) {
			// Check exact forward match OR exact reverse match across activeOrder columns!
			matchForward := true
			matchReverse := true
			for j, ob := range activeOrder {
				fSpec := spec.Fields[rangeColIdx+j]
				if fSpec.Field != ob.Field {
					matchForward = false
					matchReverse = false
					break
				}
				wantDesc := strings.EqualFold(ob.Direction, globalconst.SortDesc)
				if wantDesc != fSpec.IsDesc() {
					matchForward = false
				}
				if wantDesc == fSpec.IsDesc() {
					matchReverse = false
				}
			}
			if matchForward {
				orderSatisfied = true
				logicalDesc = spec.Fields[rangeColIdx].IsDesc() // walkReverse = false
			} else if matchReverse {
				orderSatisfied = true
				logicalDesc = !spec.Fields[rangeColIdx].IsDesc() // walkReverse = true
			}
		}

		// Eligibility check:
		// Don't hijack residual-filtered queries onto an unrelated OrderBy index unless forced by cursor
		// or the index actually matches >= 1 filter column OR there is no residual filter!
		usedFilterCols := len(eqPrefix)
		if rangeBounds.hasBounds {
			usedFilterCols++
		}
		if forcedIndexName == "" {
			if !orderSatisfied {
				continue
			}
			if usedFilterCols == 0 && len(residual) > 0 {
				// Let the legacy cost-based filter-vs-order heuristic decide when filter is completely unrelated to this index.
				continue
			}
			// Never overtake a single-field index with zero filter match when a simpler single-field scan works identically,
			// EXCEPT we DO want composite indexes, covering indexes, cursor pagination, and full-equality + _id order!
		} else {
			if !orderSatisfied {
				return nil, fmt.Errorf("%w: after_cursor index '%s' does not match query order_by", errQueryBadRequest, forcedIndexName)
			}
		}

		isCovering := len(residual) == 0 && len(query.Lookups) == 0 && isProjectionCoveredByIndex(spec, query.Projection)

		// Score candidate plans:
		//  +1000 per equality prefix column
		//  +400 for range column match
		//  +300 for Covering index (zero NSData reads!)
		//  +200 for zero residual filter
		//  +150 for UNIQUE exact match
		//  +50 for composite index (len(Fields) > 1) when filter matches
		//  +20 for natural forward scan (walkReverse == false)
		score := len(eqPrefix)*1000 + 100
		if rangeBounds.hasBounds {
			score += 400
		}
		if isCovering {
			score += 300
		}
		if len(residual) == 0 {
			score += 200
		}
		if spec.Unique && len(eqPrefix) == len(spec.Fields) {
			score += 150
		}
		if len(spec.Fields) > 1 && usedFilterCols > 0 {
			score += 50
		}
		if rangeColIdx < len(spec.Fields) && logicalDesc == spec.Fields[rangeColIdx].IsDesc() {
			score += 20
		}
		// Tie-breaker: prefer fewer trailing columns if equal match quality
		score -= len(spec.Fields)

		if best == nil || score > best.Score {
			best = &compositeIndexPlan{
				Spec:           spec,
				EqPrefix:       eqPrefix,
				HasRange:       rangeBounds.hasBounds,
				Low:            rangeBounds.low,
				High:           rangeBounds.high,
				LowInc:         rangeBounds.lInc,
				HighInc:        rangeBounds.hInc,
				EmptyResult:    contradiction,
				LogicalDesc:    logicalDesc,
				OrderSatisfied: orderSatisfied,
				IsCovering:     isCovering,
				ResidualFilter: residual,
				Score:          score,
			}
		}
	}

	if forcedIndexName != "" && best == nil {
		return nil, fmt.Errorf("%w: after_cursor references unknown or incompatible index '%s'", errQueryBadRequest, forcedIndexName)
	}
	return best, nil
}

// executeCompositeIndexPlan runs the selected index plan with O(log N) after_cursor, covering projection,
// Index-Only Offset Skipping, and next_cursor computation.
func (h *ConnectionHandler) executeCompositeIndexPlan(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
	plan *compositeIndexPlan,
	afterKey []byte,
) (results any, nextCursor string, handled bool, err error) {
	if plan == nil {
		return nil, "", false, nil
	}
	limit := -1
	if query.Limit != nil {
		limit = *query.Limit
	}
	if plan.EmptyResult || limit == 0 {
		if plan.IsCovering {
			return []bson.M{}, "", true, nil
		}
		return []bson.Raw{}, "", true, nil
	}

	offset := query.Offset
	if len(afterKey) > 0 {
		// When keyset pagination is used, after_cursor already advances past prior pages.
		offset = 0
	}

	// Fast Covering Index path (ZERO primary NSData disk reads!)
	if plan.IsCovering {
		var projectedDocs []bson.M
		if limit > 0 {
			projectedDocs = make([]bson.M, 0, safePreallocCap(limit))
		}
		var seenKeys map[string]struct{}
		if plan.Spec.Multikey {
			seenKeys = make(map[string]struct{})
		}
		matchCount := 0
		var lastRawKey []byte
		hasMore := false
		var memErr error

		scanErr := colStore.StreamByIndexEx(
			budget.ctx,
			plan.Spec,
			plan.EqPrefix,
			plan.Low,
			plan.High,
			plan.LowInc,
			plan.HighInc,
			plan.LogicalDesc,
			afterKey,
			func(row store.IndexScanRow) bool {
				if seenKeys != nil {
					if _, dup := seenKeys[row.DocID]; dup {
						return true
					}
					if err := budget.AddMem(int64(len(row.DocID) + 32)); err != nil {
						memErr = err
						return false
					}
					seenKeys[row.DocID] = struct{}{}
				}
				matchCount++
				if matchCount <= offset {
					return true
				}
				if limit != -1 && len(projectedDocs) >= limit {
					hasMore = true
					return false
				}
				var fullCov bson.M
				if len(row.CoveringBSON) > 0 {
					_ = bson.Unmarshal(row.CoveringBSON, &fullCov)
				}
				if fullCov == nil {
					fullCov = bson.M{globalconst.ID: row.DocID}
				}
				projDoc := make(bson.M, len(query.Projection))
				for _, fieldPath := range query.Projection {
					if val, ok := getNestedValue(fullCov, fieldPath); ok {
						setNestedValue(projDoc, fieldPath, val)
					}
				}
				projectedDocs = append(projectedDocs, projDoc)
				if err := budget.AddMem(int64(len(row.CoveringBSON) + 64)); err != nil {
					memErr = err
					return false
				}
				lastRawKey = append(lastRawKey[:0], row.RawIndexKey...)
				return true
			},
		)
		if memErr != nil {
			return nil, "", true, memErr
		}
		if scanErr != nil {
			if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
				return nil, "", true, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
			}
			return nil, "", true, scanErr
		}
		if projectedDocs == nil {
			projectedDocs = []bson.M{}
		}
		if hasMore && len(lastRawKey) > 0 {
			nextCursor = encodeKeysetCursor(plan.Spec.Name, lastRawKey)
		}
		return projectedDocs, nextCursor, true, nil
	}

	// Standard Index-Only Offset Skipping (no residual filter)
	if len(plan.ResidualFilter) == 0 {
		var seenKeys map[string]struct{}
		if plan.Spec.Multikey {
			seenKeys = make(map[string]struct{})
		}
		var targetKeys []string
		if limit > 0 {
			targetKeys = make([]string, 0, safePreallocCap(limit))
		}
		matchCount := 0
		var lastRawKey []byte
		hasMore := false
		var memErr error

		scanErr := colStore.StreamByIndexEx(
			budget.ctx,
			plan.Spec,
			plan.EqPrefix,
			plan.Low,
			plan.High,
			plan.LowInc,
			plan.HighInc,
			plan.LogicalDesc,
			afterKey,
			func(row store.IndexScanRow) bool {
				if seenKeys != nil {
					if _, dup := seenKeys[row.DocID]; dup {
						return true
					}
					if err := budget.AddMem(int64(len(row.DocID) + 32)); err != nil {
						memErr = err
						return false
					}
					seenKeys[row.DocID] = struct{}{}
				}
				matchCount++
				if matchCount <= offset {
					return true
				}
				if limit != -1 && len(targetKeys) >= limit {
					hasMore = true
					return false
				}
				targetKeys = append(targetKeys, row.DocID)
				if err := budget.AddMem(int64(len(row.DocID) + 16)); err != nil {
					memErr = err
					return false
				}
				lastRawKey = append(lastRawKey[:0], row.RawIndexKey...)
				return true
			},
		)
		if memErr != nil {
			return nil, "", true, memErr
		}
		if scanErr != nil {
			if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
				return nil, "", true, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
			}
			return nil, "", true, scanErr
		}

		var paginatedRaw []bson.Raw
			if len(targetKeys) > 0 {
			fetchedDocs := colStore.GetMany(targetKeys)
			paginatedRaw = make([]bson.Raw, 0, len(targetKeys))
			for _, k := range targetKeys {
				if vBytes, found := fetchedDocs[k]; found {
					if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
						return nil, "", true, err
					}
					paginatedRaw = append(paginatedRaw, bson.Raw(vBytes))
				}
			}
		} else {
			paginatedRaw = []bson.Raw{}
		}
		if hasMore && len(lastRawKey) > 0 {
			nextCursor = encodeKeysetCursor(plan.Spec.Name, lastRawKey)
		}
		return paginatedRaw, nextCursor, true, nil
	}

	// Index scan with residual filter evaluated in 128-doc micro-batches
	compiledEvaluator := h.compileFilter(plan.ResidualFilter)
	var seenKeys map[string]struct{}
	if plan.Spec.Multikey {
		seenKeys = make(map[string]struct{})
	}
	const fetchChunkSize = 128
	type keyAndRaw struct {
		docID  string
		rawKey []byte
	}
	pending := make([]keyAndRaw, 0, fetchChunkSize)
	var paginatedRaw []bson.Raw
	matchCount := 0
	var lastRawKey []byte
	hasMore := false
	done := false
	var memErr error

	flushPending := func() bool {
		if len(pending) == 0 {
			return true
		}
		ids := make([]string, len(pending))
		for i, p := range pending {
			ids[i] = p.docID
		}
		fetched := colStore.GetMany(ids)
		for _, p := range pending {
			vBytes, found := fetched[p.docID]
			if !found {
				continue
			}
			rawDoc := bson.Raw(vBytes)
			if !compiledEvaluator(rawDoc) {
				continue
			}
			matchCount++
			if matchCount <= offset {
				continue
			}
			if limit != -1 && len(paginatedRaw) >= limit {
				hasMore = true
				done = true
				pending = pending[:0]
				return false
			}
			if err := budget.AddMem(int64(len(vBytes) + 32)); err != nil {
				memErr = err
				done = true
				pending = pending[:0]
				return false
			}
			paginatedRaw = append(paginatedRaw, rawDoc)
			lastRawKey = append(lastRawKey[:0], p.rawKey...)
		}
		pending = pending[:0]
		return true
	}

	scanErr := colStore.StreamByIndexEx(
		budget.ctx,
		plan.Spec,
		plan.EqPrefix,
		plan.Low,
		plan.High,
		plan.LowInc,
		plan.HighInc,
		plan.LogicalDesc,
		afterKey,
		func(row store.IndexScanRow) bool {
			if seenKeys != nil {
				if _, dup := seenKeys[row.DocID]; dup {
					return true
				}
				if err := budget.AddMem(int64(len(row.DocID) + 32)); err != nil {
					memErr = err
					return false
				}
				seenKeys[row.DocID] = struct{}{}
			}
			rkCopy := make([]byte, len(row.RawIndexKey))
			copy(rkCopy, row.RawIndexKey)
			pending = append(pending, keyAndRaw{docID: row.DocID, rawKey: rkCopy})
			if len(pending) >= fetchChunkSize {
				return flushPending()
			}
			return true
		},
	)
	if memErr != nil {
		return nil, "", true, memErr
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			return nil, "", true, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		return nil, "", true, scanErr
	}
	if !done {
		flushPending()
		if memErr != nil {
			return nil, "", true, memErr
		}
	}
	if paginatedRaw == nil {
		paginatedRaw = []bson.Raw{}
	}
	if hasMore && len(lastRawKey) > 0 {
		nextCursor = encodeKeysetCursor(plan.Spec.Name, lastRawKey)
	}
	return paginatedRaw, nextCursor, true, nil
}

// =========================================================================
// EXTERNAL K-WAY MERGE SORT (SPILL TO DISK WHEN allow_disk_use=true)
// =========================================================================

const (
	maxExternalSortOpenRuns      = 64
	defaultMaxExternalSpillBytes = 2 << 30 // 2 GiB hard fallback cap when MaxDiskBytes quota is unset
)

type externalSorter struct {
	budget           *queryBudget
	orderBy          []OrderByClause
	tmpDir           string
	runID            uint64
	runSeq           int
	runFiles         []string
	chunk            []SortItem
	chunkMem         int64
	spilledDiskBytes int64
}

func newExternalSorter(budget *queryBudget, orderBy []OrderByClause) (*externalSorter, error) {
	tmpDir := os.TempDir()
	if eng := store.GetEngine(); eng != nil && eng.DataDir() != "" {
		cand := filepath.Join(eng.DataDir(), "tmp")
		if err := os.MkdirAll(cand, 0750); err == nil {
			tmpDir = cand
		}
	}
	return &externalSorter{
		budget:  budget,
		orderBy: orderBy,
		tmpDir:  tmpDir,
		runID:   externalSortRunSeq.Add(1),
	}, nil
}

func (s *externalSorter) Cleanup() {
	for _, f := range s.runFiles {
		_ = os.Remove(f)
	}
	s.runFiles = nil
	s.chunk = nil
}

func (s *externalSorter) Add(raw bson.Raw) error {
	vals := make([]any, len(s.orderBy))
	for i, ob := range s.orderBy {
		if val, ok := getRawValue(raw, ob.Field); ok {
			vals[i] = val
		}
	}
	itemMem := int64(len(raw) + 64 + len(vals)*24)
	s.chunk = append(s.chunk, SortItem{Raw: raw, Values: vals})
	s.chunkMem += itemMem

	if s.budget != nil && s.budget.maxMemBytes > 0 && s.chunkMem >= s.budget.maxMemBytes {
		if !s.budget.allowDiskUse {
			return fmt.Errorf("%w: in-memory sort exceeded budget (%d > %d bytes); set allow_disk_use=true",
				store.ErrResourceExhausted, s.chunkMem, s.budget.maxMemBytes)
		}
		if err := s.spillChunk(); err != nil {
			return err
		}
	}
	return nil
}

func (s *externalSorter) checkSpillDiskQuota(additionalBytes int64) error {
	if s.budget != nil {
		if err := s.budget.CheckCtx(); err != nil {
			return err
		}
	}
	nextTotal := s.spilledDiskBytes + additionalBytes
	maxSpill := int64(defaultMaxExternalSpillBytes)
	if s.budget != nil && s.budget.maxMemBytes > 0 {
		if scaled := s.budget.maxMemBytes * 32; scaled > 0 && scaled < maxSpill {
			if scaled < (64 << 20) {
				scaled = 64 << 20
			}
			maxSpill = scaled
		}
	}
	if eng := store.GetEngine(); eng != nil {
		if st, err := eng.Storage(); err == nil && st != nil {
			if dErr := st.CheckDiskSpace(); dErr != nil {
				return dErr
			}
		}
		if q := eng.GetQuota(); q.MaxDiskBytes > 0 {
			projected := eng.EffectiveDiskBytes() + nextTotal
			if projected > q.MaxDiskBytes {
				return &store.QuotaExceededError{
					Resource: "disk",
					Reason:   "external_sort_spill_exceeds_max_disk_bytes",
					Current:  projected,
					Limit:    q.MaxDiskBytes,
				}
			}
		}
	}
	if nextTotal > maxSpill {
		return fmt.Errorf("%w: external sort disk spill exceeded limit (%d > %d bytes)", store.ErrResourceExhausted, nextTotal, maxSpill)
	}
	return nil
}

func (s *externalSorter) spillChunk() error {
	if len(s.chunk) == 0 {
		return nil
	}
	var estDiskBytes int64
	for _, item := range s.chunk {
		estDiskBytes += int64(len(item.Raw) + 4)
	}
	if err := s.checkSpillDiskQuota(estDiskBytes); err != nil {
		return err
	}
	if len(s.runFiles) >= maxExternalSortOpenRuns {
		if err := s.compactOpenRuns(); err != nil {
			return err
		}
	}
	sortRawResults(s.chunk, s.orderBy)
	runPath := filepath.Join(s.tmpDir, fmt.Sprintf("lunadb_extsort_%d_%d.run", s.runID, s.runSeq))
	s.runSeq++
	f, err := os.OpenFile(runPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("failed to create external sort spill file: %w", err)
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	var lenBuf [4]byte
	for _, item := range s.chunk {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(item.Raw)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			_ = f.Close()
			_ = os.Remove(runPath)
			return err
		}
		if _, err := bw.Write(item.Raw); err != nil {
			_ = f.Close()
			_ = os.Remove(runPath)
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(runPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(runPath)
		return err
	}
	s.runFiles = append(s.runFiles, runPath)
	s.spilledDiskBytes += estDiskBytes
	s.chunk = s.chunk[:0]
	s.chunkMem = 0
	return nil
}

// compactOpenRuns merges all currently open spill runs into 1 consolidated sorted run so FD usage never exceeds maxExternalSortOpenRuns.
func (s *externalSorter) compactOpenRuns() error {
	if len(s.runFiles) <= 1 {
		return nil
	}
	mergedPath := filepath.Join(s.tmpDir, fmt.Sprintf("lunadb_extsort_%d_%d.run", s.runID, s.runSeq))
	s.runSeq++

	outF, err := os.OpenFile(mergedPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(outF, 64*1024)

	files := make([]*os.File, 0, len(s.runFiles))
	readers := make([]*bufio.Reader, 0, len(s.runFiles))
	closeInputs := func() {
		for _, f := range files {
			_ = f.Close()
		}
	}

	mh := &externalMergeHeap{orderBy: s.orderBy}
	for idx, p := range s.runFiles {
		f, oErr := os.Open(p)
		if oErr != nil {
			closeInputs()
			_ = outF.Close()
			_ = os.Remove(mergedPath)
			return oErr
		}
		files = append(files, f)
		br := bufio.NewReaderSize(f, 32*1024)
		readers = append(readers, br)
		item, ok, rErr := readNextSortItem(br, s.orderBy)
		if rErr != nil {
			closeInputs()
			_ = outF.Close()
			_ = os.Remove(mergedPath)
			return rErr
		}
		if ok {
			mh.entries = append(mh.entries, mergeEntry{item: item, runIdx: idx})
		}
	}
	heap.Init(mh)

	var lenBuf [4]byte
	var mergedBytes int64
	seen := 0
	for mh.Len() > 0 {
		seen++
		if seen&255 == 0 && s.budget != nil {
			if err := s.budget.CheckCtx(); err != nil {
				closeInputs()
				_ = outF.Close()
				_ = os.Remove(mergedPath)
				return err
			}
		}
		top := heap.Pop(mh).(mergeEntry)
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(top.item.Raw)))
		if _, wErr := bw.Write(lenBuf[:]); wErr != nil {
			closeInputs()
			_ = outF.Close()
			_ = os.Remove(mergedPath)
			return wErr
		}
		if _, wErr := bw.Write(top.item.Raw); wErr != nil {
			closeInputs()
			_ = outF.Close()
			_ = os.Remove(mergedPath)
			return wErr
		}
		mergedBytes += int64(len(top.item.Raw) + 4)

		nextItem, ok, rErr := readNextSortItem(readers[top.runIdx], s.orderBy)
		if rErr != nil {
			closeInputs()
			_ = outF.Close()
			_ = os.Remove(mergedPath)
			return rErr
		}
		if ok {
			heap.Push(mh, mergeEntry{item: nextItem, runIdx: top.runIdx})
		}
	}

	closeInputs()
	if err := bw.Flush(); err != nil {
		_ = outF.Close()
		_ = os.Remove(mergedPath)
		return err
	}
	if err := outF.Close(); err != nil {
		_ = os.Remove(mergedPath)
		return err
	}
	for _, oldPath := range s.runFiles {
		_ = os.Remove(oldPath)
	}
	s.runFiles = []string{mergedPath}
	s.spilledDiskBytes = mergedBytes
	return nil
}

type mergeEntry struct {
	item   SortItem
	runIdx int
}

type externalMergeHeap struct {
	entries []mergeEntry
	orderBy []OrderByClause
}

func (h *externalMergeHeap) Len() int      { return len(h.entries) }
func (h *externalMergeHeap) Swap(i, j int) { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }
func (h *externalMergeHeap) Push(x any)    { h.entries = append(h.entries, x.(mergeEntry)) }
func (h *externalMergeHeap) Pop() any {
	old := h.entries
	n := len(old)
	item := old[n-1]
	h.entries = old[:n-1]
	return item
}
func (h *externalMergeHeap) Less(i, j int) bool {
	return compareSortItems(h.entries[i].item, h.entries[j].item, h.orderBy) < 0
}

func compareSortItems(a, b SortItem, orderBy []OrderByClause) int {
	for i, ob := range orderBy {
		cmp := compareForSort(a.Values[i], b.Values[i])
		if cmp != 0 {
			if strings.EqualFold(ob.Direction, globalconst.SortDesc) {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func readNextSortItem(r *bufio.Reader, orderBy []OrderByClause) (SortItem, bool, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return SortItem{}, false, nil
		}
		return SortItem{}, false, err
	}
	docLen := binary.LittleEndian.Uint32(lenBuf[:])
	raw := make([]byte, docLen)
	if _, err := io.ReadFull(r, raw); err != nil {
		return SortItem{}, false, err
	}
	vals := make([]any, len(orderBy))
	for i, ob := range orderBy {
		if val, ok := getRawValue(bson.Raw(raw), ob.Field); ok {
			vals[i] = val
		}
	}
	return SortItem{Raw: bson.Raw(raw), Values: vals}, true, nil
}

// Finalize completes sorting and returns strictly the [offset, offset+limit) window.
func (s *externalSorter) Finalize(offset int, limit *int) ([]bson.Raw, error) {
	if limit != nil && *limit == 0 {
		return []bson.Raw{}, nil
	}

	// Pure in-memory fast path (no spill files were created)
	if len(s.runFiles) == 0 {
		if len(s.chunk) == 0 {
			return []bson.Raw{}, nil
		}
		if limit != nil && *limit > 0 && offset < len(s.chunk) && *limit < len(s.chunk)-offset {
			needed := offset + *limit
			pq := &RawResultHeap{
				items:   make([]SortItem, 0, safePreallocCap(needed)),
				orderBy: s.orderBy,
			}
			heap.Init(pq)
			for _, item := range s.chunk {
				if pq.Len() < needed {
					heap.Push(pq, item)
				} else if pq.LessItem(item, pq.items[0]) {
					heap.Pop(pq)
					heap.Push(pq, item)
				}
			}
			out := make([]bson.Raw, pq.Len())
			for i := pq.Len() - 1; i >= 0; i-- {
				out[i] = heap.Pop(pq).(SortItem).Raw
			}
			off := min(max(offset, 0), len(out))
			out = out[off:]
			if *limit < len(out) {
				out = out[:*limit]
			}
			return out, nil
		}
		sortRawResults(s.chunk, s.orderBy)
		off := min(max(offset, 0), len(s.chunk))
		end := len(s.chunk)
		if limit != nil && *limit >= 0 && off+*limit < end {
			end = off + *limit
		}
		out := make([]bson.Raw, 0, end-off)
		for i := off; i < end; i++ {
			out = append(out, s.chunk[i].Raw)
		}
		return out, nil
	}

	// Spill remaining tail chunk so all runs merge uniformly from disk via K-Way Min-Heap.
	if len(s.chunk) > 0 {
		if err := s.spillChunk(); err != nil {
			return nil, err
		}
	}

	files := make([]*os.File, 0, len(s.runFiles))
	readers := make([]*bufio.Reader, 0, len(s.runFiles))
	defer func() {
		for _, f := range files {
			_ = f.Close()
		}
	}()

	mh := &externalMergeHeap{orderBy: s.orderBy}
	for idx, path := range s.runFiles {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
		br := bufio.NewReaderSize(f, 32*1024)
		readers = append(readers, br)
		item, ok, err := readNextSortItem(br, s.orderBy)
		if err != nil {
			return nil, err
		}
		if ok {
			mh.entries = append(mh.entries, mergeEntry{item: item, runIdx: idx})
		}
	}
	heap.Init(mh)

	var out []bson.Raw
	if limit != nil && *limit > 0 {
		out = make([]bson.Raw, 0, safePreallocCap(*limit))
	}
	emitted := 0
	seen := 0
	for mh.Len() > 0 {
		if seen&255 == 0 {
			if err := s.budget.CheckCtx(); err != nil {
				return nil, err
			}
			if seen > 0 {
				runtime.Gosched()
			}
		}
		top := heap.Pop(mh).(mergeEntry)
		seen++
		if seen > offset {
			out = append(out, top.item.Raw)
			emitted++
			if limit != nil && emitted >= *limit {
				break
			}
		}
		nextItem, ok, err := readNextSortItem(readers[top.runIdx], s.orderBy)
		if err != nil {
			return nil, err
		}
		if ok {
			heap.Push(mh, mergeEntry{item: nextItem, runIdx: top.runIdx})
		}
	}
	if out == nil {
		out = []bson.Raw{}
	}
	return out, nil
}

// =========================================================================
// LOCK-FREE PARALLEL GROUP BY (ZERO MUTEXES DURING PEBBLE SCAN!)
// =========================================================================

func mergeAggAccumulator(dst, src *aggAccumulator, numOps int) {
	for i := 0; i < numOps; i++ {
		dst.NonNullCount[i] += src.NonNullCount[i]
		if src.NumericCount[i] > 0 {
			if dst.NumericCount[i] == 0 {
				dst.Mins[i] = src.Mins[i]
				dst.Maxs[i] = src.Maxs[i]
			} else {
				if src.Mins[i] < dst.Mins[i] {
					dst.Mins[i] = src.Mins[i]
				}
				if src.Maxs[i] > dst.Maxs[i] {
					dst.Maxs[i] = src.Maxs[i]
				}
			}
			dst.NumericCount[i] += src.NumericCount[i]
			dst.Sums[i] += src.Sums[i]
		}
	}
}

func (h *ConnectionHandler) streamAggregationsLockFree(budget *queryBudget, colStore store.DataStore, query *Query) ([]bson.M, error) {
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	memProfile := "default"
	if eng := store.GetEngine(); eng != nil {
		memProfile = eng.MemoryProfile()
	}
	maxWorkers := storage.ComputeParallelScanWorkers(memProfile, runtime.GOMAXPROCS(0))
	// Pre-allocate independent per-worker maps & reusable scratch buffers -> ZERO lock contention and ZERO workerID collision!
	workerMaps := make([]map[string]*aggAccumulator, maxWorkers)
	workerBufs := make([][]byte, maxWorkers)
	workerRawVals := make([][]bson.RawValue, maxWorkers)
	workerRawFound := make([][]bool, maxWorkers)
	for i := 0; i < maxWorkers; i++ {
		workerMaps[i] = make(map[string]*aggAccumulator, 64)
		workerBufs[i] = make([]byte, 0, 128)
		if len(parsedGroupPaths) > 0 {
			workerRawVals[i] = make([]bson.RawValue, len(parsedGroupPaths))
			workerRawFound[i] = make([]bool, len(parsedGroupPaths))
		}
	}

	var budgetErr atomic.Value
	ctx, cancel := context.WithCancel(budget.ctx)
	defer cancel()

	scanErr := colStore.StreamAllValuesParallelContext(ctx, maxWorkers, func(workerID int, vBytes []byte) bool {
		item := bson.Raw(vBytes)
		keyBuf := workerBufs[workerID][:0]

		if len(parsedGroupPaths) == 0 {
			keyBuf = append(keyBuf, "_no_group_"...)
		} else {
			rawVals := workerRawVals[workerID]
			rawFound := workerRawFound[workerID]
			for i := range parsedGroupPaths {
				gv, lookErr := item.LookupErr(parsedGroupPaths[i]...)
				if lookErr != nil {
					keyBuf = append(keyBuf, byte(catNil))
					rawFound[i] = false
				} else {
					keyBuf = appendCanonicalGroupKeyOnly(keyBuf, gv)
					rawVals[i] = gv
					rawFound[i] = true
				}
			}
		}
		workerBufs[workerID] = keyBuf

		groups := workerMaps[workerID]
		// Zero-allocation Go compiler map lookup optimization via string(keyBuf)
		acc, exists := groups[string(keyBuf)]
		if !exists {
			if err := budget.AddMem(int64(len(keyBuf) + 128 + len(ops)*40)); err != nil {
				budgetErr.CompareAndSwap(nil, err)
				cancel()
				return false
			}
			var groupVals []any
			if len(parsedGroupPaths) > 0 {
				groupVals = make([]any, len(parsedGroupPaths))
				rawVals := workerRawVals[workerID]
				rawFound := workerRawFound[workerID]
				for i := range parsedGroupPaths {
					if rawFound[i] {
						groupVals[i] = extractGroupDisplayValue(rawVals[i])
					} else {
						groupVals[i] = nil
					}
				}
			}
			groupKeyOwned := string(keyBuf)
			acc = &aggAccumulator{
				GroupValues:  groupVals,
				NonNullCount: make([]int, len(ops)),
				NumericCount: make([]int, len(ops)),
				Sums:         make([]float64, len(ops)),
				Mins:         make([]float64, len(ops)),
				Maxs:         make([]float64, len(ops)),
			}
			groups[groupKeyOwned] = acc
		}
		accumulateDocIntoGroup(acc, item, ops)
		return true
	})

	if v := budgetErr.Load(); v != nil {
		return nil, v.(error)
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			return nil, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		return nil, scanErr
	}

	// Single-threaded O(workers * groups) final merge (zero contention!)
	merged := workerMaps[0]
	for w := 1; w < maxWorkers; w++ {
		for k, srcAcc := range workerMaps[w] {
			if dstAcc, ok := merged[k]; ok {
				mergeAggAccumulator(dstAcc, srcAcc, len(ops))
			} else {
				merged[k] = srcAcc
			}
		}
	}

	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	aggregatedResults := make([]bson.M, 0, len(merged))
	for _, acc := range merged {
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

// logSlowQuery logs queries exceeding LUNADB_SLOW_QUERY_THRESHOLD without exposing sensitive payloads.
func logSlowQuery(collectionName string, duration time.Duration, query *Query) {
	obs.Global.QueryCount.Add(1)
	obs.Global.QueryLatencySumNs.Add(uint64(duration.Nanoseconds()))
	thresh := time.Duration(defaultSlowQueryThresholdNs.Load())
	if thresh > 0 && duration >= thresh {
		obs.Global.TotalSlowQueries.Add(1)
		slog.Warn("Slow query detected",
			"collection", collectionName,
			"duration_ms", duration.Milliseconds(),
			"has_filter", len(query.Filter) > 0,
			"order_by_len", len(query.OrderBy),
			"group_by_len", len(query.GroupBy),
			"lookups_len", len(query.Lookups),
			"allow_disk_use", query.AllowDiskUse,
		)
	}
}

// Keep unused imports clean if needed.
var _ = bytes.Compare
var _ = sort.Strings
