package handler

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// =========================================================================
// BATCHED INDEX JOIN & BOUNDED HASH JOIN ENGINE (1-2 LEVELS, ZERO N+1)
// =========================================================================

const (
	joinIndexBatchSize = 256
	joinPKBatchSize    = 512
)

func (h *ConnectionHandler) validateLookups(lookups []LookupClause, depth int) error {
	if len(lookups) == 0 {
		return nil
	}
	if depth > MaxLookupDepth {
		return fmt.Errorf("%w: lookup nesting exceeds maximum depth of %d", errQueryBadRequest, MaxLookupDepth)
	}
	for _, lk := range lookups {
		if err := ValidateUserCollectionName(lk.FromCollection); err != nil {
			return fmt.Errorf("%w: invalid lookup target collection '%s': %v", errQueryUnauthorized, lk.FromCollection, err)
		}
		if !h.hasPermission(lk.FromCollection, globalconst.PermissionRead) {
			return fmt.Errorf("%w: UNAUTHORIZED: You do not have read permission for lookup collection '%s'", errQueryUnauthorized, lk.FromCollection)
		}
		if strings.TrimSpace(lk.LocalField) == "" || strings.TrimSpace(lk.ForeignField) == "" || strings.TrimSpace(lk.As) == "" {
			return fmt.Errorf("%w: lookup requires non-empty localField, foreignField, and as", errQueryBadRequest)
		}
		if lk.Limit != nil && *lk.Limit < 0 {
			return fmt.Errorf("%w: lookup limit cannot be negative (%d)", errQueryBadRequest, *lk.Limit)
		}
		for _, ob := range lk.OrderBy {
			if strings.TrimSpace(ob.Field) == "" {
				return fmt.Errorf("%w: lookup order_by field cannot be empty", errQueryBadRequest)
			}
			dir := strings.ToLower(strings.TrimSpace(ob.Direction))
			if dir != "" && dir != globalconst.SortAsc && dir != globalconst.SortDesc {
				return fmt.Errorf("%w: invalid lookup sort direction '%s'", errQueryBadRequest, ob.Direction)
			}
		}
		if err := validateFilterRegexes(lk.Filter); err != nil {
			return err
		}
		if len(lk.Lookups) > 0 {
			if err := h.validateLookups(lk.Lookups, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// joinKeyToken produces a comparable string key for any scalar BSON value (never panicking on slices/maps).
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

func joinKeyTokenFromRaw(rv bson.RawValue) (string, bool) {
	switch rv.Type {
	case bsontype.Int32:
		return joinKeyToken(int64(rv.Int32()))
	case bsontype.Int64:
		return joinKeyToken(rv.Int64())
	case bsontype.Double:
		return joinKeyToken(rv.Double())
	case bsontype.String:
		return "s:" + rv.StringValue(), true
	case bsontype.Boolean:
		if rv.Boolean() {
			return "b:1", true
		}
		return "b:0", true
	case bsontype.DateTime:
		var buf [10]byte
		buf[0] = 't'
		buf[1] = ':'
		binary.BigEndian.PutUint64(buf[2:10], uint64(rv.DateTime()))
		return string(buf[:]), true
	default:
		return "", false
	}
}

// extractScalarJoinTargets extracts one or multiple scalar join keys (flattening nested arrays from chained 1-to-N lookups).
func extractScalarJoinTargets(doc bson.M, fieldPath string) []any {
	val, ok := getNestedValue(doc, fieldPath)
	if !ok || val == nil {
		return nil
	}
	var out []any
	var flatten func(v any, depth int)
	flatten = func(v any, depth int) {
		if v == nil || depth > 8 {
			return
		}
		switch tv := v.(type) {
		case bson.A:
			for _, elem := range tv {
				flatten(elem, depth+1)
			}
		case []any:
			for _, elem := range tv {
				flatten(elem, depth+1)
			}
		default:
			if _, ok := joinKeyToken(v); ok {
				out = append(out, v)
			}
		}
	}
	flatten(val, 0)
	return out
}

func isLookupCoveringIndex(
	h *ConnectionHandler,
	foreignCol store.DataStore,
	spec store.IndexSpec,
	lk LookupClause,
) bool {
	if len(spec.Include) == 0 || len(lk.Projection) == 0 {
		return false
	}
	if spec.EffectiveType() != store.IndexTypeBTree {
		return false
	}
	if spec.State != "" && spec.State != store.IndexStateReady {
		return false
	}
	if len(spec.PartialFilter) > 0 && !filterImpliesPartial(lk.Filter, spec.PartialFilter) {
		return false
	}
	if h != nil && h.hasDirtyTxCollection(lk.FromCollection) {
		return false
	}
	resFields, okRes := extractFilterLeafFields(lk.Filter)
	if !okRes {
		return false
	}
	ttlFields := foreignCol.TTLFields()
	required := make([]string, 0, len(lk.Projection)+len(lk.OrderBy)+len(resFields)+len(lk.Lookups)+len(ttlFields))
	required = append(required, lk.Projection...)
	for _, ob := range lk.OrderBy {
		required = append(required, ob.Field)
	}
	required = append(required, resFields...)
	for _, nested := range lk.Lookups {
		required = append(required, nested.LocalField)
	}
	required = append(required, ttlFields...)
	return areFieldsCoveredByIndex(spec, required, true)
}

func extractRawDocID(raw bson.Raw) string {
	rv, err := raw.LookupErr(globalconst.ID)
	if err != nil || rv.Type != bsontype.String {
		return ""
	}
	return rv.StringValue()
}

func projectRawDocToMap(raw bson.Raw, projection []string, parsedProj [][]string, docID string) bson.M {
	proj := make(bson.M, len(projection))
	for i, fieldPath := range projection {
		rv, err := raw.LookupErr(parsedProj[i]...)
		if err != nil {
			if fieldPath == globalconst.ID && docID != "" {
				proj[globalconst.ID] = docID
				continue
			}
			// Handle array-of-subdoc projection paths (e.g. "items.price") consistently with applyProjection.
			if len(parsedProj[i]) > 1 {
				var docMap bson.M
				if uErr := bson.Unmarshal(raw, &docMap); uErr == nil {
					if v, ok := getNestedValue(docMap, fieldPath); ok {
						setNestedValue(proj, fieldPath, v)
					}
				}
			}
			continue
		}
		setNestedValue(proj, fieldPath, rawValueToProjectedAny(rv))
	}
	return proj
}

func (h *ConnectionHandler) executeLookups(budget *queryBudget, finalDocs []bson.M, lookups []LookupClause) error {
	totalFanout := 0
	return h.executeLookupsDepth(budget, finalDocs, lookups, 1, &totalFanout)
}

func (h *ConnectionHandler) executeLookupsDepth(
	budget *queryBudget,
	parentDocs []bson.M,
	lookups []LookupClause,
	depth int,
	totalFanout *int,
) error {
	if depth > MaxLookupDepth {
		return fmt.Errorf("%w: lookup nesting exceeds maximum depth of %d", errQueryBadRequest, MaxLookupDepth)
	}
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
		if len(parentDocs) == 0 {
			continue
		}
		foreignColStore, exists := h.CollectionManager.GetCollectionIfExists(lookupSpec.FromCollection)
		if !exists {
			for i := range parentDocs {
				parentDocs[i][lookupSpec.As] = []bson.M{}
			}
			continue
		}
		tokenToSampleVal := make(map[string]any)
		docTokens := make([][]string, len(parentDocs))

		for i := range parentDocs {
			if i&255 == 0 {
				if err := budget.CheckCtx(); err != nil {
					return err
				}
				if i > 0 {
					runtime.Gosched()
				}
			}
			targets := extractScalarJoinTargets(parentDocs[i], lookupSpec.LocalField)
			seenParentTok := make(map[string]struct{}, len(targets))
			for _, tVal := range targets {
				if tok, ok := joinKeyToken(tVal); ok {
					if _, dup := seenParentTok[tok]; dup {
						continue
					}
					seenParentTok[tok] = struct{}{}
					docTokens[i] = append(docTokens[i], tok)
					if _, exists := tokenToSampleVal[tok]; !exists {
						tokenToSampleVal[tok] = tVal
					}
				}
			}
		}

		if len(tokenToSampleVal) == 0 {
			for i := range parentDocs {
				parentDocs[i][lookupSpec.As] = []bson.M{}
			}
			continue
		}

		var filterFn func(bson.Raw) bool
		if len(lookupSpec.Filter) > 0 {
			filterFn = h.compileFilter(lookupSpec.Filter)
		}

		tokenToRawDocs := make(map[string][]bson.Raw, len(tokenToSampleVal))

		if lookupSpec.ForeignField == globalconst.ID {
			if err := h.executeBatchedPKJoin(budget, foreignColStore, tokenToSampleVal, filterFn, tokenToRawDocs); err != nil {
				return err
			}
		} else if spec, ok := foreignColStore.GetIndexByField(lookupSpec.ForeignField); ok && len(spec.PartialFilter) == 0 {
			if err := h.executeBatchedIndexJoin(budget, foreignColStore, spec, lookupSpec, tokenToSampleVal, filterFn, tokenToRawDocs); err != nil {
				return err
			}
		} else {
			if err := h.executeBoundedHashJoin(budget, foreignColStore, lookupSpec, tokenToSampleVal, filterFn, tokenToRawDocs); err != nil {
				return err
			}
		}

		parsedProj := make([][]string, len(lookupSpec.Projection))
		for i, p := range lookupSpec.Projection {
			parsedProj[i] = strings.Split(p, ".")
		}
		hasNested := len(lookupSpec.Lookups) > 0
		var allChildren []bson.M

		for i := range parentDocs {
			if i&255 == 0 {
				if err := budget.CheckCtx(); err != nil {
					return err
				}
				if i > 0 {
					runtime.Gosched()
				}
			}
			var matchedRaw []bson.Raw
			seenDocIDs := make(map[string]struct{})
			for _, tok := range docTokens[i] {
				for _, rawDoc := range tokenToRawDocs[tok] {
					idStr := extractRawDocID(rawDoc)
					if idStr != "" {
						if _, dup := seenDocIDs[idStr]; dup {
							continue
						}
						seenDocIDs[idStr] = struct{}{}
					}
					matchedRaw = append(matchedRaw, rawDoc)
				}
			}

			if len(lookupSpec.OrderBy) > 0 && len(matchedRaw) > 1 {
				items := make([]SortItem, len(matchedRaw))
				for j, rawDoc := range matchedRaw {
					vals := make([]any, len(lookupSpec.OrderBy))
					for k, ob := range lookupSpec.OrderBy {
						vals[k], _ = getRawValue(rawDoc, ob.Field)
					}
					items[j] = SortItem{Raw: rawDoc, Values: vals}
				}
				sortRawResults(items, lookupSpec.OrderBy)
				for j := range items {
					matchedRaw[j] = items[j].Raw
				}
			}

			if lookupSpec.Limit != nil && *lookupSpec.Limit >= 0 && *lookupSpec.Limit < len(matchedRaw) {
				matchedRaw = matchedRaw[:*lookupSpec.Limit]
			}

			*totalFanout += len(matchedRaw)
			if budget != nil && budget.maxFanout > 0 && *totalFanout > budget.maxFanout {
				return fmt.Errorf("%w: lookup fanout exceeded limit (%d joined documents)", store.ErrResourceExhausted, budget.maxFanout)
			}

			joined := make([]bson.M, 0, len(matchedRaw))
			for j, rawDoc := range matchedRaw {
				if j&255 == 0 {
					if err := budget.CheckCtx(); err != nil {
						return err
					}
					if j > 0 {
						runtime.Gosched()
					}
				}
				if err := budget.AddMem(int64(len(rawDoc)*2 + 128)); err != nil {
					return err
				}
				if !hasNested && len(lookupSpec.Projection) > 0 {
					joined = append(joined, projectRawDocToMap(rawDoc, lookupSpec.Projection, parsedProj, extractRawDocID(rawDoc)))
					continue
				}
				var child bson.M
				if err := bson.Unmarshal(rawDoc, &child); err == nil && child != nil {
					joined = append(joined, child)
					if hasNested {
						allChildren = append(allChildren, child)
					}
				}
			}
			parentDocs[i][lookupSpec.As] = joined
		}

		if hasNested && len(allChildren) > 0 {
			if err := h.executeLookupsDepth(budget, allChildren, lookupSpec.Lookups, depth+1, totalFanout); err != nil {
				return err
			}
			if len(lookupSpec.Projection) > 0 {
				nestedAsFields := make([]string, 0, len(lookupSpec.Lookups))
				for _, nl := range lookupSpec.Lookups {
					nestedAsFields = append(nestedAsFields, nl.As)
				}
				for i := range parentDocs {
					children, ok := parentDocs[i][lookupSpec.As].([]bson.M)
					if !ok {
						continue
					}
					projectedChildren := make([]bson.M, 0, len(children))
					for _, child := range children {
						projChild := make(bson.M, len(lookupSpec.Projection)+len(nestedAsFields))
						for _, fieldPath := range lookupSpec.Projection {
							if v, exists := getNestedValue(child, fieldPath); exists {
								setNestedValue(projChild, fieldPath, v)
							}
						}
						for _, asField := range nestedAsFields {
							if v, exists := child[asField]; exists {
								projChild[asField] = v
							}
						}
						projectedChildren = append(projectedChildren, projChild)
					}
					parentDocs[i][lookupSpec.As] = projectedChildren
				}
			}
		}
	}
	return nil
}

func (h *ConnectionHandler) executeBatchedPKJoin(
	budget *queryBudget,
	foreignColStore store.DataStore,
	tokenToSampleVal map[string]any,
	filterFn func(bson.Raw) bool,
	out map[string][]bson.Raw,
) error {
	idToTok := make(map[string]string, len(tokenToSampleVal))
	ids := make([]string, 0, len(tokenToSampleVal))
	for tok, sampleVal := range tokenToSampleVal {
		if idStr, isStr := sampleVal.(string); isStr && idStr != "" {
			idToTok[idStr] = tok
			ids = append(ids, idStr)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)

	var snap storage.Snapshot
	if eng := store.GetEngine(); eng != nil {
		engStorage, sErr := eng.Storage()
		if sErr != nil {
			return sErr
		}
		s, nErr := engStorage.NewSnapshot(budget.ctx)
		if nErr != nil {
			if errors.Is(nErr, context.DeadlineExceeded) || errors.Is(nErr, context.Canceled) {
				return fmt.Errorf("%w: %v", store.ErrTimeout, nErr)
			}
			return nErr
		}
		snap = s
		defer snap.Close()
	}

	processed := 0
	for start := 0; start < len(ids); start += joinPKBatchSize {
		if err := budget.CheckCtx(); err != nil {
			return err
		}
		runtime.Gosched()
		end := min(start+joinPKBatchSize, len(ids))
		chunk := ids[start:end]

		err := foreignColStore.GetManyOrdered(budget.ctx, snap, chunk, func(id string, payloadView []byte) error {
			processed++
			if processed&255 == 0 {
				if cErr := budget.CheckCtx(); cErr != nil {
					return cErr
				}
				runtime.Gosched()
			}
			rawView := bson.Raw(payloadView)
			if filterFn != nil && !filterFn(rawView) {
				return nil
			}
			if mErr := budget.AddMem(int64(len(payloadView) + 64)); mErr != nil {
				return mErr
			}
			rawCopy := append(bson.Raw(nil), payloadView...)
			if tok, ok := idToTok[id]; ok {
				out[tok] = append(out[tok], rawCopy)
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return fmt.Errorf("%w: %v", store.ErrTimeout, err)
			}
			return err
		}
	}
	return nil
}

type encodedJoinKey struct {
	tok       string
	sampleVal any
	encoded   []byte
}

func (h *ConnectionHandler) executeBatchedIndexJoin(
	budget *queryBudget,
	foreignColStore store.DataStore,
	spec store.IndexSpec,
	lookupSpec LookupClause,
	tokenToSampleVal map[string]any,
	filterFn func(bson.Raw) bool,
	out map[string][]bson.Raw,
) error {
	colDesc := spec.Fields[0].IsDesc()
	sortedKeys := make([]encodedJoinKey, 0, len(tokenToSampleVal))
	for tok, sampleVal := range tokenToSampleVal {
		enc := storage.EncodeScalar(sampleVal, colDesc)
		if len(enc) == 0 {
			continue
		}
		sortedKeys = append(sortedKeys, encodedJoinKey{
			tok:       tok,
			sampleVal: sampleVal,
			encoded:   enc,
		})
	}
	if len(sortedKeys) == 0 {
		return nil
	}
	sort.Slice(sortedKeys, func(i, j int) bool {
		return bytes.Compare(sortedKeys[i].encoded, sortedKeys[j].encoded) < 0
	})

	var snap storage.Snapshot
	if eng := store.GetEngine(); eng != nil {
		engStorage, sErr := eng.Storage()
		if sErr != nil {
			return sErr
		}
		s, nErr := engStorage.NewSnapshot(budget.ctx)
		if nErr != nil {
			if errors.Is(nErr, context.DeadlineExceeded) || errors.Is(nErr, context.Canceled) {
				return fmt.Errorf("%w: %v", store.ErrTimeout, nErr)
			}
			return nErr
		}
		snap = s
		defer snap.Close()
	}

	useCovering := isLookupCoveringIndex(h, foreignColStore, spec, lookupSpec)
	hasTTL := len(foreignColStore.TTLFields()) > 0
	scanNow := time.Now().UTC()

	for start := 0; start < len(sortedKeys); start += joinIndexBatchSize {
		if err := budget.CheckCtx(); err != nil {
			return err
		}
		runtime.Gosched()
		end := min(start+joinIndexBatchSize, len(sortedKeys))
		batch := sortedKeys[start:end]

		var batchTokIDs map[string][]string
		var batchDocIDSet map[string]struct{}
		if !useCovering {
			batchTokIDs = make(map[string][]string, len(batch))
			batchDocIDSet = make(map[string]struct{}, len(batch)*2)
		}

		var memErr error
		for _, entry := range batch {
			if err := budget.CheckCtx(); err != nil {
				return err
			}
			seenPerTok := make(map[string]struct{})
			scanErr := foreignColStore.StreamByIndexExWithSnapshot(
				budget.ctx,
				snap,
				spec,
				[]any{entry.sampleVal},
				nil, nil, false, false, false, nil,
				func(row store.IndexScanRow) bool {
					if _, dup := seenPerTok[row.DocID]; dup {
						return true
					}
					seenPerTok[row.DocID] = struct{}{}
					if useCovering {
						if hasTTL && len(row.CoveringBSON) > 0 && foreignColStore.IsPayloadExpiredTTL(row.CoveringBSON, scanNow) {
							return true
						}
						rawCov := bson.Raw(row.CoveringBSON)
						if filterFn != nil && !filterFn(rawCov) {
							return true
						}
						if err := budget.AddMem(int64(len(row.CoveringBSON) + 64)); err != nil {
							memErr = err
							return false
						}
						covCopy := append(bson.Raw(nil), row.CoveringBSON...)
						out[entry.tok] = append(out[entry.tok], covCopy)
						return true
					}
					if err := budget.AddMem(32); err != nil {
						memErr = err
						return false
					}
					batchTokIDs[entry.tok] = append(batchTokIDs[entry.tok], row.DocID)
					batchDocIDSet[row.DocID] = struct{}{}
					return true
				},
			)
			if memErr != nil {
				return memErr
			}
			if scanErr != nil {
				if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
					return fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
				}
				return scanErr
			}
		}

		if useCovering || len(batchDocIDSet) == 0 {
			continue
		}

		batchDocIDs := make([]string, 0, len(batchDocIDSet))
		for id := range batchDocIDSet {
			batchDocIDs = append(batchDocIDs, id)
		}
		sort.Strings(batchDocIDs)

		fetchedRaw := make(map[string]bson.Raw, len(batchDocIDs))
		processed := 0
		for fStart := 0; fStart < len(batchDocIDs); fStart += joinPKBatchSize {
			if err := budget.CheckCtx(); err != nil {
				return err
			}
			runtime.Gosched()
			fEnd := min(fStart+joinPKBatchSize, len(batchDocIDs))
			chunk := batchDocIDs[fStart:fEnd]

			gErr := foreignColStore.GetManyOrdered(budget.ctx, snap, chunk, func(id string, payloadView []byte) error {
				processed++
				if processed&255 == 0 {
					if cErr := budget.CheckCtx(); cErr != nil {
						return cErr
					}
					runtime.Gosched()
				}
				rawView := bson.Raw(payloadView)
				if filterFn != nil && !filterFn(rawView) {
					return nil
				}
				if mErr := budget.AddMem(int64(len(payloadView) + 64)); mErr != nil {
					return mErr
				}
				fetchedRaw[id] = append(bson.Raw(nil), payloadView...)
				return nil
			})
			if gErr != nil {
				if errors.Is(gErr, context.DeadlineExceeded) || errors.Is(gErr, context.Canceled) {
					return fmt.Errorf("%w: %v", store.ErrTimeout, gErr)
				}
				return gErr
			}
		}

		for tok, fIDs := range batchTokIDs {
			for _, id := range fIDs {
				if rawDoc, exists := fetchedRaw[id]; exists {
					out[tok] = append(out[tok], rawDoc)
				}
			}
		}
	}
	return nil
}

func (h *ConnectionHandler) executeBoundedHashJoin(
	budget *queryBudget,
	foreignColStore store.DataStore,
	lookupSpec LookupClause,
	tokenToSampleVal map[string]any,
	filterFn func(bson.Raw) bool,
	out map[string][]bson.Raw,
) error {
	if eng := store.GetEngine(); eng != nil {
		releaseAnalytical, semErr := eng.AcquireAnalyticalScan(budget.ctx)
		if semErr != nil {
			return fmt.Errorf("%w: %v", store.ErrTimeout, semErr)
		}
		defer releaseAnalytical()
	}

	if err := budget.AddMem(int64(len(tokenToSampleVal)) * 96); err != nil {
		return err
	}

	parsedForeignPath := strings.Split(lookupSpec.ForeignField, ".")
	memProfile := "balanced"
	if eng := store.GetEngine(); eng != nil {
		memProfile = eng.MemoryProfile()
	}
	maxWorkers := storage.ComputeParallelScanWorkers(memProfile, runtime.GOMAXPROCS(0))

	workerMatches := make([]map[string][]bson.Raw, maxWorkers)
	workerScratch := make([][]bson.RawValue, maxWorkers)
	workerSeenToks := make([]map[string]struct{}, maxWorkers)
	for w := 0; w < maxWorkers; w++ {
		workerMatches[w] = make(map[string][]bson.Raw)
		workerSeenToks[w] = make(map[string]struct{}, 4)
	}

	var budgetErr atomic.Value
	scanCtx, cancel := context.WithCancel(budget.ctx)
	defer cancel()

	scanErr := foreignColStore.StreamAllValuesParallelContext(scanCtx, maxWorkers, func(w int, payloadView []byte) bool {
		rawView := bson.Raw(payloadView)
		vals := lookupRawValues(rawView, parsedForeignPath, workerScratch[w])
		workerScratch[w] = vals
		if len(vals) == 0 {
			return true
		}

		seenToks := workerSeenToks[w]
		clear(seenToks)
		matchedAny := false
		for _, rv := range vals {
			tok, ok := joinKeyTokenFromRaw(rv)
			if !ok {
				continue
			}
			if _, needed := tokenToSampleVal[tok]; needed {
				seenToks[tok] = struct{}{}
				matchedAny = true
			}
		}
		if !matchedAny {
			return true
		}
		if filterFn != nil && !filterFn(rawView) {
			return true
		}
		if err := budget.AddMem(int64(len(payloadView) + 64)); err != nil {
			budgetErr.CompareAndSwap(nil, err)
			cancel()
			return false
		}
		rawCopy := append(bson.Raw(nil), payloadView...)
		wm := workerMatches[w]
		for tok := range seenToks {
			wm[tok] = append(wm[tok], rawCopy)
		}
		return true
	})

	if v := budgetErr.Load(); v != nil {
		return v.(error)
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			return fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		return scanErr
	}

	for w := 0; w < maxWorkers; w++ {
		for tok, docs := range workerMatches[w] {
			out[tok] = append(out[tok], docs...)
		}
	}
	return nil
}

func (h *ConnectionHandler) buildJoinExplainPlans(lookups []LookupClause, depth int) []bson.M {
	if len(lookups) == 0 || depth > MaxLookupDepth {
		return nil
	}
	var plans []bson.M
	for _, lk := range lookups {
		strategy := "Bounded Hash Join"
		indexUsed := ""
		covering := false

		if lk.ForeignField == globalconst.ID {
			strategy = "Batched Index Join"
			indexUsed = globalconst.ID
		} else if h.CollectionManager != nil {
			if foreignCol, exists := h.CollectionManager.GetCollectionIfExists(lk.FromCollection); exists {
				if spec, ok := foreignCol.GetIndexByField(lk.ForeignField); ok && len(spec.PartialFilter) == 0 {
					strategy = "Batched Index Join"
					indexUsed = spec.Name
					covering = isLookupCoveringIndex(h, foreignCol, spec, lk)
				}
			}
		}

		plans = append(plans, bson.M{
			"as":             lk.As,
			"from":           lk.FromCollection,
			"strategy":       strategy,
			"index_used":     indexUsed,
			"depth":          depth,
			"covering_index": covering,
		})
		if len(lk.Lookups) > 0 {
			plans = append(plans, h.buildJoinExplainPlans(lk.Lookups, depth+1)...)
		}
	}
	return plans
}
