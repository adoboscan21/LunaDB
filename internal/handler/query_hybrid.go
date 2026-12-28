package handler

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func (h *ConnectionHandler) getHybridDocsMany(colStore store.DataStore, keys []string) (map[string][]byte, error) {
	if h != nil && h.CurrentTransactionID != "" && h.TransactionManager != nil {
		colName := colStore.CollectionName()
		out := make(map[string][]byte, len(keys))
		for _, k := range keys {
			v, found, err := h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, colName, k)
			if err != nil {
				return nil, err
			}
			if found {
				out[k] = v
			}
		}
		return out, nil
	}
	return colStore.GetMany(keys), nil
}

func (h *ConnectionHandler) makeHybridFilterFn(
	budget *queryBudget,
	colStore store.DataStore,
	evalFilter func(bson.Raw) bool,
) func(snap storage.Snapshot) func(docID string) (bool, error) {
	return func(snap storage.Snapshot) func(docID string) (bool, error) {
		return func(docID string) (bool, error) {
			if err := budget.CheckCtx(); err != nil {
				return false, err
			}
			if snap != nil {
				rawB, found, err := colStore.GetWithSnapshot(snap, docID)
				if err != nil || !found {
					return false, err
				}
				return evalFilter(bson.Raw(rawB)), nil
			}
			rawB, found := colStore.Get(docID)
			if !found {
				return false, nil
			}
			return evalFilter(bson.Raw(rawB)), nil
		}
	}
}

func (h *ConnectionHandler) execSearchVector(
	ctx context.Context,
	colStore store.DataStore,
	opts store.VectorSearchOptions,
	makeFilterFn func(snap storage.Snapshot) func(docID string) (bool, error),
) ([]store.VectorSearchHit, store.VectorSearchStats, error) {
	if h != nil && h.CurrentTransactionID != "" && h.TransactionManager != nil {
		var hits []store.VectorSearchHit
		var st store.VectorSearchStats
		var sErr error
		txErr := h.TransactionManager.WithTxSnapshot(h.CurrentTransactionID, func(snap storage.Snapshot, startSeq uint64) error {
			opts.Snapshot = snap
			opts.ReadSeq = startSeq
			opts.BypassCache = true
			if makeFilterFn != nil {
				opts.FilterFn = makeFilterFn(snap)
			}
			hits, st, sErr = colStore.SearchVector(ctx, opts)
			return sErr
		})
		if txErr != nil {
			return nil, st, txErr
		}
		return hits, st, nil
	}
	if makeFilterFn != nil {
		opts.FilterFn = makeFilterFn(nil)
	}
	return colStore.SearchVector(ctx, opts)
}

func validateHybridSearchClauses(query *Query) error {
	if query.Search == nil && query.VectorSearch == nil {
		return nil
	}
	if query.AfterCursor != "" {
		return fmt.Errorf("%w: after_cursor is not supported with search or vector_search queries", errQueryBadRequest)
	}
	if s := query.Search; s != nil {
		op := strings.ToLower(strings.TrimSpace(s.Operator))
		if op != "" && op != "or" && op != "and" {
			return fmt.Errorf("%w: invalid search operator '%s' (must be 'or' or 'and')", errQueryBadRequest, s.Operator)
		}
		if math.IsNaN(s.MinScore) || math.IsInf(s.MinScore, 0) || s.MinScore < 0 {
			return fmt.Errorf("%w: search min_score must be a finite number >= 0", errQueryBadRequest)
		}
	}
	if vs := query.VectorSearch; vs != nil {
		if len(vs.Vector) == 0 || len(vs.Vector) > store.MaxVectorDimensions {
			return fmt.Errorf("%w: vector_search vector length %d must be in [1, %d]", errQueryBadRequest, len(vs.Vector), store.MaxVectorDimensions)
		}
		for i, v := range vs.Vector {
			if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) > math.MaxFloat32 {
				return fmt.Errorf("%w: vector_search vector[%d] must be a finite float32", errQueryBadRequest, i)
			}
		}
		if vs.K < 1 || vs.K > 1000 {
			return fmt.Errorf("%w: vector_search k (%d) must be in [1, 1000]", errQueryBadRequest, vs.K)
		}
		if vs.EfSearch < 0 || vs.EfSearch > store.MaxHNSWEfSearch {
			return fmt.Errorf("%w: vector_search ef_search (%d) must be in [0, %d]", errQueryBadRequest, vs.EfSearch, store.MaxHNSWEfSearch)
		}
		if vs.MaxDistance != nil && (math.IsNaN(*vs.MaxDistance) || math.IsInf(*vs.MaxDistance, 0) || *vs.MaxDistance < 0) {
			return fmt.Errorf("%w: vector_search max_distance must be finite and >= 0", errQueryBadRequest)
		}
	}
	return nil
}

func convertFloat64VecToFloat32(in []float64) []float32 {
	out := make([]float32, len(in))
	for i, v := range in {
		out[i] = float32(v)
	}
	return out
}

type hybridVectorPlanInfo struct {
	spec        store.IndexSpec
	strategy    string // "none" | "pre_filter" | "beam_filter" | "post_filter"
	effectiveEf int
	estCost     int
	indexUsed   string
}

func (h *ConnectionHandler) planVectorHybridStrategy(
	colStore store.DataStore,
	query *Query,
	cardCache map[uintptr]int,
) (hybridVectorPlanInfo, error) {
	const maxInt = int(^uint(0) >> 1)
	vs := query.VectorSearch
	spec, ok := colStore.FindVectorIndex(vs.Field, vs.Index)
	if !ok || spec.Vector == nil {
		target := vs.Index
		if target == "" {
			target = vs.Field
		}
		return hybridVectorPlanInfo{}, fmt.Errorf("%w: vector index '%s' not found on collection '%s'", store.ErrInvalidIndexField, target, colStore.CollectionName())
	}

	k := vs.K
	ef := vs.EfSearch
	if ef <= 0 {
		ef = store.DefaultHNSWEfSearch
	}
	if ef < k*2 {
		ef = k * 2
	}
	if ef > store.MaxHNSWEfSearch {
		ef = store.MaxHNSWEfSearch
	}

	info := hybridVectorPlanInfo{
		spec:        spec,
		strategy:    "none",
		effectiveEf: ef,
		estCost:     maxInt,
		indexUsed:   spec.Name,
	}
	if len(query.Filter) == 0 {
		return info, nil
	}

	n := int(colStore.EstimatedDocCount())
	if n < 1 {
		n = 1
	}
	est := h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
	info.estCost = est

	preThresh := max(512, int(0.05*float64(n)))
	beamThresh := max(preThresh, int(0.50*float64(n)))

	if est != maxInt && est <= preThresh {
		info.strategy = "pre_filter"
		if fIdx, _ := h.determineSelectedFilterIndexWithMode(colStore, query.Filter, cardCache); fIdx != "" {
			info.indexUsed = spec.Name + " + " + fIdx
		}
		return info, nil
	}
	if (est != maxInt && est <= beamThresh) || (est == maxInt && n <= 50000) {
		info.strategy = "beam_filter"
		scaled := ef * 4
		if scaled < 128 {
			scaled = 128
		}
		if scaled > store.MaxHNSWEfSearch {
			scaled = store.MaxHNSWEfSearch
		}
		info.effectiveEf = scaled
		return info, nil
	}
	info.strategy = "post_filter"
	if ef < k*4 {
		info.effectiveEf = min(k*4, store.MaxHNSWEfSearch)
	}
	return info, nil
}

func (h *ConnectionHandler) resolveExactBTreeCandidateSet(
	budget *queryBudget,
	colStore store.DataStore,
	filter map[string]any,
	maxCandidates int,
	cardCache map[uintptr]int,
) (map[string]struct{}, bool, error) {
	keys, usedIdx, remFilter, err := h.findCandidateKeysFromFilterContext(budget.ctx, colStore, filter, cardCache)
	if err != nil || !usedIdx || len(keys) > maxCandidates {
		return nil, false, err
	}
	if err := budget.AddMem(int64(len(keys)) * 40); err != nil {
		return nil, false, err
	}
	if len(remFilter) == 0 {
		set := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			set[k] = struct{}{}
		}
		return set, true, nil
	}
	evalRem := h.compileFilter(remFilter)
	set := make(map[string]struct{}, len(keys))
	const chunk = 256
	for i := 0; i < len(keys); i += chunk {
		if err := budget.CheckCtx(); err != nil {
			return nil, false, err
		}
		end := min(i+chunk, len(keys))
		fetched, gErr := h.getHybridDocsMany(colStore, keys[i:end])
		if gErr != nil {
			return nil, false, gErr
		}
		for _, k := range keys[i:end] {
			if rawB, ok := fetched[k]; ok && evalRem(bson.Raw(rawB)) {
				set[k] = struct{}{}
			}
		}
	}
	return set, true, nil
}

func injectScoreFieldsBSON(rawDoc []byte, score *float64, distance *float64, bm25Score *float64) ([]byte, error) {
	var doc bson.M
	if err := bson.Unmarshal(rawDoc, &doc); err != nil || doc == nil {
		return nil, err
	}
	if score != nil {
		doc["_score"] = *score
	}
	if distance != nil {
		doc["_distance"] = *distance
	}
	if bm25Score != nil {
		doc["_bm25_score"] = *bm25Score
	}
	return bson.Marshal(doc)
}

func (h *ConnectionHandler) executeHybridSearchQuery(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
) (any, string, error) {
	const maxInt = int(^uint(0) >> 1)
	cardCache := make(map[uintptr]int)
	hasFilter := len(query.Filter) > 0
	var evalFilter func(bson.Raw) bool
	if hasFilter {
		evalFilter = h.compileFilter(query.Filter)
	}

	const maxSafeWindow = 50000
	isAggregationOrCount := len(query.Aggregations) > 0 || len(query.GroupBy) > 0 || query.Count || query.Distinct != ""
	var desiredWindow int
	if query.Limit != nil && !isAggregationOrCount && len(query.OrderBy) == 0 {
		if *query.Limit == 0 {
			return []bson.Raw{}, "", nil
		}
		if *query.Limit >= maxSafeWindow || query.Offset >= maxSafeWindow || *query.Limit > maxSafeWindow-query.Offset {
			desiredWindow = maxSafeWindow
		} else {
			desiredWindow = *query.Limit + query.Offset
		}
	} else {
		desiredWindow = max(int(colStore.EstimatedDocCount()), 1000)
		if desiredWindow > maxSafeWindow {
			desiredWindow = maxSafeWindow
		}
	}

	type scoredEntry struct {
		docID     string
		score     *float64
		distance  *float64
		bm25Score *float64
	}
	var orderedEntries []scoredEntry
	filterAlreadyVerified := false

	switch {
	// 1. Pure Full-Text BM25 Search (+ optional structured Filter)
	case query.Search != nil && query.VectorSearch == nil:
		ftSpec, ok := colStore.FindFullTextIndex(query.Search.Index)
		if !ok {
			if strings.TrimSpace(query.Search.Index) != "" {
				return nil, "", fmt.Errorf("%w: fulltext index '%s' not found on collection '%s'", store.ErrInvalidIndexField, query.Search.Index, colStore.CollectionName())
			}
			return nil, "", fmt.Errorf("%w: no fulltext index defined on collection '%s'", store.ErrInvalidIndexField, colStore.CollectionName())
		}
		var candSet map[string]struct{}
		if hasFilter {
			est := h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
			if est != maxInt && est <= 2000 {
				_, totalDF, _ := colStore.EstimateFullTextPostings(budget.ctx, ftSpec, query.Search.Query)
				if totalDF >= uint64(est) || est <= 512 {
					if cs, okCS, cErr := h.resolveExactBTreeCandidateSet(budget, colStore, query.Filter, 2000, cardCache); cErr != nil {
						return nil, "", cErr
					} else if okCS {
						candSet = cs
						filterAlreadyVerified = true
					}
				}
			}
		}
		ftLimit := desiredWindow
		if hasFilter && !filterAlreadyVerified {
			if desiredWindow > maxSafeWindow/4 {
				ftLimit = maxSafeWindow
			} else {
				ftLimit = max(desiredWindow*4, 512)
			}
			if estN := colStore.EstimatedDocCount(); isAggregationOrCount && estN > uint64(ftLimit) {
				if estN > uint64(maxSafeWindow) {
					ftLimit = maxSafeWindow
				} else {
					ftLimit = int(estN)
				}
			}
		}
		hits, _, sErr := colStore.SearchFullText(budget.ctx, store.TextSearchOptions{
			Query:        query.Search.Query,
			IndexName:    ftSpec.Name,
			Operator:     query.Search.Operator,
			Phrases:      query.Search.Phrases,
			MinScore:     query.Search.MinScore,
			Limit:        ftLimit,
			CandidateIDs: candSet,
			OnMemAlloc:   budget.AddMem,
		})
		if sErr != nil {
			return nil, "", sErr
		}
		orderedEntries = make([]scoredEntry, len(hits))
		for i := range hits {
			sc := hits[i].Score
			orderedEntries[i] = scoredEntry{docID: hits[i].DocID, score: &sc}
		}

	// 2. Pure Vector HNSW Search (+ optional adaptive structured Filter)
	case query.VectorSearch != nil && query.Search == nil:
		vs := query.VectorSearch
		planInfo, pErr := h.planVectorHybridStrategy(colStore, query, cardCache)
		if pErr != nil {
			return nil, "", pErr
		}
		var candSet map[string]struct{}
		var makeFilterFn func(snap storage.Snapshot) func(docID string) (bool, error)
		strategy := planInfo.strategy
		dirtyTx := h != nil && h.CurrentTransactionID != "" && h.hasDirtyTxCollection(colStore.CollectionName())

		if strategy == "pre_filter" {
			n := max(int(colStore.EstimatedDocCount()), 1)
			preCap := max(2048, int(0.10*float64(n)))
			cs, okCS, cErr := h.resolveExactBTreeCandidateSet(budget, colStore, query.Filter, preCap, cardCache)
			if cErr != nil {
				return nil, "", cErr
			}
			if okCS {
				candSet = cs
				filterAlreadyVerified = !dirtyTx
			} else {
				strategy = "beam_filter"
			}
		}
		if strategy == "beam_filter" {
			if cs, okCS, cErr := h.resolveExactBTreeCandidateSet(budget, colStore, query.Filter, 50000, cardCache); cErr != nil {
				return nil, "", cErr
			} else if okCS {
				candSet = cs
				filterAlreadyVerified = !dirtyTx
			} else {
				makeFilterFn = h.makeHybridFilterFn(budget, colStore, evalFilter)
				filterAlreadyVerified = !dirtyTx
			}
		}

		hits, _, vErr := h.execSearchVector(budget.ctx, colStore, store.VectorSearchOptions{
			Field:        vs.Field,
			IndexName:    planInfo.spec.Name,
			Vector:       convertFloat64VecToFloat32(vs.Vector),
			K:            vs.K,
			EfSearch:     planInfo.effectiveEf,
			MaxDistance:  vs.MaxDistance,
			Strategy:     strategy,
			CandidateIDs: candSet,
			OnMemAlloc:   budget.AddMem,
		}, makeFilterFn)
		if vErr != nil {
			return nil, "", vErr
		}
		if strategy == "post_filter" && hasFilter {
			filteredHits := make([]store.VectorSearchHit, 0, min(len(hits), vs.K))
			const chunk = 128
			for i := 0; i < len(hits) && len(filteredHits) < vs.K; i += chunk {
				end := min(i+chunk, len(hits))
				ids := make([]string, end-i)
				for j := i; j < end; j++ {
					ids[j-i] = hits[j].DocID
				}
				fetched, gErr := h.getHybridDocsMany(colStore, ids)
				if gErr != nil {
					return nil, "", gErr
				}
				for j := i; j < end; j++ {
					if rawB, ok := fetched[hits[j].DocID]; ok && evalFilter(bson.Raw(rawB)) {
						filteredHits = append(filteredHits, hits[j])
						if len(filteredHits) >= vs.K {
							break
						}
					}
				}
			}
			hits = filteredHits
			filterAlreadyVerified = true
		}
		orderedEntries = make([]scoredEntry, len(hits))
		for i := range hits {
			sc := hits[i].Score
			dt := hits[i].Distance
			orderedEntries[i] = scoredEntry{docID: hits[i].DocID, score: &sc, distance: &dt}
		}

	// 3. Combined Full-Text BM25 + Vector HNSW Search (Reciprocal Rank Fusion!)
	default:
		vs := query.VectorSearch
		planInfo, pErr := h.planVectorHybridStrategy(colStore, query, cardCache)
		if pErr != nil {
			return nil, "", pErr
		}
		var candSet map[string]struct{}
		var makeFilterFn func(snap storage.Snapshot) func(docID string) (bool, error)
		strategy := planInfo.strategy
		dirtyTx := h != nil && h.CurrentTransactionID != "" && h.hasDirtyTxCollection(colStore.CollectionName())

		if hasFilter {
			if strategy == "pre_filter" {
				cs, okCS, cErr := h.resolveExactBTreeCandidateSet(budget, colStore, query.Filter, 4096, cardCache)
				if cErr != nil {
					return nil, "", cErr
				}
				if okCS {
					candSet = cs
					filterAlreadyVerified = !dirtyTx
				} else {
					strategy = "beam_filter"
				}
			}
			if strategy == "beam_filter" {
				if cs, okCS, cErr := h.resolveExactBTreeCandidateSet(budget, colStore, query.Filter, 50000, cardCache); cErr != nil {
					return nil, "", cErr
				} else if okCS {
					candSet = cs
					filterAlreadyVerified = !dirtyTx
				} else {
					makeFilterFn = h.makeHybridFilterFn(budget, colStore, evalFilter)
				}
			}
		}
		vecHits, _, vErr := h.execSearchVector(budget.ctx, colStore, store.VectorSearchOptions{
			Field:        vs.Field,
			IndexName:    planInfo.spec.Name,
			Vector:       convertFloat64VecToFloat32(vs.Vector),
			K:            vs.K,
			EfSearch:     planInfo.effectiveEf,
			MaxDistance:  vs.MaxDistance,
			Strategy:     strategy,
			CandidateIDs: candSet,
			OnMemAlloc:   budget.AddMem,
		}, makeFilterFn)
		if vErr != nil {
			return nil, "", vErr
		}
		ftLimit := max(vs.K*2, desiredWindow)
		if hasFilter && candSet == nil {
			if desiredWindow > maxSafeWindow/4 {
				ftLimit = maxSafeWindow
			} else {
				ftLimit = max(ftLimit, max(desiredWindow*4, 512))
			}
		}
		ftHits, _, fErr := colStore.SearchFullText(budget.ctx, store.TextSearchOptions{
			Query:        query.Search.Query,
			IndexName:    query.Search.Index,
			Operator:     query.Search.Operator,
			Phrases:      query.Search.Phrases,
			MinScore:     query.Search.MinScore,
			Limit:        ftLimit,
			CandidateIDs: candSet,
			OnMemAlloc:   budget.AddMem,
		})
		if fErr != nil {
			return nil, "", fErr
		}
		type rrfAcc struct {
			rrf       float64
			bm25Score *float64
			distance  *float64
		}
		fused := make(map[string]*rrfAcc, len(vecHits)+len(ftHits))
		for rank, h := range vecHits {
			d := h.Distance
			fused[h.DocID] = &rrfAcc{
				rrf:      1.0 / float64(60+rank+1),
				distance: &d,
			}
		}
		for rank, h := range ftHits {
			bs := h.Score
			acc, exists := fused[h.DocID]
			if !exists {
				acc = &rrfAcc{}
				fused[h.DocID] = acc
			}
			acc.rrf += 1.0 / float64(60+rank+1)
			acc.bm25Score = &bs
		}
		orderedEntries = make([]scoredEntry, 0, len(fused))
		for id, acc := range fused {
			sc := acc.rrf
			orderedEntries = append(orderedEntries, scoredEntry{
				docID:     id,
				score:     &sc,
				distance:  acc.distance,
				bm25Score: acc.bm25Score,
			})
		}
		sort.Slice(orderedEntries, func(i, j int) bool {
			if *orderedEntries[i].score != *orderedEntries[j].score {
				return *orderedEntries[i].score > *orderedEntries[j].score
			}
			return orderedEntries[i].docID < orderedEntries[j].docID
		})
	}

	// Materialize matched BSON documents in chunks, verifying residual Filter if needed and injecting _score / _distance.
	finalRawResults := make([]bson.Raw, 0, min(len(orderedEntries), 256))
	const fetchChunk = 256
	for start := 0; start < len(orderedEntries); start += fetchChunk {
		if err := budget.CheckCtx(); err != nil {
			return nil, "", err
		}
		end := min(start+fetchChunk, len(orderedEntries))
		chunkEntries := orderedEntries[start:end]
		keys := make([]string, len(chunkEntries))
		for i, e := range chunkEntries {
			keys[i] = e.docID
		}
		fetched, gErr := h.getHybridDocsMany(colStore, keys)
		if gErr != nil {
			return nil, "", gErr
		}
		for _, e := range chunkEntries {
			rawB, found := fetched[e.docID]
			if !found {
				continue
			}
			if hasFilter && !filterAlreadyVerified && !evalFilter(bson.Raw(rawB)) {
				continue
			}
			enriched, mErr := injectScoreFieldsBSON(rawB, e.score, e.distance, e.bm25Score)
			if mErr != nil {
				continue
			}
			if err := budget.AddMem(int64(len(enriched) + 32)); err != nil {
				return nil, "", err
			}
			finalRawResults = append(finalRawResults, bson.Raw(enriched))
		}
	}

	// Apply DISTINCT / COUNT / Aggregations / OrderBy / Pagination / Lookups / Projection identically to standard queries!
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
			keyBuf = appendCanonicalGroupKeyOnly(keyBuf[:0], rv)
			val := extractGroupDisplayValue(rv)
			if val == nil {
				continue
			}
			tok := string(keyBuf)
			if _, seen := distinctKeys[tok]; !seen {
				distinctKeys[tok] = struct{}{}
				resultList = append(resultList, val)
			}
		}
		return applyDistinctPostProcessing(resultList, query), "", nil
	}

	if query.Count && len(query.Aggregations) == 0 && len(query.GroupBy) == 0 {
		return bson.M{globalconst.AggCount: len(finalRawResults)}, "", nil
	}

	if len(query.Aggregations) > 0 || len(query.GroupBy) > 0 {
		rows, err := h.aggregateRawSlice(budget, finalRawResults, query)
		if err != nil {
			return nil, "", err
		}
		return applyAggregatedPostProcessing(rows, query), "", nil
	}

	var paginatedRaw []bson.Raw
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

	if len(query.Lookups) == 0 && len(query.Projection) == 0 {
		return paginatedRaw, "", nil
	}

	finalDocs := make([]bson.M, 0, len(paginatedRaw))
	for _, raw := range paginatedRaw {
		var doc bson.M
		if err := bson.Unmarshal(raw, &doc); err == nil && doc != nil {
			finalDocs = append(finalDocs, doc)
		}
	}
	if len(query.Lookups) > 0 {
		if err := h.executeLookups(budget, finalDocs, query.Lookups); err != nil {
			return nil, "", err
		}
	}
	if len(query.Projection) > 0 {
		projected := make([]bson.M, 0, len(finalDocs))
		for _, fullDoc := range finalDocs {
			proj := make(bson.M)
			for _, fieldPath := range query.Projection {
				if value, ok := getNestedValue(fullDoc, fieldPath); ok {
					setNestedValue(proj, fieldPath, value)
				}
			}
			projected = append(projected, proj)
		}
		return projected, "", nil
	}
	return finalDocs, "", nil
}

func (h *ConnectionHandler) explainHybridSearchQuery(
	collectionName string,
	colStore store.DataStore,
	query *Query,
	startTime time.Time,
) (any, error) {
	const maxInt = int(^uint(0) >> 1)
	cardCache := make(map[uintptr]int)
	filterCost := maxInt
	if len(query.Filter) > 0 {
		filterCost = h.estimateFilterCardinalityCached(colStore, query.Filter, cardCache)
	}

	explainResult := bson.M{
		"collection":             collectionName,
		"index_only_scan":        false,
		"covering_index":         false,
		"index_only_offset_skip": false,
		"case_insensitive_index": false,
		"estimated_filter_cost":  filterCost,
		"estimated_doc_count":    int64(colStore.EstimatedDocCount()),
		"stats_available":        false,
		"used_index_merge":       false,
	}

	if query.VectorSearch != nil {
		planInfo, err := h.planVectorHybridStrategy(colStore, query, cardCache)
		if err != nil {
			return nil, err
		}
		scanType := "Vector HNSW KNN Scan"
		switch planInfo.strategy {
		case "pre_filter":
			scanType = "Vector Exact Pre-Filtered Scan"
		case "beam_filter", "post_filter":
			scanType = "Hybrid Filtered Vector HNSW Scan"
		}
		idxUsed := planInfo.indexUsed
		if query.Search != nil {
			ftSpec, ok := colStore.FindFullTextIndex(query.Search.Index)
			if !ok {
				return nil, fmt.Errorf("%w: fulltext index '%s' not found on collection '%s'", store.ErrInvalidIndexField, query.Search.Index, collectionName)
			}
			terms, _, _ := colStore.EstimateFullTextPostings(context.Background(), ftSpec, query.Search.Query)
			explainResult["search_terms"] = len(terms)
			idxUsed = idxUsed + " + " + ftSpec.Name
		}
		explainResult["scan_type"] = scanType
		explainResult["index_used"] = idxUsed
		explainResult["vector_metric"] = planInfo.spec.Vector.Metric
		explainResult["vector_quantization"] = planInfo.spec.Vector.Quantization
		explainResult["ef_search"] = planInfo.effectiveEf
		explainResult["hybrid_strategy"] = planInfo.strategy
		explainResult["execution_time"] = time.Since(startTime).String()
		if len(query.Lookups) > 0 {
			explainResult["join_plans"] = h.buildJoinExplainPlans(query.Lookups, 1)
		}
		return []bson.M{explainResult}, nil
	}

	ftSpec, ok := colStore.FindFullTextIndex(query.Search.Index)
	if !ok {
		if strings.TrimSpace(query.Search.Index) != "" {
			return nil, fmt.Errorf("%w: fulltext index '%s' not found on collection '%s'", store.ErrInvalidIndexField, query.Search.Index, collectionName)
		}
		return nil, fmt.Errorf("%w: no fulltext index defined on collection '%s'", store.ErrInvalidIndexField, collectionName)
	}
	terms, totalDF, _ := colStore.EstimateFullTextPostings(context.Background(), ftSpec, query.Search.Query)
	strategy := "none"
	idxUsed := ftSpec.Name
	if len(query.Filter) > 0 {
		if filterCost != maxInt && filterCost <= 2000 && (totalDF >= uint64(filterCost) || filterCost <= 512) {
			strategy = "pre_filter"
			if fIdx, _ := h.determineSelectedFilterIndexWithMode(colStore, query.Filter, cardCache); fIdx != "" {
				idxUsed = ftSpec.Name + " + " + fIdx
			}
		} else {
			strategy = "post_filter"
		}
	}
	explainResult["scan_type"] = "Full-Text BM25 WAND Scan"
	explainResult["index_used"] = idxUsed
	explainResult["search_terms"] = len(terms)
	explainResult["estimated_postings"] = int64(totalDF)
	explainResult["hybrid_strategy"] = strategy
	explainResult["execution_time"] = time.Since(startTime).String()
	if len(query.Lookups) > 0 {
		explainResult["join_plans"] = h.buildJoinExplainPlans(query.Lookups, 1)
	}
	return []bson.M{explainResult}, nil
}
