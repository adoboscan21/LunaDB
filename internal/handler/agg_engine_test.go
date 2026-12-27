package handler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

type aggSpyDataStore struct {
	store.DataStore
	getCalls           atomic.Int64
	getManyKeyCount    atomic.Int64
	getManyOrderedKeys atomic.Int64
	streamAllCalls     atomic.Int64
	streamParallel     atomic.Int64
	indexRowsScanned   atomic.Int64
}

func (s *aggSpyDataStore) Get(key string) ([]byte, bool) {
	s.getCalls.Add(1)
	return s.DataStore.Get(key)
}

func (s *aggSpyDataStore) GetMany(keys []string) map[string][]byte {
	s.getManyKeyCount.Add(int64(len(keys)))
	return s.DataStore.GetMany(keys)
}

func (s *aggSpyDataStore) GetManyOrdered(ctx context.Context, snap storage.Snapshot, keys []string, fn func(key string, payloadView []byte) error) error {
	s.getManyOrderedKeys.Add(int64(len(keys)))
	return s.DataStore.GetManyOrdered(ctx, snap, keys, fn)
}

func (s *aggSpyDataStore) StreamAll(callback func(key string, value []byte) bool) {
	s.streamAllCalls.Add(1)
	s.DataStore.StreamAll(callback)
}

func (s *aggSpyDataStore) StreamAllContext(ctx context.Context, callback func(key string, value []byte) bool) error {
	s.streamAllCalls.Add(1)
	return s.DataStore.StreamAllContext(ctx, callback)
}

func (s *aggSpyDataStore) StreamAllValuesParallelContext(ctx context.Context, maxWorkers int, callback func(workerID int, payloadView []byte) bool) error {
	s.streamParallel.Add(1)
	return s.DataStore.StreamAllValuesParallelContext(ctx, maxWorkers, callback)
}

func (s *aggSpyDataStore) StreamByIndexEx(
	ctx context.Context,
	spec store.IndexSpec,
	eqPrefix []any,
	low, high any,
	lowInc, highInc bool,
	descending bool,
	afterKey []byte,
	callback func(row store.IndexScanRow) bool,
) error {
	return s.DataStore.StreamByIndexEx(ctx, spec, eqPrefix, low, high, lowInc, highInc, descending, afterKey, func(row store.IndexScanRow) bool {
		s.indexRowsScanned.Add(1)
		return callback(row)
	})
}

func (s *aggSpyDataStore) nsDataReads() int64 {
	return s.getCalls.Load() + s.getManyKeyCount.Load() + s.getManyOrderedKeys.Load() + s.streamAllCalls.Load() + s.streamParallel.Load()
}

func TestCoveringStreamingGroupBy_ZeroNSDataReads_And_LimitShortCircuit(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	ctx := context.Background()

	// Part A: Single-column index without Include -> key-only Covering Streaming Group By + reverse ORDER BY + LIMIT/OFFSET short-circuit
	colA, err := env.cm.CreateCollection("cats_only")
	if err != nil {
		t.Fatalf("CreateCollection cats_only: %v", err)
	}
	if _, err := colA.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_cat",
		Fields: []store.IndexFieldSpec{{Field: "category", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_cat: %v", err)
	}
	cats := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	batchA := make(map[string][]byte, 250)
	for i := 0; i < 250; i++ {
		id := fmt.Sprintf("a_%04d", i)
		b, _ := bson.Marshal(bson.M{"_id": id, "category": cats[i%len(cats)]})
		batchA[id] = b
	}
	if _, _, err := colA.SetMany(batchA); err != nil {
		t.Fatalf("SetMany cats_only: %v", err)
	}

	spyA := &aggSpyDataStore{DataStore: colA}
	lim := 2
	qA := &Query{
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}},
		OrderBy:      []OrderByClause{{Field: "category", Direction: "desc"}},
		Offset:       1,
		Limit:        &lim,
	}
	expARes, err := h.explainQuery("cats_only", spyA, qA)
	if err != nil {
		t.Fatalf("explainQuery A: %v", err)
	}
	expA := expARes.([]bson.M)[0]
	if expA["scan_type"] != "Covering Streaming Group By" ||
		expA["covering_index"] != true ||
		expA["index_only_scan"] != true ||
		expA["streaming_group_by"] != true ||
		expA["index_only_offset_skip"] != true {
		t.Fatalf("unexpected EXPLAIN for key-only streaming group by: %v", expA)
	}

	resA, _, err := h.processCollectionQueryWithStoreEx("cats_only", spyA, qA)
	if err != nil {
		t.Fatalf("query A failed: %v", err)
	}
	rowsA := resA.([]bson.M)
	if len(rowsA) != 2 || rowsA[0]["category"] != "epsilon" || rowsA[1]["category"] != "delta" {
		t.Fatalf("expected [epsilon, delta], got %v", rowsA)
	}
	if rowsA[0]["cnt"] != 50 || rowsA[1]["cnt"] != 50 {
		t.Fatalf("expected cnt=50 for each group, got %v", rowsA)
	}
	if reads := spyA.nsDataReads(); reads != 0 {
		t.Fatalf("expected 0 NSData reads for key-only Covering Streaming Group By, got %d", reads)
	}
	// Walking DESC: gamma (50) skipped, epsilon (50) emitted, delta (50) emitted, stops at first beta row (151 rows total < 250).
	if scanned := spyA.indexRowsScanned.Load(); scanned >= 250 {
		t.Fatalf("expected LIMIT/OFFSET early termination (< 250 scanned index rows), got %d", scanned)
	}

	// Part B: Composite covering index (visibility ASC, category ASC) INCLUDE (likes) with WHERE, HAVING, ORDER BY, LIMIT/OFFSET
	colB, err := env.cm.CreateCollection("posts_cov_agg")
	if err != nil {
		t.Fatalf("CreateCollection posts_cov_agg: %v", err)
	}
	if _, err := colB.CreateIndexEx(ctx, store.IndexSpec{
		Name:    "idx_vis_cat_inc",
		Fields:  []store.IndexFieldSpec{{Field: "visibility", Direction: "asc"}, {Field: "category", Direction: "asc"}},
		Include: []string{"likes"},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_vis_cat_inc: %v", err)
	}
	batchB := make(map[string][]byte, 200)
	for i := 0; i < 200; i++ {
		id := fmt.Sprintf("b_%04d", i)
		vis := "public"
		if i%4 == 0 {
			vis = "private"
		}
		cat := cats[i%len(cats)]
		likes := int64((i % 10) + 1)
		if cat == "alpha" {
			likes = 1 // filtered out by HAVING sum_likes > 100
		}
		b, _ := bson.Marshal(bson.M{"_id": id, "visibility": vis, "category": cat, "likes": likes})
		batchB[id] = b
	}
	if _, _, err := colB.SetMany(batchB); err != nil {
		t.Fatalf("SetMany posts_cov_agg: %v", err)
	}

	spyB := &aggSpyDataStore{DataStore: colB}
	qB := &Query{
		Filter:  map[string]any{"field": "visibility", "op": "=", "value": "public"},
		GroupBy: []string{"category"},
		Aggregations: map[string]Aggregation{
			"cnt":       {Func: "count", Field: "*"},
			"sum_likes": {Func: "sum", Field: "likes"},
			"avg_likes": {Func: "avg", Field: "likes"},
			"min_likes": {Func: "min", Field: "likes"},
			"max_likes": {Func: "max", Field: "likes"},
		},
		Having:  map[string]any{"field": "sum_likes", "op": ">", "value": 100},
		OrderBy: []OrderByClause{{Field: "category", Direction: "asc"}},
		Offset:  1,
		Limit:   &lim,
	}
	resB, _, err := h.processCollectionQueryWithStoreEx("posts_cov_agg", spyB, qB)
	if err != nil {
		t.Fatalf("query B failed: %v", err)
	}
	rowsB := resB.([]bson.M)
	if len(rowsB) != 2 || rowsB[0]["category"] != "delta" || rowsB[1]["category"] != "epsilon" {
		t.Fatalf("expected [delta, epsilon] after HAVING+OFFSET+LIMIT, got %v", rowsB)
	}
	for _, r := range rowsB {
		if r["cnt"] != 30 {
			t.Fatalf("expected cnt=30 for category %v, got %v", r["category"], r["cnt"])
		}
		if r["min_likes"] == nil || r["max_likes"] == nil || r["avg_likes"] == nil {
			t.Fatalf("unexpected nil agg field in %v", r)
		}
	}
	if reads := spyB.nsDataReads(); reads != 0 {
		t.Fatalf("expected 0 NSData reads for composite Covering Streaming Group By, got %d", reads)
	}
	// gamma is never scanned after delta + epsilon emitted (stops on first gamma key).
	if scanned := spyB.indexRowsScanned.Load(); scanned >= 150 {
		t.Fatalf("expected early stop on composite Covering Streaming Group By (< 150 rows), got %d", scanned)
	}
}

func TestCoveringHashGroupBy_ZeroNSDataReads(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, err := env.cm.CreateCollection("hash_cov")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:    "idx_vis_score_inc",
		Fields:  []store.IndexFieldSpec{{Field: "visibility", Direction: "asc"}, {Field: "score", Direction: "desc"}},
		Include: []string{"category", "likes"},
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	batch := make(map[string][]byte, 80)
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("h_%04d", i)
		vis := "public"
		if i%2 == 0 {
			vis = "private"
		}
		cat := "tech"
		if i%4 == 3 {
			cat = "sports"
		}
		b, _ := bson.Marshal(bson.M{"_id": id, "visibility": vis, "score": i, "category": cat, "likes": int64(5)})
		batch[id] = b
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}

	spy := &aggSpyDataStore{DataStore: col}
	q := &Query{
		Filter:       map[string]any{"field": "visibility", "op": "=", "value": "public"},
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"sum_likes": {Func: "sum", Field: "likes"}, "cnt": {Func: "count", Field: "*"}},
		OrderBy:      []OrderByClause{{Field: "category", Direction: "asc"}},
	}
	expRes, err := h.explainQuery("hash_cov", spy, q)
	if err != nil {
		t.Fatalf("explainQuery: %v", err)
	}
	exp := expRes.([]bson.M)[0]
	if exp["scan_type"] != "Covering Hash Group By" || exp["covering_index"] != true || exp["streaming_group_by"] != false {
		t.Fatalf("expected Covering Hash Group By EXPLAIN, got %v", exp)
	}
	res, _, err := h.processCollectionQueryWithStoreEx("hash_cov", spy, q)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	rows := res.([]bson.M)
	if len(rows) != 2 || rows[0]["category"] != "sports" || rows[0]["sum_likes"] != float64(100) ||
		rows[1]["category"] != "tech" || rows[1]["sum_likes"] != float64(100) {
		t.Fatalf("unexpected Covering Hash Group By rows: %v", rows)
	}
	if reads := spy.nsDataReads(); reads != 0 {
		t.Fatalf("expected 0 NSData reads for Covering Hash Group By, got %d", reads)
	}
}

func TestCoveringGroupByGuards_Multikey_TTL_DirtyTX_Partial(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	ctx := context.Background()

	// 1. Multikey guard
	colMK, _ := env.cm.CreateCollection("mk_guard")
	if _, err := colMK.CreateIndexEx(ctx, store.IndexSpec{
		Name:     "idx_tags",
		Fields:   []store.IndexFieldSpec{{Field: "tags", Direction: "asc"}},
		Multikey: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx multikey: %v", err)
	}
	b1, _ := bson.Marshal(bson.M{"_id": "1", "tags": bson.A{"go", "db"}})
	b2, _ := bson.Marshal(bson.M{"_id": "2", "tags": bson.A{"go"}})
	_ = colMK.Insert("1", b1)
	_ = colMK.Insert("2", b2)
	qMK := &Query{GroupBy: []string{"tags"}, Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}}}
	if plan := planCompositeAggIndexScan(h, colMK, qMK); plan != nil {
		t.Fatalf("expected multikey index to be excluded from planCompositeAggIndexScan, got %v", plan.Spec.Name)
	}
	expMK, _ := h.explainQuery("mk_guard", colMK, qMK)
	if expMK.([]bson.M)[0]["covering_index"] != false || expMK.([]bson.M)[0]["streaming_group_by"] != false {
		t.Fatalf("expected non-covering EXPLAIN on multikey index, got %v", expMK)
	}

	// 2. TTL guards (uncovered index falls back, covered TTL skips expired lazily, unindexed parallel skips expired lazily)
	colTTL, _ := env.cm.CreateCollection("ttl_guard")
	if _, err := colTTL.CreateIndexEx(ctx, store.IndexSpec{
		Name:       "idx_ttl",
		Fields:     []store.IndexFieldSpec{{Field: "expires_at", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}
	if _, err := colTTL.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_cat_no_ttl",
		Fields: []store.IndexFieldSpec{{Field: "category", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_cat_no_ttl: %v", err)
	}
	oldTime := time.Now().UTC().Add(-5 * time.Second)
	futureTime := time.Now().UTC().Add(1 * time.Hour)
	for i := 0; i < 4; i++ {
		ts := futureTime
		if i < 2 {
			ts = oldTime
		}
		raw, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("t%d", i), "category": "news", "likes": int64(10), "expires_at": ts})
		_ = colTTL.Insert(fmt.Sprintf("t%d", i), raw)
	}
	qTTL := &Query{
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}, "sum_likes": {Func: "sum", Field: "likes"}},
	}
	// Uncovered index must NOT be chosen
	if plan := planCompositeAggIndexScan(h, colTTL, qTTL); plan != nil {
		t.Fatalf("expected uncovered TTL collection to fall back from Covering GROUP BY, got %v", plan.Spec.Name)
	}
	// Parallel scan fallback must lazily exclude the 2 expired docs
	resTTL, _, err := h.processCollectionQueryWithStoreEx("ttl_guard", colTTL, qTTL)
	if err != nil {
		t.Fatalf("ttl fallback query failed: %v", err)
	}
	rowsTTL := resTTL.([]bson.M)
	if len(rowsTTL) != 1 || rowsTTL[0]["cnt"] != 2 || rowsTTL[0]["sum_likes"] != float64(20) {
		t.Fatalf("expected 2 non-expired docs with sum=20, got %v", rowsTTL)
	}
	// Adding a covering index that INCLUDES expires_at enables Covering Streaming Group By AND lazily skips expired docs!
	if _, err := colTTL.CreateIndexEx(ctx, store.IndexSpec{
		Name:    "idx_cat_cov_ttl",
		Fields:  []store.IndexFieldSpec{{Field: "category", Direction: "asc"}},
		Include: []string{"likes", "expires_at"},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_cat_cov_ttl: %v", err)
	}
	spyTTL := &aggSpyDataStore{DataStore: colTTL}
	planTTL := planCompositeAggIndexScan(h, spyTTL, qTTL)
	if planTTL == nil || planTTL.Spec.Name != "idx_cat_cov_ttl" || !planTTL.IsStreaming {
		t.Fatalf("expected idx_cat_cov_ttl streaming plan, got %+v", planTTL)
	}
	resCovTTL, _, err := h.processCollectionQueryWithStoreEx("ttl_guard", spyTTL, qTTL)
	if err != nil {
		t.Fatalf("covering TTL query failed: %v", err)
	}
	rowsCovTTL := resCovTTL.([]bson.M)
	if len(rowsCovTTL) != 1 || rowsCovTTL[0]["cnt"] != 2 || rowsCovTTL[0]["sum_likes"] != float64(20) {
		t.Fatalf("expected 2 non-expired docs from covering TTL scan, got %v", rowsCovTTL)
	}
	if spyTTL.nsDataReads() != 0 {
		t.Fatalf("expected 0 NSData reads when TTL field is covered, got %d", spyTTL.nsDataReads())
	}

	// 3. Dirty TX guard (both planCompositeAggIndexScan AND planCompositeIndexScan)
	colTX, _ := env.cm.CreateCollection("tx_guard")
	if _, err := colTX.CreateIndexEx(ctx, store.IndexSpec{
		Name:    "idx_cat_tx",
		Fields:  []store.IndexFieldSpec{{Field: "category", Direction: "asc"}},
		Include: []string{"likes"},
	}); err != nil {
		t.Fatalf("CreateIndexEx tx: %v", err)
	}
	rawTX, _ := bson.Marshal(bson.M{"_id": "x1", "category": "a", "likes": int64(1)})
	_ = colTX.Insert("x1", rawTX)

	txID, txErr := env.tm.BeginEx(store.TxOptions{})
	if txErr != nil {
		t.Fatalf("BeginEx: %v", txErr)
	}
	defer func() { _ = env.tm.Rollback(txID) }()
	newRawTX, _ := bson.Marshal(bson.M{"_id": "x2", "category": "b", "likes": int64(2)})
	if err := env.tm.RecordWrite(txID, store.WriteOperation{
		Collection: "tx_guard",
		Key:        "x2",
		Value:      newRawTX,
		OpType:     store.OpTypeSet,
	}); err != nil {
		t.Fatalf("RecordWrite: %v", err)
	}
	txHandler := &ConnectionHandler{
		CollectionManager:    env.cm,
		TransactionManager:   env.tm,
		CurrentTransactionID: txID,
		IsAuthenticated:      true,
		IsRoot:               true,
	}
	if plan := planCompositeAggIndexScan(txHandler, colTX, qTTL); plan != nil {
		t.Fatalf("expected dirty TX to disable planCompositeAggIndexScan, got %v", plan.Spec.Name)
	}
	docPlan, err := planCompositeIndexScan(txHandler, colTX, &Query{Projection: []string{"_id", "category", "likes"}}, "", nil)
	if err != nil {
		t.Fatalf("planCompositeIndexScan: %v", err)
	}
	if docPlan != nil && docPlan.IsCovering {
		t.Fatalf("expected dirty TX to disable IsCovering on planCompositeIndexScan")
	}

	// 4. Partial index guard
	colPart, _ := env.cm.CreateCollection("part_guard")
	if _, err := colPart.CreateIndexEx(ctx, store.IndexSpec{
		Name:          "idx_partial_active",
		Fields:        []store.IndexFieldSpec{{Field: "category", Direction: "asc"}},
		PartialFilter: map[string]any{"field": "active", "op": "=", "value": true},
	}); err != nil {
		t.Fatalf("CreateIndexEx partial: %v", err)
	}
	if plan := planCompositeAggIndexScan(h, colPart, &Query{
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}},
	}); plan != nil {
		t.Fatalf("expected partial index to be skipped when filter does not imply active=true")
	}
}

func TestAggPrecision_NestedArrays_MultiTypeMinMax_NaNInfRejection(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, _ := env.cm.CreateCollection("precision_test")

	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	big1 := int64(9007199254740993) // 2^53 + 1
	big2 := int64(9007199254740994) // 2^53 + 2

	docs := []bson.M{
		{
			"_id":   "1",
			"grp":   "g",
			"big":   big1,
			"dbl":   10.5,
			"label": "zeta",
			"ts":    t2,
			"items": bson.A{bson.M{"price": int64(10)}, bson.M{"price": int64(25)}},
		},
		{
			"_id":   "2",
			"grp":   "g",
			"big":   int64(1),
			"dbl":   math.NaN(),
			"label": "alpha",
			"ts":    t1,
			"items": bson.A{},
		},
		{
			"_id":   "3",
			"grp":   "g",
			"big":   big2,
			"dbl":   math.Inf(1),
			"label": "middle",
			"ts":    t3,
		},
		{
			"_id": "4",
			"grp": "g",
			"dbl": math.Inf(-1),
		},
	}
	for _, d := range docs {
		raw, _ := bson.Marshal(d)
		if err := col.Insert(d["_id"].(string), raw); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}

	res, _, err := h.processCollectionQueryWithStoreEx("precision_test", col, &Query{
		GroupBy: []string{"grp"},
		Aggregations: map[string]Aggregation{
			"sum_big":      {Func: "sum", Field: "big"},
			"min_big":      {Func: "min", Field: "big"},
			"max_big":      {Func: "max", Field: "big"},
			"sum_dbl":      {Func: "sum", Field: "dbl"},
			"avg_dbl":      {Func: "avg", Field: "dbl"},
			"min_dbl":      {Func: "min", Field: "dbl"},
			"max_dbl":      {Func: "max", Field: "dbl"},
			"min_label":    {Func: "min", Field: "label"},
			"max_label":    {Func: "max", Field: "label"},
			"min_ts":       {Func: "min", Field: "ts"},
			"max_ts":       {Func: "max", Field: "ts"},
			"sum_items":    {Func: "sum", Field: "items.price"},
			"min_items":    {Func: "min", Field: "items.price"},
			"max_items":    {Func: "max", Field: "items.price"},
			"count_items":  {Func: "count", Field: "items.price"},
		},
	})
	if err != nil {
		t.Fatalf("precision query failed: %v", err)
	}
	row := res.([]bson.M)[0]
	wantSumBig := big1 + 1 + big2
	if got, ok := row["sum_big"].(int64); !ok || got != wantSumBig {
		t.Fatalf("sum_big = %v (%T), want int64(%d)", row["sum_big"], row["sum_big"], wantSumBig)
	}
	if row["min_big"] != int64(1) || row["max_big"] != big2 {
		t.Fatalf("min/max big = (%v, %v), want (1, %d)", row["min_big"], row["max_big"], big2)
	}
	if row["sum_dbl"] != 10.5 || row["avg_dbl"] != 10.5 || row["min_dbl"] != 10.5 || row["max_dbl"] != 10.5 {
		t.Fatalf("NaN/Inf leaked into dbl aggregations: sum=%v avg=%v min=%v max=%v", row["sum_dbl"], row["avg_dbl"], row["min_dbl"], row["max_dbl"])
	}
	if row["min_label"] != "alpha" || row["max_label"] != "zeta" {
		t.Fatalf("string min/max = (%v, %v), want (alpha, zeta)", row["min_label"], row["max_label"])
	}
	if row["min_ts"] != t1 || row["max_ts"] != t3 {
		t.Fatalf("datetime min/max = (%v, %v), want (%v, %v)", row["min_ts"], row["max_ts"], t1, t3)
	}
	if row["sum_items"] != float64(35) || row["min_items"] != int64(10) || row["max_items"] != int64(25) || row["count_items"] != 2 {
		t.Fatalf("nested array items.price agg mismatch: sum=%v min=%v max=%v count=%v",
			row["sum_items"], row["min_items"], row["max_items"], row["count_items"])
	}
}

func TestFilteredStreamingGroupBy_IndexedAndUnindexed_RespectsMemBudgetAndCancel(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, _ := env.cm.CreateCollection("filtered_stream")
	if _, err := col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:   "idx_status",
		Fields: []store.IndexFieldSpec{{Field: "status", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	batch := make(map[string][]byte, 1200)
	for i := 0; i < 1200; i++ {
		id := fmt.Sprintf("f_%04d", i)
		status := "active"
		if i%3 == 0 {
			status = "archived"
		}
		b, _ := bson.Marshal(bson.M{
			"_id":      id,
			"status":   status,
			"category": fmt.Sprintf("c_%03d", i%100),
			"amount":   int64(2),
			"tag":      i % 2,
		})
		batch[id] = b
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}

	spy := &aggSpyDataStore{DataStore: col}
	qIndexed := &Query{
		Filter:       map[string]any{"field": "status", "op": "=", "value": "active"},
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"sum_amt": {Func: "sum", Field: "amount"}},
	}
	expIdx, _ := h.explainQuery("filtered_stream", spy, qIndexed)
	if expIdx.([]bson.M)[0]["scan_type"] != "Streaming Aggregation Scan (Indexed)" {
		t.Fatalf("expected Streaming Aggregation Scan (Indexed), got %v", expIdx)
	}
	resIdx, _, err := h.processCollectionQueryWithStoreEx("filtered_stream", spy, qIndexed)
	if err != nil {
		t.Fatalf("indexed streaming GROUP BY failed: %v", err)
	}
	if len(resIdx.([]bson.M)) != 100 || spy.getManyOrderedKeys.Load() == 0 {
		t.Fatalf("expected 100 groups via GetManyOrdered, got len=%d orderedKeys=%d", len(resIdx.([]bson.M)), spy.getManyOrderedKeys.Load())
	}

	// Filtered unindexed -> Streaming Aggregation Scan (Filtered Parallel)
	qUnidx := &Query{
		Filter:       map[string]any{"field": "tag", "op": "=", "value": 1},
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"sum_amt": {Func: "sum", Field: "amount"}},
	}
	expUnidx, _ := h.explainQuery("filtered_stream", spy, qUnidx)
	if expUnidx.([]bson.M)[0]["scan_type"] != "Streaming Aggregation Scan (Filtered Parallel)" {
		t.Fatalf("expected Streaming Aggregation Scan (Filtered Parallel), got %v", expUnidx)
	}
	resUnidx, _, err := h.processCollectionQueryWithStoreEx("filtered_stream", spy, qUnidx)
	if err != nil {
		t.Fatalf("unindexed filtered streaming GROUP BY failed: %v", err)
	}
	if len(resUnidx.([]bson.M)) != 50 || spy.streamParallel.Load() == 0 {
		t.Fatalf("expected 50 groups via StreamAllValuesParallelContext, got len=%d parallelCalls=%d", len(resUnidx.([]bson.M)), spy.streamParallel.Load())
	}

	// Tiny budget triggers ErrResourceExhausted (set directly via budget helper since MaxMemoryMB is integer MB).
	tinyBudget := &queryBudget{ctx: context.Background(), maxMemBytes: 100}
	if _, err := h.streamAggregationsParallel(tinyBudget, col, qUnidx, h.compileFilter(qUnidx.Filter)); !errors.Is(err, store.ErrResourceExhausted) {
		t.Fatalf("expected ErrResourceExhausted from tiny budget, got %v", err)
	}

	// Cancelled context returns ErrTimeout.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := h.processCollectionQueryWithContextEx(cancelCtx, "filtered_stream", col, qUnidx); !errors.Is(err, store.ErrTimeout) {
		t.Fatalf("expected ErrTimeout on cancelled ctx, got %v", err)
	}
}

func TestCoveringIndexOnlyScanZeroUnmarshalProjection(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, _ := env.cm.CreateCollection("cov_proj")
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:       "idx_ttl",
		Fields:     []store.IndexFieldSpec{{Field: "expires_at", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:    "idx_vis_seq_cov",
		Fields:  []store.IndexFieldSpec{{Field: "visibility", Direction: "asc"}, {Field: "seq", Direction: "asc"}},
		Include: []string{"meta.author", "score", "expires_at"},
	}); err != nil {
		t.Fatalf("CreateIndexEx cov: %v", err)
	}
	oldTS := time.Now().UTC().Add(-5 * time.Second)
	okTS := time.Now().UTC().Add(1 * time.Hour)
	for i := 0; i < 6; i++ {
		ts := okTS
		if i < 2 {
			ts = oldTS
		}
		id := fmt.Sprintf("p_%d", i)
		b, _ := bson.Marshal(bson.M{
			"_id":        id,
			"visibility": "public",
			"seq":        int32(i),
			"score":      float64(i) * 1.5,
			"meta":       bson.M{"author": fmt.Sprintf("u_%d", i)},
			"expires_at": ts,
		})
		_ = col.Insert(id, b)
	}

	spy := &aggSpyDataStore{DataStore: col}
	lim := 2
	res, nextCur, err := h.processCollectionQueryWithStoreEx("cov_proj", spy, &Query{
		Filter:     map[string]any{"field": "visibility", "op": "=", "value": "public"},
		OrderBy:    []OrderByClause{{Field: "seq", Direction: "asc"}},
		Projection: []string{"_id", "seq", "score", "meta.author"},
		Limit:      &lim,
	})
	if err != nil {
		t.Fatalf("covering projection query failed: %v", err)
	}
	docs := res.([]bson.M)
	if len(docs) != 2 || nextCur == "" {
		t.Fatalf("expected 2 docs + next_cursor, got len=%d cursor=%q", len(docs), nextCur)
	}
	if docs[0]["_id"] != "p_2" || docs[0]["meta"].(bson.M)["author"] != "u_2" || docs[0]["score"] != 3.0 {
		t.Fatalf("unexpected doc[0] from zero-unmarshal projection: %v", docs[0])
	}
	if docs[1]["_id"] != "p_3" || docs[1]["meta"].(bson.M)["author"] != "u_3" {
		t.Fatalf("unexpected doc[1] from zero-unmarshal projection: %v", docs[1])
	}
	if spy.nsDataReads() != 0 {
		t.Fatalf("expected 0 NSData reads on covering projection, got %d", spy.nsDataReads())
	}
}
