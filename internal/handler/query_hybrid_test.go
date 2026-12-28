package handler

import (
	"context"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestPhaseC_HybridQueryPlannerAndExplainModes(t *testing.T) {
	dir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(dir)
	opts.MinFreeDiskBytes = 0
	opts.CacheSizeBytes = 16 << 20
	opts.MemTableSizeBytes = 8 << 20
	opts.MaxOpenFiles = 128
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	h := &ConnectionHandler{
		CollectionManager:  cm,
		TransactionManager: tm,
		IsAuthenticated:    true,
		AuthenticatedUser:  "root",
		IsRoot:             true,
	}

	col, err := cm.CreateCollection("catalog")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()

	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_tenant",
		Fields: []store.IndexFieldSpec{{Field: "tenant", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_tenant: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:     "idx_ft",
		Type:     store.IndexTypeFullText,
		Fields:   []store.IndexFieldSpec{{Field: "title"}, {Field: "summary"}},
		FullText: &store.FullTextIndexOptions{Language: "es", Weights: map[string]float64{"title": 3.0, "summary": 1.0}},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_ft: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_vec",
		Type:   store.IndexTypeVector,
		Fields: []store.IndexFieldSpec{{Field: "vec"}},
		Vector: &store.VectorIndexOptions{Dimensions: 4, Metric: "cosine", Quantization: "int8"},
	}); err != nil {
		t.Fatalf("CreateIndexEx idx_vec: %v", err)
	}

	batch := make(map[string][]byte, 1200)
	for i := 0; i < 1200; i++ {
		tenant := "common"
		if i < 5 {
			tenant = "rare_vip"
		} else if i < 300 {
			tenant = "mid_segment"
		}
		id := fmt.Sprintf("item_%04d", i)
		raw, _ := bson.Marshal(bson.M{
			"_id":     id,
			"tenant":  tenant,
			"title":   fmt.Sprintf("Motor distribuido %d en español", i),
			"summary": "Búsqueda híbrida vectorial y texto completo",
			"vec":     []float64{1.0, float64(i%20) * 0.05, 0.1, 0.01},
		})
		batch[id] = raw
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}
	if _, err := col.Analyze(ctx); err != nil {
		t.Fatalf("Analyze: %v", err)
	}

	// 1. EXPLAIN Full-Text BM25 WAND Scan
	lim := 5
	expFT, _, err := h.processCollectionQueryEx("catalog", &Query{
		Search:  &TextSearchClause{Query: "español distribuido"},
		Limit:   &lim,
		Explain: true,
	})
	if err != nil {
		t.Fatalf("EXPLAIN BM25: %v", err)
	}
	ftPlan := expFT.([]bson.M)[0]
	if ftPlan["scan_type"] != "Full-Text BM25 WAND Scan" {
		t.Fatalf("expected Full-Text BM25 WAND Scan, got %+v", ftPlan)
	}

	// 2. EXPLAIN Unfiltered Vector HNSW KNN Scan
	expVecNone, _, err := h.processCollectionQueryEx("catalog", &Query{
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{1, 0, 0.1, 0.01}, K: 5},
		Explain:      true,
	})
	if err != nil {
		t.Fatalf("EXPLAIN Vector none: %v", err)
	}
	vPlanNone := expVecNone.([]bson.M)[0]
	if vPlanNone["scan_type"] != "Vector HNSW KNN Scan" || vPlanNone["hybrid_strategy"] != "none" {
		t.Fatalf("expected Vector HNSW KNN Scan (none), got %+v", vPlanNone)
	}

	// 3. EXPLAIN + Execute Highly Selective Filter -> Vector Exact Pre-Filtered Scan (S=5 <= 512)
	expVecPre, _, err := h.processCollectionQueryEx("catalog", &Query{
		Filter:       map[string]any{"field": "tenant", "op": "=", "value": "rare_vip"},
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{1, 0, 0.1, 0.01}, K: 5},
		Explain:      true,
	})
	if err != nil {
		t.Fatalf("EXPLAIN Vector pre_filter: %v", err)
	}
	vPlanPre := expVecPre.([]bson.M)[0]
	if vPlanPre["scan_type"] != "Vector Exact Pre-Filtered Scan" || vPlanPre["hybrid_strategy"] != "pre_filter" {
		t.Fatalf("expected Vector Exact Pre-Filtered Scan (pre_filter), got %+v", vPlanPre)
	}

	resPre, _, err := h.processCollectionQueryEx("catalog", &Query{
		Filter:       map[string]any{"field": "tenant", "op": "=", "value": "rare_vip"},
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{1, 0, 0.1, 0.01}, K: 5},
		Projection:   []string{"_id", "tenant", "_distance", "_score"},
	})
	if err != nil {
		t.Fatalf("Exec Vector pre_filter: %v", err)
	}
	docsPre := resPre.([]bson.M)
	if len(docsPre) != 5 {
		t.Fatalf("expected 5 rare_vip results, got %d", len(docsPre))
	}
	for _, d := range docsPre {
		if d["tenant"] != "rare_vip" || d["_distance"] == nil || d["_score"] == nil {
			t.Fatalf("unexpected pre_filter row: %+v", d)
		}
	}

	// 4. EXPLAIN + Execute Combined BM25 + Vector Reciprocal Rank Fusion (RRF)
	resRRF, _, err := h.processCollectionQueryEx("catalog", &Query{
		Search:       &TextSearchClause{Query: "español 1"},
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{1, 0.05, 0.1, 0.01}, K: 5},
		Limit:        &lim,
		Projection:   []string{"_id", "_score", "_bm25_score", "_distance"},
	})
	if err != nil {
		t.Fatalf("Exec RRF hybrid: %v", err)
	}
	docsRRF := resRRF.([]bson.M)
	if len(docsRRF) != 5 || docsRRF[0]["_score"] == nil {
		t.Fatalf("unexpected RRF results: %+v", docsRRF)
	}
}

func TestVectorPreFilter_HandlerMVCCIsolation(t *testing.T) {
	dir := t.TempDir()
	opts := store.EngineOptions{
		DataDir:           dir,
		CacheSizeBytes:    16 << 20,
		MemTableSizeBytes: 8 << 20,
		MaxOpenFiles:      128,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "low",
		Role:              store.RolePrimary,
	}
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	col, err := cm.CreateCollection("mvcc_h")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	_, _ = col.CreateIndexEx(ctx, store.IndexSpec{Name: "idx_t", Fields: []store.IndexFieldSpec{{Field: "tenant", Direction: "asc"}}})
	_, _ = col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_v",
		Type:   store.IndexTypeVector,
		Fields: []store.IndexFieldSpec{{Field: "vec"}},
		Vector: &store.VectorIndexOptions{Dimensions: 4, Metric: "cosine", Quantization: "int8"},
	})
	rawOld, _ := bson.Marshal(bson.M{"_id": "d1", "tenant": "t1", "vec": []float64{1, 0, 0, 0}})
	rawNew, _ := bson.Marshal(bson.M{"_id": "d1", "tenant": "t1", "vec": []float64{0, 1, 0, 0}})
	if err := col.Set("d1", rawOld); err != nil {
		t.Fatalf("Set old: %v", err)
	}

	txID, err := tm.BeginEx(store.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginEx: %v", err)
	}
	defer func() { _ = tm.Rollback(txID) }()

	// Update after tx start and warm vecPageCache via non-tx handler query
	if err := col.Set("d1", rawNew); err != nil {
		t.Fatalf("Set new: %v", err)
	}
	nonTxH := &ConnectionHandler{CollectionManager: cm, TransactionManager: tm, IsAuthenticated: true, IsRoot: true}
	txH := &ConnectionHandler{CollectionManager: cm, TransactionManager: tm, CurrentTransactionID: txID, IsAuthenticated: true, IsRoot: true}
	q := &Query{
		Filter:       map[string]any{"field": "tenant", "op": "=", "value": "t1"},
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{0, 1, 0, 0}, K: 1},
		Projection:   []string{"_id", "_distance"},
	}
	resNonTx, _, err := nonTxH.processCollectionQueryEx("mvcc_h", q)
	if err != nil {
		t.Fatalf("non-tx query: %v", err)
	}
	nonTxDist := resNonTx.([]bson.M)[0]["_distance"].(float64)
	if nonTxDist > 0.01 {
		t.Fatalf("expected non-tx query to match new vector (dist~0), got %v", nonTxDist)
	}
	resTx, _, err := txH.processCollectionQueryEx("mvcc_h", q)
	if err != nil {
		t.Fatalf("tx query: %v", err)
	}
	txDist := resTx.([]bson.M)[0]["_distance"].(float64)
	if txDist < 0.9 {
		t.Fatalf("expected MVCC tx query to see old vector (dist~1.0), got %v", txDist)
	}
}
