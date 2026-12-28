package store

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func makeBenchUnitVec(rng *rand.Rand, dims int) []float32 {
	v := make([]float32, dims)
	var sum float64
	for i := range v {
		x := rng.NormFloat64()
		v[i] = float32(x)
		sum += x * x
	}
	inv := float32(1.0 / math.Sqrt(sum+1e-12))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func vecToF64Slice(v []float32) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = float64(x)
	}
	return out
}

func TestVecPageCache_PreFilterEquivalenceColdHotDisabled(t *testing.T) {
	for _, quant := range []string{VectorQuantInt8, VectorQuantFloat32} {
		t.Run(quant, func(t *testing.T) {
			dir := t.TempDir()
			eng, cm := openPhaseCTestEngine(t, dir, true, false)
			defer func() {
				cm.StopTTLWorker()
				_ = CloseEngine()
			}()

			col, err := cm.CreateCollection("rag_equiv")
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			ctx := context.Background()
			dims := 768
			if _, err := col.CreateIndexEx(ctx, IndexSpec{
				Name:   "idx_vec",
				Type:   IndexTypeVector,
				Fields: []IndexFieldSpec{{Field: "embedding"}},
				Vector: &VectorIndexOptions{
					Dimensions:   dims,
					Metric:       VectorMetricCosine,
					Quantization: quant,
				},
			}); err != nil {
				t.Fatalf("CreateIndexEx: %v", err)
			}

			rng := rand.New(rand.NewPCG(42, 99))
			batch := make(map[string][]byte, 400)
			tenantCands := make(map[string]struct{}, 200)
			for i := 0; i < 400; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				if i < 200 {
					tenantCands[id] = struct{}{}
				}
				vec := makeBenchUnitVec(rng, dims)
				raw, _ := bson.Marshal(bson.M{
					"_id":       id,
					"tenant_id": fmt.Sprintf("t-%d", i%2),
					"embedding": vecToF64Slice(vec),
				})
				batch[id] = raw
			}
			if _, _, err := col.SetMany(batch); err != nil {
				t.Fatalf("SetMany: %v", err)
			}
			qVec := makeBenchUnitVec(rng, dims)
			opts := VectorSearchOptions{
				Field:        "embedding",
				Vector:       qVec,
				K:            10,
				Strategy:     "pre_filter",
				CandidateIDs: tenantCands,
			}

			// 1. Cold cache
			eng.VecCache().Clear()
			coldHits, _, err := col.SearchVector(ctx, opts)
			if err != nil || len(coldHits) != 10 {
				t.Fatalf("cold pre_filter failed: hits=%d err=%v", len(coldHits), err)
			}

			// 2. Hot cache (immediately repeated)
			hotHits, _, err := col.SearchVector(ctx, opts)
			if err != nil || len(hotHits) != 10 {
				t.Fatalf("hot pre_filter failed: hits=%d err=%v", len(hotHits), err)
			}

			// 3. Disabled (BypassCache = true)
			disOpts := opts
			disOpts.BypassCache = true
			disHits, _, err := col.SearchVector(ctx, disOpts)
			if err != nil || len(disHits) != 10 {
				t.Fatalf("disabled pre_filter failed: hits=%d err=%v", len(disHits), err)
			}

			for i := range coldHits {
				if _, inTenant := tenantCands[coldHits[i].DocID]; !inTenant {
					t.Fatalf("cross-tenant leak detected: %s", coldHits[i].DocID)
				}
				if coldHits[i].DocID != hotHits[i].DocID || coldHits[i].DocID != disHits[i].DocID {
					t.Fatalf("DocID mismatch at rank %d: cold=%s hot=%s dis=%s", i, coldHits[i].DocID, hotHits[i].DocID, disHits[i].DocID)
				}
				if math.Abs(coldHits[i].Distance-hotHits[i].Distance) > 1e-6 || math.Abs(coldHits[i].Distance-disHits[i].Distance) > 1e-6 {
					t.Fatalf("distance mismatch at rank %d: cold=%v hot=%v dis=%v", i, coldHits[i].Distance, hotHits[i].Distance, disHits[i].Distance)
				}
			}
		})
	}
}

func TestVecPageCache_ConcurrentPreFilterWithMutationsTTLAndDrop(t *testing.T) {
	dir := t.TempDir()
	eng, cm := openPhaseCTestEngine(t, dir, true, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("rag_race")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	const dims = 32
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:       "idx_ttl",
		Fields:     []IndexFieldSpec{{Field: "ts", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{
			Dimensions:   dims,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantInt8,
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx vec: %v", err)
	}

	rng := rand.New(rand.NewPCG(77, 13))
	cands := make(map[string]struct{}, 80)
	now := time.Now().UTC()
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("r-%03d", i)
		cands[id] = struct{}{}
		raw, _ := bson.Marshal(bson.M{
			"_id":       id,
			"ts":        now,
			"embedding": vecToF64Slice(makeBenchUnitVec(rng, dims)),
		})
		if err := col.Set(id, raw); err != nil {
			t.Fatalf("Set %s: %v", id, err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	// Concurrent pre_filter readers
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			lr := rand.New(rand.NewPCG(uint64(100+rid), 1))
			for !stop.Load() {
				_, _, _ = col.SearchVector(ctx, VectorSearchOptions{
					Field:        "embedding",
					Vector:       makeBenchUnitVec(lr, dims),
					K:            10,
					Strategy:     "pre_filter",
					CandidateIDs: cands,
				})
			}
		}(r)
	}
	// Concurrent Mutate (updating embeddings) & Delete
	wg.Add(1)
	go func() {
		defer wg.Done()
		lr := rand.New(rand.NewPCG(200, 2))
		for i := 0; i < 60; i++ {
			id := fmt.Sprintf("r-%03d", i%40)
			if i%5 == 0 {
				_ = col.Delete(id)
				continue
			}
			plan, err := CompileUpdateSpec(mustBSON(t, bson.M{
				"$set": bson.M{
					"embedding": vecToF64Slice(makeBenchUnitVec(lr, dims)),
					"ts":        time.Now().UTC(),
				},
			}))
			if err == nil {
				_, _ = col.Mutate(id, MutateOptions{Update: plan, Upsert: true})
			}
		}
		stop.Store(true)
	}()
	wg.Wait()

	// Verify exact deterministic update reflects immediately (0 stale cached vector!)
	targetVec := make([]float32, dims)
	targetVec[0] = 1.0
	rawUpd, _ := bson.Marshal(bson.M{
		"_id":       "r-001",
		"ts":        time.Now().UTC().Add(time.Hour),
		"embedding": vecToF64Slice(targetVec),
	})
	if err := col.Set("r-001", rawUpd); err != nil {
		t.Fatalf("Set r-001: %v", err)
	}
	hits, _, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:        "embedding",
		Vector:       targetVec,
		K:            1,
		Strategy:     "pre_filter",
		CandidateIDs: map[string]struct{}{"r-001": {}},
	})
	if err != nil || len(hits) != 1 || hits[0].DocID != "r-001" || hits[0].Distance > 1e-4 {
		t.Fatalf("expected updated vector distance ~0 for r-001, got %+v err=%v", hits, err)
	}

	// TTL sweep invalidation
	oldRaw, _ := bson.Marshal(bson.M{
		"_id":       "ttl-old",
		"ts":        time.Now().UTC().Add(-10 * time.Second),
		"embedding": vecToF64Slice(targetVec),
	})
	if err := col.Set("ttl-old", oldRaw); err != nil {
		t.Fatalf("Set ttl-old: %v", err)
	}
	// Warm ttl-old into cache
	_, _, _ = col.SearchVector(ctx, VectorSearchOptions{
		Field:        "embedding",
		Vector:       targetVec,
		K:            1,
		Strategy:     "pre_filter",
		CandidateIDs: map[string]struct{}{"ttl-old": {}},
	})
	if deleted := col.(*PebbleStore).sweepExpiredTTL(ctx, time.Now().UTC()); deleted == 0 {
		t.Fatalf("expected TTL sweep to remove ttl-old")
	}
	postTTL, _, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:        "embedding",
		Vector:       targetVec,
		K:            1,
		Strategy:     "pre_filter",
		CandidateIDs: map[string]struct{}{"ttl-old": {}},
	})
	if err != nil || len(postTTL) != 0 {
		t.Fatalf("expected 0 hits for TTL-expired doc, got %+v err=%v", postTTL, err)
	}

	// DeleteIndex invalidates cache cleanly
	if err := col.DeleteIndex("idx_vec"); err != nil {
		t.Fatalf("DeleteIndex: %v", err)
	}
	// DeleteCollection invalidates cache cleanly
	col2, err := cm.CreateCollection("rag_drop")
	if err != nil {
		t.Fatalf("CreateCollection rag_drop: %v", err)
	}
	_, _ = col2.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec2",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{Dimensions: dims, Metric: VectorMetricCosine, Quantization: VectorQuantInt8},
	})
	_ = col2.Set("d1", oldRaw)
	_, _, _ = col2.SearchVector(ctx, VectorSearchOptions{
		Field: "embedding", Vector: targetVec, K: 1, Strategy: "pre_filter", CandidateIDs: map[string]struct{}{"d1": {}},
	})
	if eng.VecCache().UsedBytes() <= 0 {
		t.Fatalf("expected vecCache populated before DeleteCollection")
	}
	if err := cm.DeleteCollection("rag_drop"); err != nil {
		t.Fatalf("DeleteCollection: %v", err)
	}
	if eng.VecCache().UsedBytes() != 0 {
		t.Fatalf("expected vecCache empty after dropping only remaining vector collection, got %d bytes", eng.VecCache().UsedBytes())
	}
}

func TestVecPageCache_MVCCSnapshotIsolation(t *testing.T) {
	dir := t.TempDir()
	_, cm := openPhaseCTestEngine(t, dir, true, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()
	tm := NewTransactionManager(cm)
	col, err := cm.CreateCollection("mvcc_vec")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{Dimensions: 4, Metric: VectorMetricCosine, Quantization: VectorQuantInt8},
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}

	vOld := []float32{1, 0, 0, 0}
	vNew := []float32{0, 1, 0, 0}
	rawOld, _ := bson.Marshal(bson.M{"_id": "m1", "embedding": vecToF64Slice(vOld)})
	rawNew, _ := bson.Marshal(bson.M{"_id": "m1", "embedding": vecToF64Slice(vNew)})
	if err := col.Set("m1", rawOld); err != nil {
		t.Fatalf("Set old: %v", err)
	}

	// Start MVCC snapshot BEFORE mutating m1!
	txID, err := tm.BeginEx(TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginEx: %v", err)
	}
	defer func() { _ = tm.Rollback(txID) }()

	// Mutate m1 and warm vecPageCache with the NEW vector!
	if err := col.Set("m1", rawNew); err != nil {
		t.Fatalf("Set new: %v", err)
	}
	nonTxHits, _, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:        "embedding",
		Vector:       vNew,
		K:            1,
		Strategy:     "pre_filter",
		CandidateIDs: map[string]struct{}{"m1": {}},
	})
	if err != nil || len(nonTxHits) != 1 || nonTxHits[0].Distance > 1e-4 {
		t.Fatalf("expected non-tx reader to see vNew (dist~0), got %+v err=%v", nonTxHits, err)
	}

	// Older MVCC snapshot MUST strictly observe vOld (dist~1.0 to vNew, ~0.0 to vOld)!
	err = tm.WithTxSnapshot(txID, func(snap storage.Snapshot, startSeq uint64) error {
		txHits, _, sErr := col.SearchVector(ctx, VectorSearchOptions{
			Field:        "embedding",
			Vector:       vNew,
			K:            1,
			Strategy:     "pre_filter",
			CandidateIDs: map[string]struct{}{"m1": {}},
			Snapshot:     snap,
			ReadSeq:      startSeq,
		})
		if sErr != nil {
			return sErr
		}
		if len(txHits) != 1 || txHits[0].Distance < 0.9 {
			t.Fatalf("MVCC isolation violated: tx saw newer cached vector! got %+v", txHits)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithTxSnapshot: %v", err)
	}
}

func TestVecPageCache_ReplPITRResetAndBudgetLazyIdle(t *testing.T) {
	// 1. Lazy 0 B idle + strict sub-budget protection
	vc := newVecPageCache(16 << 20) // 20 MiB total -> 640 KiB/shard, auxD=160 KiB, auxR=160 KiB
	if vc.AllocatedShards() != 0 || vc.UsedBytes() != 0 {
		t.Fatalf("expected 0 shards / 0 bytes idle, got shards=%d bytes=%d", vc.AllocatedShards(), vc.UsedBytes())
	}
	// Pin all keys to shard 0 and verify core 'g' entries survive flooding with 'd' and 'r'!
	var coreKey string
	var dKeys, rKeys []string
	for i := 0; i < 20000 && (coreKey == "" || len(dKeys) < 2500 || len(rKeys) < 80); i++ {
		var kb [19]byte
		if coreKey == "" {
			encodeVecGraphKeyInto(&kb, 1, 1, 0, uint64(i))
			if vecCacheShardIndex(kb[:]) == 0 {
				coreKey = string(kb[:])
			}
		}
		dk := string(encodeVecDocMapKey(1, 1, fmt.Sprintf("doc-%d", i)))
		if len(dKeys) < 2500 && vecCacheShardIndexStr(dk) == 0 {
			dKeys = append(dKeys, dk)
		}
		var rk [18]byte
		encodeVecNodeKeyInto(&rk, 1, 1, 'r', uint64(i))
		if len(rKeys) < 80 && vecCacheShardIndex(rk[:]) == 0 {
			rKeys = append(rKeys, string(rk[:]))
		}
	}
	coreVal := make([]byte, 200)
	vc.PutOwnedString(coreKey, coreVal, 1)
	dVal := make([]byte, 9)
	for _, dk := range dKeys {
		cp := append([]byte(nil), dVal...)
		vc.PutOwnedString(dk, cp, 1)
	}
	rVal := make([]byte, 6144)
	for _, rk := range rKeys {
		cp := append([]byte(nil), rVal...)
		vc.PutOwnedString(rk, cp, 1)
	}
	if vc.UsedBytes() > vc.MaxBytes() {
		t.Fatalf("vecPageCache exceeded max bytes: used=%d max=%d", vc.UsedBytes(), vc.MaxBytes())
	}
	sh0 := &vc.shards[0]
	if sh0.auxDBytes > sh0.maxAuxDBytes || sh0.auxRBytes > sh0.maxAuxRBytes || sh0.usedBytes > sh0.maxBytes {
		t.Fatalf("shard sub-budget violated: used=%d/%d auxD=%d/%d auxR=%d/%d",
			sh0.usedBytes, sh0.maxBytes, sh0.auxDBytes, sh0.maxAuxDBytes, sh0.auxRBytes, sh0.maxAuxRBytes)
	}
	if hit, _ := vc.View([]byte(coreKey), 1, func([]byte) error { return nil }); !hit {
		t.Fatalf("expected core HNSW entry to survive 'd' and 'r' flood")
	}

	// 2. Replication / PITR / ResetLSNToBase invalidation
	dir := t.TempDir()
	eng, cm := openPhaseCTestEngine(t, dir, true, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()
	if eng.VecCache().AllocatedShards() != 0 || eng.VecCache().UsedBytes() != 0 {
		t.Fatalf("expected fresh engine vecCache at 0 B / 0 shards")
	}
	vecKey := encodeVecDocMapKey(99, 7, "repl-doc")
	eng.VecCache().Put(vecKey, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}, eng.nextSeq.Load())
	if hit, _ := eng.VecCache().View(vecKey, ^uint64(0), func([]byte) error { return nil }); !hit {
		t.Fatalf("expected cached vecKey before ApplyReplRecord")
	}
	baseLSN := eng.LastLSN()
	eng.replMu.Lock()
	baseCRC := eng.lastAppliedReplCRC
	eng.replMu.Unlock()
	rec1 := EncodeReplRecord(ReplRecord{
		Term:       1,
		LSN:        baseLSN + 1,
		PrevCRC32C: baseCRC,
		Ops:        []ReplOp{{Kind: ReplOpSet, Key: vecKey, Value: []byte{9, 8, 7, 6, 5, 4, 3, 2, 1}}},
	})
	applied1, err := eng.ApplyReplRecord(context.Background(), rec1)
	if err != nil {
		t.Fatalf("ApplyReplRecord: %v", err)
	}
	if hit, _ := eng.VecCache().View(vecKey, ^uint64(0), func([]byte) error { return nil }); hit {
		t.Fatalf("expected ApplyReplRecord to invalidate cached tag 'd' key")
	}

	// PITR record invalidation
	eng.VecCache().Put(vecKey, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}, eng.nextSeq.Load())
	rec2 := EncodeReplRecord(ReplRecord{
		Term:       2,
		LSN:        applied1.LSN + 1,
		PrevCRC32C: applied1.CRC32C,
		Ops:        []ReplOp{{Kind: ReplOpDelete, Key: vecKey}},
	})
	if _, err := eng.ApplyReplRecordPITR(context.Background(), rec2); err != nil {
		t.Fatalf("ApplyReplRecordPITR: %v", err)
	}
	if hit, _ := eng.VecCache().View(vecKey, ^uint64(0), func([]byte) error { return nil }); hit {
		t.Fatalf("expected ApplyReplRecordPITR to invalidate cached tag 'd' key")
	}

	// ResetLSNToBase clears entire cache
	eng.VecCache().Put(vecKey, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}, eng.nextSeq.Load())
	if err := eng.ResetLSNToBase(0); err != nil {
		t.Fatalf("ResetLSNToBase: %v", err)
	}
	if eng.VecCache().UsedBytes() != 0 || eng.VecCache().AllocatedShards() != 0 {
		t.Fatalf("expected vecCache empty after ResetLSNToBase, got bytes=%d shards=%d", eng.VecCache().UsedBytes(), eng.VecCache().AllocatedShards())
	}

	_ = CloseEngine()
	if eng.VecCache().UsedBytes() != 0 {
		t.Fatalf("expected vecCache 0 B after CloseEngine")
	}
}

func BenchmarkVectorPreFilter_ColdVsHot(b *testing.B) {
	dir := b.TempDir()
	opts := testEngineOptions(dir)
	opts.MinFreeDiskBytes = 0
	opts.CacheSizeBytes = 128 << 20
	opts.MemTableSizeBytes = 32 << 20
	opts.MaxOpenFiles = 512
	opts.MemoryProfile = "high"
	if err := InitEngine(opts); err != nil {
		b.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	eng := GetEngine()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		b.Fatalf("InitializeFromDisk: %v", err)
	}
	defer cm.StopTTLWorker()

	col, err := cm.CreateCollection("bench_vec")
	if err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	const dims = 768
	const nDocs = 4000 // 20 tenants -> 200 docs per tenant (5% selectivity)
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{Dimensions: dims, Metric: VectorMetricCosine, Quantization: VectorQuantInt8},
	}); err != nil {
		b.Fatalf("CreateIndexEx: %v", err)
	}

	rng := rand.New(rand.NewPCG(2026, 768))
	cands := make(map[string]struct{}, nDocs/20)
	for start := 0; start < nDocs; start += 200 {
		batch := make(map[string][]byte, 200)
		for i := start; i < start+200; i++ {
			id := fmt.Sprintf("b-%05d", i)
			if i%20 == 0 {
				cands[id] = struct{}{}
			}
			raw, _ := bson.Marshal(bson.M{
				"_id":       id,
				"embedding": vecToF64Slice(makeBenchUnitVec(rng, dims)),
			})
			batch[id] = raw
		}
		if _, _, err := col.SetMany(batch); err != nil {
			b.Fatalf("SetMany: %v", err)
		}
	}
	qVec := makeBenchUnitVec(rng, dims)
	searchOpts := VectorSearchOptions{
		Field:        "embedding",
		Vector:       qVec,
		K:            10,
		Strategy:     "pre_filter",
		CandidateIDs: cands,
	}

	b.Run("Cold_BypassCache", func(b *testing.B) {
		co := searchOpts
		co.BypassCache = true
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hits, _, err := col.SearchVector(ctx, co)
			if err != nil || len(hits) != 10 {
				b.Fatalf("SearchVector cold: hits=%d err=%v", len(hits), err)
			}
		}
	})

	b.Run("Hot_VecPageCache", func(b *testing.B) {
		eng.VecCache().Clear()
		if _, _, err := col.SearchVector(ctx, searchOpts); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hits, _, err := col.SearchVector(ctx, searchOpts)
			if err != nil || len(hits) != 10 {
				b.Fatalf("SearchVector hot: hits=%d err=%v", len(hits), err)
			}
		}
	})
}
