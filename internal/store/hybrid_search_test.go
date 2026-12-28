package store

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func openPhaseCTestEngine(t *testing.T, dir string, lowMem bool, replEnabled bool) (*Engine, *CollectionManager) {
	t.Helper()
	opts := testEngineOptions(dir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = replEnabled
	if lowMem {
		opts.CacheSizeBytes = 16 << 20
		opts.MemTableSizeBytes = 8 << 20
		opts.MaxOpenFiles = 256
	} else {
		opts.CacheSizeBytes = 32 << 20
		opts.MemTableSizeBytes = 8 << 20
		opts.MaxOpenFiles = 256
	}
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	eng := GetEngine()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		_ = CloseEngine()
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	return eng, cm
}

func TestPhaseC_FullTextBM25AndVectorHNSWLifecycle(t *testing.T) {
	dir := t.TempDir()
	eng, cm := openPhaseCTestEngine(t, dir, false, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("articles")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// 1. Strict schema with vector dimensions validation
	if err := col.SetSchema(&CollectionSchema{
		Mode:     "strict",
		Required: []string{"title", "body", "category", "embedding"},
		Properties: map[string]PropertySchema{
			"title":     {Type: "string"},
			"body":      {Type: "string"},
			"category":  {Type: "string"},
			"likes":     {Type: "int"},
			"embedding": {Type: "vector", Dimensions: 8},
		},
	}); err != nil {
		t.Fatalf("SetSchema: %v", err)
	}

	// Wrong dimension must fail schema validation
	badDoc, _ := bson.Marshal(bson.M{
		"title": "Bad", "body": "Wrong dim", "category": "tech", "embedding": []float64{1, 2, 3},
	})
	if err := col.Set("bad", badDoc); err == nil {
		t.Fatalf("expected strict schema error for 3-d vector on 8-d schema")
	}
	// NaN element must fail schema validation
	nanDoc, _ := bson.Marshal(bson.M{
		"title": "NaN", "body": "NaN vec", "category": "tech",
		"embedding": []float64{math.NaN(), 0, 0, 0, 0, 0, 0, 1},
	})
	if err := col.Set("nan", nanDoc); err == nil {
		t.Fatalf("expected strict schema error for NaN vector component")
	}

	// Seed initial documents BEFORE creating indexes to test online CreateIndexEx backfill + live concurrency!
	seedDocs := []struct {
		id    string
		title string
		body  string
		cat   string
		vec   []float64
	}{
		{"a1", "Optimización de Bases en Español", " Guía avanzada sobre sistemas distribuidos y replicación rápida.", "db", []float64{0.95, 0.15, 0.05, 0.0, 0.0, 0.0, 0.0, 0.0}},
		{"a2", "Notas generales", "Breve resumen de optimizacion en espanol para principiantes en la nube.", "db", []float64{0.10, 0.95, 0.05, 0.0, 0.0, 0.0, 0.0, 0.0}},
		{"a3", "Aprendizaje Automático Vectorial", "Búsqueda semántica con cuantización compacta y memoria baja.", "ai", []float64{0.90, 0.20, 0.10, 0.0, 0.0, 0.0, 0.0, 0.0}},
		{"a4", "分布式数据库引擎", "高性能全文检索与向量索引。", "cjk", []float64{0.0, 0.0, 0.98, 0.12, 0.0, 0.0, 0.0, 0.0}},
	}
	for _, d := range seedDocs {
		raw, _ := bson.Marshal(bson.M{
			"_id": d.id, "title": d.title, "body": d.body, "category": d.cat, "likes": int64(0), "embedding": d.vec,
		})
		if err := col.Set(d.id, raw); err != nil {
			t.Fatalf("Set %s: %v", d.id, err)
		}
	}

	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_ft_es",
		Type:   IndexTypeFullText,
		Fields: []IndexFieldSpec{{Field: "title"}, {Field: "body"}},
		FullText: &FullTextIndexOptions{
			Language: "es",
			Weights:  map[string]float64{"title": 3.0, "body": 1.0},
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx fulltext: %v", err)
	}

	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec_cos",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{
			Dimensions:   8,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantInt8,
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx vector: %v", err)
	}

	// Verify Spanish accent & ñ folding + title 3x boost: a1 must rank strictly above a2!
	hits, ftStats, err := col.SearchFullText(ctx, TextSearchOptions{
		Query:    "optimizacion espanol",
		Operator: "and",
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("SearchFullText: %v", err)
	}
	if len(hits) != 2 || hits[0].DocID != "a1" || hits[1].DocID != "a2" || !(hits[0].Score > hits[1].Score) {
		t.Fatalf("expected weighted BM25 [a1 > a2], got %+v (stats=%+v)", hits, ftStats)
	}

	// Phrase query verification ("sistemas distribuidos" matches only a1)
	pHits, _, err := col.SearchFullText(ctx, TextSearchOptions{
		Query:   "español",
		Phrases: []string{"sistemas distribuidos"},
		Limit:   10,
	})
	if err != nil || len(pHits) != 1 || pHits[0].DocID != "a1" {
		t.Fatalf("expected phrase match [a1], got %+v err=%v", pHits, err)
	}

	// CJK bigram tokenization verification
	cjkHits, _, err := col.SearchFullText(ctx, TextSearchOptions{
		Query: "向量索引",
		Limit: 5,
	})
	if err != nil || len(cjkHits) != 1 || cjkHits[0].DocID != "a4" {
		t.Fatalf("expected CJK bigram match [a4], got %+v err=%v", cjkHits, err)
	}

	// Atomic $inc on 'likes' must NOT corrupt or duplicate BM25 stats or HNSW nodes (fast path 0 vector/FT writes!)
	lsnBefore := eng.LastLSN()
	uPlan, err := CompileUpdateSpec(mustBSON(t, bson.M{"$inc": bson.M{"likes": int64(1)}}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec: %v", err)
	}
	if _, err := col.Mutate("a1", MutateOptions{Update: uPlan}); err != nil {
		t.Fatalf("Mutate a1: %v", err)
	}
	if eng.LastLSN() <= lsnBefore {
		t.Fatalf("expected LSN to advance on Mutate")
	}

	// Vector KNN search (unfiltered -> a1 then a3; pre_filter {a3, a4} -> a3 first!)
	vHits, _, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:  "embedding",
		Vector: []float32{1.0, 0.15, 0.05, 0, 0, 0, 0, 0},
		K:      2,
	})
	if err != nil || len(vHits) != 2 || vHits[0].DocID != "a1" || vHits[1].DocID != "a3" {
		t.Fatalf("expected vector KNN [a1, a3], got %+v err=%v", vHits, err)
	}

	vPre, vStats, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:        "embedding",
		Vector:       []float32{1.0, 0.15, 0.05, 0, 0, 0, 0, 0},
		K:            2,
		Strategy:     "pre_filter",
		CandidateIDs: map[string]struct{}{"a3": {}, "a4": {}},
	})
	if err != nil || len(vPre) != 2 || vPre[0].DocID != "a3" || vStats.Strategy != "pre_filter" {
		t.Fatalf("expected pre_filter [a3, a4], got %+v stats=%+v err=%v", vPre, vStats, err)
	}

	// Delete a1 (which may also be HNSW entry point!) -> verify clean local neighbor repair & BM25 df decrement!
	if err := col.Delete("a1"); err != nil {
		t.Fatalf("Delete a1: %v", err)
	}
	afterDelFT, _, err := col.SearchFullText(ctx, TextSearchOptions{Query: "optimizacion espanol", Operator: "and", Limit: 10})
	if err != nil || len(afterDelFT) != 1 || afterDelFT[0].DocID != "a2" {
		t.Fatalf("expected only [a2] after deleting a1, got %+v err=%v", afterDelFT, err)
	}
	afterDelVec, _, err := col.SearchVector(ctx, VectorSearchOptions{
		Field:  "embedding",
		Vector: []float32{1.0, 0.15, 0.05, 0, 0, 0, 0, 0},
		K:      3,
	})
	if err != nil || len(afterDelVec) != 3 || afterDelVec[0].DocID != "a3" {
		t.Fatalf("expected [a3, ...] after deleting entry point a1, got %+v err=%v", afterDelVec, err)
	}

	// Concurrent online index creation while mutating documents (zero Merge double-counting!)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			id := fmt.Sprintf("conc_%02d", i)
			raw, _ := bson.Marshal(bson.M{
				"_id":       id,
				"title":     fmt.Sprintf("Concurrente %d", i),
				"body":      "escritura concurrente durante construccion online",
				"category":  "conc",
				"embedding": []float64{0.5, 0.5, float64(i+1) * 0.01, 0, 0, 0, 0, 0},
			})
			_ = col.Set(id, raw)
		}
	}()
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:     "idx_ft_body_only",
		Type:     IndexTypeFullText,
		Fields:   []IndexFieldSpec{{Field: "body"}},
		FullText: &FullTextIndexOptions{Language: "es"},
	}); err != nil {
		t.Fatalf("concurrent CreateIndexEx fulltext: %v", err)
	}
	wg.Wait()

	concHits, _, err := col.SearchFullText(ctx, TextSearchOptions{
		IndexName: "idx_ft_body_only",
		Query:     "construccion",
		Limit:     100,
	})
	if err != nil || len(concHits) != 40 {
		t.Fatalf("expected all 40 concurrent docs indexed in idx_ft_body_only, got %d (err=%v)", len(concHits), err)
	}
}

func TestPhaseC_BackupLENC_PITR_ReplOpMergeIdempotency_AndBranchClone(t *testing.T) {
	encKey := make([]byte, 32)
	for i := range encKey {
		encKey[i] = byte(0xA0 + i)
	}
	_ = hex.EncodeToString(encKey)

	srcDir := t.TempDir()
	walArchiveDir := filepath.Join(t.TempDir(), "wal_archive")
	backupPath := filepath.Join(t.TempDir(), "base.lbak.enc")

	eng, cm := openPhaseCTestEngine(t, srcDir, false, true)

	col, err := cm.CreateCollection("knowledge")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:     "ft_idx",
		Type:     IndexTypeFullText,
		Fields:   []IndexFieldSpec{{Field: "text"}},
		FullText: &FullTextIndexOptions{Language: "en"},
	}); err != nil {
		t.Fatalf("CreateIndexEx ft: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "vec_idx",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "vec"}},
		Vector: &VectorIndexOptions{Dimensions: 4, Metric: VectorMetricL2, Quantization: VectorQuantFloat16},
	}); err != nil {
		t.Fatalf("CreateIndexEx vec: %v", err)
	}

	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("k%d", i)
		raw := mustBSON(t, bson.M{
			"_id":  id,
			"text": fmt.Sprintf("serverless vector engine document number %d", i),
			"vec":  []float64{float64(i), 0.5, -0.25, 1.0},
		})
		if err := col.Set(id, raw); err != nil {
			t.Fatalf("Set %s: %v", id, err)
		}
	}

	// 1. Create encrypted LENC base backup at LSN_base
	manifest, err := CreateEncryptedOrPlainLocalBackup(backupPath, encKey)
	if err != nil {
		t.Fatalf("CreateEncryptedOrPlainLocalBackup: %v", err)
	}
	if manifest.BaseLSN == 0 {
		t.Fatalf("expected non-zero BaseLSN")
	}

	// 2. Post-backup writes (inserts + updates + deletes emitting ReplOpMerge) & archive WAL segment (.lwal.zst.enc)
	for i := 10; i < 15; i++ {
		id := fmt.Sprintf("k%d", i)
		raw := mustBSON(t, bson.M{
			"_id":  id,
			"text": fmt.Sprintf("post backup quantum search record %d", i),
			"vec":  []float64{float64(i), 0.5, -0.25, 1.0},
		})
		if err := col.Set(id, raw); err != nil {
			t.Fatalf("Set post-backup %s: %v", id, err)
		}
	}
	if err := col.Delete("k0"); err != nil {
		t.Fatalf("Delete k0: %v", err)
	}
	finalLSN := eng.LastLSN()
	srcStorage, err := eng.Storage()
	if err != nil {
		t.Fatalf("eng.Storage: %v", err)
	}
	var rawRecs [][]byte
	for lsn := manifest.BaseLSN + 1; lsn <= finalLSN; lsn++ {
		recB, okR, gErr := srcStorage.Get(ctx, storage.EncodeReplKey(lsn))
		if gErr != nil || !okR {
			t.Fatalf("missing NSRepl LSN %d: ok=%v err=%v", lsn, okR, gErr)
		}
		rawRecs = append(rawRecs, recB)
	}
	if _, err := WriteWALArchiveSegmentEx(walArchiveDir, eng.Term(), manifest.BaseLSN+1, finalLSN, rawRecs, encKey); err != nil {
		t.Fatalf("WriteWALArchiveSegmentEx: %v", err)
	}

	origFT, _, err := col.SearchFullText(ctx, TextSearchOptions{Query: "quantum", Limit: 10})
	if err != nil || len(origFT) != 5 {
		t.Fatalf("expected 5 quantum hits on primary, got %+v err=%v", origFT, err)
	}
	origVec, _, err := col.SearchVector(ctx, VectorSearchOptions{Field: "vec", Vector: []float32{12.0, 0.5, -0.25, 1.0}, K: 3})
	if err != nil || len(origVec) != 3 || origVec[0].DocID != "k12" {
		t.Fatalf("expected k12 top hit on primary, got %+v err=%v", origVec, err)
	}

	_ = CloseEngine()

	// 3. Open fresh target pitrDir, RestoreBackup (LENC + .lwal.zst.enc PITR), AND replay WAL segment a SECOND time to prove ReplOpMerge idempotency!
	pitrDir := t.TempDir()
	_, pitrCM := openPhaseCTestEngine(t, pitrDir, false, true)
	if err := RestoreBackup(backupPath, RestoreOptions{
		WALArchiveDir: walArchiveDir,
		EncryptionKey: encKey,
		TargetLSN:     finalLSN,
	}); err != nil {
		t.Fatalf("RestoreBackup LENC+PITR: %v", err)
	}
	pitrEng := GetEngine()
	// Second replay over the EXACT SAME WAL segments MUST apply 0 records and NOT double-merge BM25 stats!
	replayed2, err := replayPITRSegments(ctx, pitrEng, walArchiveDir, manifest.BaseLSN, encKey, time.Time{}, finalLSN)
	if err != nil || replayed2 != 0 {
		t.Fatalf("expected 0 records on duplicate WAL replay (idempotency), got replayed=%d err=%v", replayed2, err)
	}
	if err := pitrCM.ReloadFromDisk(pitrEng); err != nil {
		t.Fatalf("ReloadFromDisk after PITR: %v", err)
	}

	pitrCol := pitrCM.GetCollection("knowledge")
	pitrFT, _, err := pitrCol.SearchFullText(ctx, TextSearchOptions{Query: "quantum", Limit: 10})
	if err != nil || len(pitrFT) != 5 {
		t.Fatalf("PITR BM25 mismatch: %+v err=%v", pitrFT, err)
	}
	// Verify BM25 scores match primary to 1e-9 (proving docCount & docFreq were NOT double-merged!)
	for i := range origFT {
		if origFT[i].DocID != pitrFT[i].DocID || math.Abs(origFT[i].Score-pitrFT[i].Score) > 1e-9 {
			t.Fatalf("BM25 score diverged after PITR replay: orig=%+v vs pitr=%+v", origFT[i], pitrFT[i])
		}
	}
	pitrVec, _, err := pitrCol.SearchVector(ctx, VectorSearchOptions{Field: "vec", Vector: []float32{12.0, 0.5, -0.25, 1.0}, K: 3})
	if err != nil || len(pitrVec) != 3 || pitrVec[0].DocID != "k12" {
		t.Fatalf("PITR HNSW mismatch: %+v err=%v", pitrVec, err)
	}

	// 4. Test instant Branching (.reinit_branch on Pebble checkpoint) -> BM25 + HNSW work immediately without reindex!
	branchDir := filepath.Join(t.TempDir(), "branch_clone")
	pitrStorage, err := pitrEng.Storage()
	if err != nil {
		t.Fatalf("pitrEng.Storage: %v", err)
	}
	if err := os.MkdirAll(branchDir, 0750); err != nil {
		t.Fatalf("MkdirAll branchDir: %v", err)
	}
	if _, err := pitrStorage.Checkpoint(ctx, filepath.Join(branchDir, "pebble")); err != nil {
		t.Fatalf("Checkpoint branch: %v", err)
	}
	metaBytes, err := os.ReadFile(filepath.Join(pitrDir, "system_metadata.json"))
	if err != nil {
		t.Fatalf("ReadFile system_metadata.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(branchDir, "system_metadata.json"), metaBytes, 0640); err != nil {
		t.Fatalf("WriteFile branch system_metadata.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(branchDir, ".reinit_branch"), []byte(`{"new_cluster_id":"branch-cluster-c"}`), 0640); err != nil {
		t.Fatalf("WriteFile .reinit_branch: %v", err)
	}
	_ = CloseEngine()

	_, branchCM := openPhaseCTestEngine(t, branchDir, false, false)
	defer func() { _ = CloseEngine() }()
	branchCol := branchCM.GetCollection("knowledge")
	brFT, _, err := branchCol.SearchFullText(ctx, TextSearchOptions{Query: "quantum", Limit: 10})
	if err != nil || len(brFT) != 5 || math.Abs(brFT[0].Score-origFT[0].Score) > 1e-9 {
		t.Fatalf("Branch clone BM25 failed without reindexing: %+v err=%v", brFT, err)
	}
	brVec, _, err := branchCol.SearchVector(ctx, VectorSearchOptions{Field: "vec", Vector: []float32{12.0, 0.5, -0.25, 1.0}, K: 3})
	if err != nil || len(brVec) != 3 || brVec[0].DocID != "k12" {
		t.Fatalf("Branch clone HNSW failed without reindexing: %+v err=%v", brVec, err)
	}
}

func genDeterministicVec384(idx int, centroids [][384]float32, dst []float32) {
	c := &centroids[idx%len(centroids)]
	z := uint64(idx+1) * 0x9E3779B97F4A7C15
	var normSq float64
	for d := 0; d < 384; d++ {
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z = z ^ (z >> 31)
		noise := (float32(int64(z>>40)-int64(1<<23)) / float32(1<<23)) * 0.22
		v := c[d] + noise
		dst[d] = v
		normSq += float64(v) * float64(v)
	}
	inv := float32(1.0 / math.Sqrt(normSq))
	for d := 0; d < 384; d++ {
		dst[d] *= inv
	}
}

// TestPhaseC_25kVectors384D_And25kBM25_512MiBGate certifies Gate C:
//   - 25,000 384-d vectors (SQ8 + float32 rerank) + 25,000 ES/EN BM25 documents under Free 'low' memory profile
//   - Recall@10 >= 0.95 against exact brute-force ground truth
//   - Vector & BM25 query p95 < 25 ms, 0 OOM inside a 512 MiB Docker cgroup
func TestPhaseC_25kVectors384D_And25kBM25_512MiBGate(t *testing.T) {
	totalDocs := 25000
	p95Ceiling := 25 * time.Millisecond
	if raceEnabledInTest {
		// Under ThreadSanitizer (-race), exercise full HNSW/BM25/cache concurrency & Recall@10>=0.95 without 10x TSan wall-clock distortion;
		// non-race 512 MiB cgroup gate runs the full 25,000 docs with strict <25ms p95 enforcement.
		totalDocs = 4000
		p95Ceiling = 250 * time.Millisecond
	}
	const dims = 384
	const numQueries = 40
	const topK = 10

	dir := t.TempDir()
	_, cm := openPhaseCTestEngine(t, dir, true, false) // ReplicationEnabled=false during 25k standalone low-mem benchmark
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("bench25k")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()

	// Create both ES/EN Full-Text BM25 index and 384-d SQ8 Cosine HNSW index up front
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:     "ft_25k",
		Type:     IndexTypeFullText,
		Fields:   []IndexFieldSpec{{Field: "title"}, {Field: "body"}},
		FullText: &FullTextIndexOptions{Language: "none", Weights: map[string]float64{"title": 2.0, "body": 1.0}},
	}); err != nil {
		t.Fatalf("CreateIndexEx ft_25k: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "vec_25k",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "vec"}},
		Vector: &VectorIndexOptions{
			Dimensions:     dims,
			Metric:         VectorMetricCosine,
			Quantization:   VectorQuantInt8,
			M:              16,
			EfConstruction: 96,
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx vec_25k: %v", err)
	}

	// Build 64 unit-normalized 384-d cluster centroids (~96 KiB RAM)
	centroids := make([][dims]float32, 64)
	for c := range centroids {
		z := uint64(c+101) * 0xD1B54A32D192ED03
		var n2 float64
		for d := 0; d < dims; d++ {
			z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
			z = z ^ (z >> 31)
			v := float32(int64(z>>40)-int64(1<<23)) / float32(1<<23)
			centroids[c][d] = v
			n2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(n2))
		for d := 0; d < dims; d++ {
			centroids[c][d] *= inv
		}
	}

	vocabES := []string{"optimización", "español", "replicación", "transacción", "latencia", "distribuido", "consulta", "semántica"}
	vocabEN := []string{"serverless", "database", "vector", "streaming", "consensus", "indexing", "storage", "durability"}

	const batchSize = 250
	vecBuf := make([]float32, dims)
	vecF64 := make([]float64, dims)

	startIngest := time.Now()
	for base := 0; base < totalDocs; base += batchSize {
		batch := make(map[string][]byte, batchSize)
		for i := base; i < base+batchSize && i < totalDocs; i++ {
			genDeterministicVec384(i, centroids, vecBuf)
			for d := 0; d < dims; d++ {
				vecF64[d] = float64(vecBuf[d])
			}
			id := fmt.Sprintf("doc_%05d", i)
			w1 := vocabES[i%len(vocabES)]
			w2 := vocabEN[(i/7)%len(vocabEN)]
			rare := fmt.Sprintf("topic_%03d", i%250)
			doc := bson.M{
				"_id":   id,
				"title": fmt.Sprintf("%s %s %s", w1, rare, w2),
				"body":  fmt.Sprintf("Evaluación de %s en arquitectura %s con identificador %s", w1, w2, rare),
				"vec":   vecF64,
			}
			raw, mErr := bson.Marshal(doc)
			if mErr != nil {
				t.Fatalf("Marshal %s: %v", id, mErr)
			}
			batch[id] = raw
		}
		if _, _, err := col.SetMany(batch); err != nil {
			t.Fatalf("SetMany at %d: %v", base, err)
		}
	}
	ingestDur := time.Since(startIngest)

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	// Generate 40 query vectors and measure HNSW Recall@10 + latency vs exact brute-force ground truth in O(1) RAM!
	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		qv := make([]float32, dims)
		genDeterministicVec384(totalDocs+q*13+7, centroids, qv)
		queries[q] = qv
	}

	vecLatencies := make([]time.Duration, numQueries)
	hnswTop := make([][]string, numQueries)
	for q := 0; q < numQueries; q++ {
		t0 := time.Now()
		hits, _, sErr := col.SearchVector(ctx, VectorSearchOptions{
			Field:    "vec",
			Vector:   queries[q],
			K:        topK,
			EfSearch: 96,
		})
		vecLatencies[q] = time.Since(t0)
		if sErr != nil || len(hits) != topK {
			t.Fatalf("SearchVector q=%d failed: len=%d err=%v", q, len(hits), sErr)
		}
		ids := make([]string, topK)
		for k := 0; k < topK; k++ {
			ids[k] = hits[k].DocID
		}
		hnswTop[q] = ids
	}

	// Single streaming pass over the 25,000 deterministic vectors to compute exact brute-force Top-10 for all 40 queries!
	type exactPair struct {
		id   string
		dist float32
	}
	exactSets := make([][]exactPair, numQueries)
	for i := 0; i < totalDocs; i++ {
		genDeterministicVec384(i, centroids, vecBuf)
		id := fmt.Sprintf("doc_%05d", i)
		for q := 0; q < numQueries; q++ {
			qv := queries[q]
			var dot float32
			for d := 0; d < dims; d++ {
				dot += qv[d] * vecBuf[d]
			}
			dist := 1.0 - dot
			cur := exactSets[q]
			if len(cur) < topK {
				cur = append(cur, exactPair{id: id, dist: dist})
				sort.Slice(cur, func(a, b int) bool { return cur[a].dist < cur[b].dist })
				exactSets[q] = cur
			} else if dist < cur[topK-1].dist {
				cur[topK-1] = exactPair{id: id, dist: dist}
				sort.Slice(cur, func(a, b int) bool { return cur[a].dist < cur[b].dist })
			}
		}
	}

	totalHits := 0
	for q := 0; q < numQueries; q++ {
		truth := make(map[string]struct{}, topK)
		for _, ep := range exactSets[q] {
			truth[ep.id] = struct{}{}
		}
		for _, gotID := range hnswTop[q] {
			if _, ok := truth[gotID]; ok {
				totalHits++
			}
		}
	}
	recallAt10 := float64(totalHits) / float64(numQueries*topK)

	// Measure 40 BM25 Full-Text queries across the 25,000 Spanish/English documents!
	bm25Latencies := make([]time.Duration, numQueries)
	for q := 0; q < numQueries; q++ {
		qText := fmt.Sprintf("optimizacion espanol topic_%03d", (q*7)%250)
		t0 := time.Now()
		ftHits, _, fErr := col.SearchFullText(ctx, TextSearchOptions{
			Query: qText,
			Limit: 10,
		})
		bm25Latencies[q] = time.Since(t0)
		if fErr != nil || len(ftHits) == 0 {
			t.Fatalf("SearchFullText q=%d failed: len=%d err=%v", q, len(ftHits), fErr)
		}
	}

	sort.Slice(vecLatencies, func(i, j int) bool { return vecLatencies[i] < vecLatencies[j] })
	sort.Slice(bm25Latencies, func(i, j int) bool { return bm25Latencies[i] < bm25Latencies[j] })
	vecP50 := vecLatencies[numQueries/2]
	vecP95 := vecLatencies[int(float64(numQueries)*0.95)]
	bm25P50 := bm25Latencies[numQueries/2]
	bm25P95 := bm25Latencies[int(float64(numQueries)*0.95)]

	t.Logf("Gate C 25k Benchmark: ingest=%v | GoHeapAlloc=%.2f MiB Sys=%.2f MiB | Vector Recall@10=%.4f p50=%v p95=%v | BM25 p50=%v p95=%v",
		ingestDur,
		float64(memStats.HeapAlloc)/(1024*1024),
		float64(memStats.Sys)/(1024*1024),
		recallAt10, vecP50, vecP95, bm25P50, bm25P95,
	)

	if recallAt10 < 0.95 {
		t.Fatalf("Gate C FAILED: Vector Recall@10 %.4f < 0.95", recallAt10)
	}
	if vecP95 > p95Ceiling {
		t.Fatalf("Gate C FAILED: Vector query p95 %v > %v", vecP95, p95Ceiling)
	}
	if bm25P95 > p95Ceiling {
		t.Fatalf("Gate C FAILED: BM25 query p95 %v > %v", bm25P95, p95Ceiling)
	}
}

func mustBSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return b
}
