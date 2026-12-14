package store

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func TestScrubEngineBijectiveIntegrity_DetectsHealthyAndCorruptedIndexes(t *testing.T) {
	dir := t.TempDir()
	if err := InitEngine(EngineOptions{
		DataDir:           dir,
		CacheSizeBytes:    16 << 20,
		MemTableSizeBytes: 8 << 20,
		MinFreeDiskBytes:  0,
	}); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	defer cm.StopTTLWorker()

	ctx := context.Background()
	col := cm.GetCollection("items").(*PebbleStore)
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_sku_unique",
		Fields: []IndexFieldSpec{{Field: "sku", Direction: "asc"}},
		Unique: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx unique: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:     "idx_tags_mk",
		Fields:   []IndexFieldSpec{{Field: "tags", Direction: "asc"}, {Field: "score", Direction: "desc"}},
		Multikey: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx multikey: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_ft_body",
		Type:   IndexTypeFullText,
		Fields: []IndexFieldSpec{{Field: "body"}},
		FullText: &FullTextIndexOptions{
			Language: "es",
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx fulltext: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_vec_emb",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "emb"}},
		Vector: &VectorIndexOptions{
			Dimensions:   4,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantInt8,
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx vector: %v", err)
	}

	for i := 0; i < 15; i++ {
		raw, _ := bson.Marshal(bson.M{
			"_id":   "doc_" + string(rune('a'+i)),
			"sku":   "SKU-" + string(rune('A'+i)),
			"tags":  bson.A{"go", "edge", "tag_" + string(rune('a'+(i%3)))},
			"score": int64(i * 10),
			"body":  "Base de datos distribuida rápida con búsqueda híbrida y vectores",
			"emb":   bson.A{0.25 * float64(i+1), 0.5, 0.1, 0.9},
		})
		if err := col.Set("doc_"+string(rune('a'+i)), raw); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	// Delete a couple of documents to exercise differential cleanup across 0x02, 0x03, 0x06, 0x07
	if err := col.Delete("doc_b"); err != nil {
		t.Fatalf("Delete doc_b: %v", err)
	}
	if err := col.Delete("doc_e"); err != nil {
		t.Fatalf("Delete doc_e: %v", err)
	}

	rep, err := ScrubEngineBijectiveIntegrity(ctx, GetEngine())
	if err != nil {
		t.Fatalf("ScrubEngineBijectiveIntegrity: %v", err)
	}
	if !rep.OK || len(rep.Violations) > 0 {
		t.Fatalf("expected clean bijective scrub, got violations: %v", rep.Violations)
	}
	if rep.CanonicalSHA256 == "" || rep.PhysicalIndexSHA256 == "" {
		t.Fatalf("expected non-empty SHA-256 digests, got %+v", rep)
	}

	// Inject a synthetic orphan key into NSIndex (0x02) directly via StorageEngine and verify scrubber catches it!
	s, _ := GetEngine().Storage()
	orphanKey := append(storage.EncodeIndexPrefixHeader(storage.NSIndex, col.CollectionID(), 1), []byte("corrupted_orphan")...)
	wb := s.NewBatch(false)
	_ = wb.Set(orphanKey, []byte{})
	if err := wb.Commit(ctx, storage.SyncDurable); err != nil {
		t.Fatalf("inject orphan key: %v", err)
	}
	_ = wb.Close()

	repBad, err := ScrubEngineBijectiveIntegrity(ctx, GetEngine())
	if err != nil {
		t.Fatalf("ScrubEngineBijectiveIntegrity after corruption: %v", err)
	}
	if repBad.OK || len(repBad.Violations) == 0 {
		t.Fatalf("expected scrubber to detect injected orphan NSIndex key!")
	}
}
