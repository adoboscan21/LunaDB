package store

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestPreReleaseV3_P001_StaleSnapshotNeverPoisonsVecPageCacheAndDeleteIndexSerializes(t *testing.T) {
	dir := t.TempDir()
	eng, cm := openPhaseCTestEngine(t, dir, false, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("vec_mvcc")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:   "idx_emb",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "emb"}},
		Vector: &VectorIndexOptions{
			Dimensions:   4,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantFloat32,
			M:            8,
		},
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}

	doc1, _ := bson.Marshal(bson.M{"title": "first", "emb": []float64{1, 0, 0, 0}})
	if err := col.Set("d1", doc1); err != nil {
		t.Fatalf("Set d1: %v", err)
	}

	ps := col.(*PebbleStore)
	ctx := context.Background()

	// Capture an older MVCC snapshot when only d1 exists in the HNSW graph.
	staleSnap, staleSeq, err := eng.CaptureSnapshotAndStartSeq(ctx)
	if err != nil {
		t.Fatalf("CaptureSnapshotAndStartSeq: %v", err)
	}
	defer staleSnap.Close()

	// Commit newer vectors d2 and d3, advancing the HNSW graph metadata ('m') and neighbor lists ('g').
	doc2, _ := bson.Marshal(bson.M{"title": "second", "emb": []float64{0, 1, 0, 0}})
	doc3, _ := bson.Marshal(bson.M{"title": "third", "emb": []float64{0, 0, 1, 0}})
	if err := col.Set("d2", doc2); err != nil {
		t.Fatalf("Set d2: %v", err)
	}
	if err := col.Set("d3", doc3); err != nil {
		t.Fatalf("Set d3: %v", err)
	}

	// Simulate cold cache / LRU eviction right before the stale snapshot reads 'm' and 'g'.
	eng.vecCache.Clear()

	spec, ok := ps.FindVectorIndex("emb", "idx_emb")
	if !ok {
		t.Fatalf("expected vector index idx_emb")
	}
	staleView := ps.newVecSnapView(staleSnap, staleSeq, false, eng.vecCache.GlobalWriteGen())
	metaKey := encodeVecMetaKey(ps.colID, spec.ID)
	var staleActiveCount uint64
	found, err := staleView.View(ctx, metaKey, func(val []byte) error {
		if m, okDec := decodeVecMetaValue(val); okDec {
			staleActiveCount = m.activeCount
		}
		return nil
	})
	if err != nil || !found || staleActiveCount != 1 {
		t.Fatalf("expected stale snapshot to observe activeCount=1, got found=%v count=%d err=%v", found, staleActiveCount, err)
	}

	// Now run a fresh SearchVector for [0, 0, 1, 0] ("d3"): if the stale snapshot had poisoned vecPageCache
	// with commitSeq = engine.nextSeq, d3 would be invisible!
	hits, _, err := ps.SearchVector(ctx, VectorSearchOptions{
		Field:  "emb",
		Vector: []float32{0, 0, 1, 0},
		K:      3,
	})
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 3 || hits[0].DocID != "d3" {
		t.Fatalf("expected fresh SearchVector top hit 'd3' with 3 total hits (zero cache poisoning), got %+v", hits)
	}

	// Concurrent SearchVector + DropIndex race verification.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 15; j++ {
				_, _, _ = ps.SearchVector(ctx, VectorSearchOptions{
					Field:  "emb",
					Vector: []float32{1, 0, 0, 0},
					K:      2,
				})
			}
		}()
	}
	if err := col.DeleteIndex("idx_emb"); err != nil {
		t.Fatalf("DeleteIndex(idx_emb): %v", err)
	}
	wg.Wait()
}

func TestPreReleaseV3_P101_AtomicBoundsNaNAndNestedArrayDuplicateBSONKeys(t *testing.T) {
	dir := t.TempDir()
	_, cm := openPhaseCTestEngine(t, dir, false, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("atomic_audit")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	baseDoc, _ := bson.Marshal(bson.M{"_id": "doc1", "count": int64(1), "tags": bson.A{"a"}})
	if err := col.Set("doc1", baseDoc); err != nil {
		t.Fatalf("Set doc1: %v", err)
	}
	now := time.Now().UTC()

	// 1. $set creating nesting depth > 16 must fail.
	deep := bson.M{"leaf": "ok"}
	for i := 0; i < 18; i++ {
		deep = bson.M{"n": deep}
	}
	deepPatch, _ := bson.Marshal(bson.M{"$set": bson.M{"root": deep}})
	if plan, err := CompileUpdateSpec(deepPatch); err == nil {
		if _, _, aErr := plan.Apply(baseDoc, "doc1", now, false); aErr == nil {
			t.Fatalf("expected post-mutation nesting depth > 16 to be rejected")
		}
	}

	// 2. $set with array > 10,000 elements must fail.
	hugeArr := make(bson.A, 10001)
	for i := range hugeArr {
		hugeArr[i] = i
	}
	hugePatch, _ := bson.Marshal(bson.M{"$set": bson.M{"big": hugeArr}})
	if plan, err := CompileUpdateSpec(hugePatch); err == nil {
		if _, _, aErr := plan.Apply(baseDoc, "doc1", now, false); aErr == nil {
			t.Fatalf("expected $set array exceeding 10000 elements to be rejected")
		}
	}

	// 3. $set and Mutate Condition with NaN / Inf must fail.
	nanPatch, _ := bson.Marshal(bson.M{"$set": bson.M{"score": math.NaN()}})
	if plan, err := CompileUpdateSpec(nanPatch); err == nil {
		if _, _, aErr := plan.Apply(baseDoc, "doc1", now, false); aErr == nil {
			t.Fatalf("expected $set with NaN to be rejected")
		}
	}
	validIncPlan, err := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"count": int64(1)}}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec($inc): %v", err)
	}
	if _, err := col.Mutate("doc1", MutateOptions{
		Update:    validIncPlan,
		Condition: map[string]any{"count": math.Inf(1)},
	}); err == nil {
		t.Fatalf("expected Mutate Condition with +Inf to fail")
	}

	// 4. $push with $slice overflowing Int32 must fail.
	overflowSlicePatch, _ := bson.Marshal(bson.M{
		"$push": bson.M{
			"tags": bson.M{
				"$each":  bson.A{"b"},
				"$slice": int64(math.MaxInt32) + 10,
			},
		},
	})
	if _, err := CompileUpdateSpec(overflowSlicePatch); err == nil {
		t.Fatalf("expected $push.$slice > MaxInt32 to be rejected")
	}

	// 5. Raw BSON with duplicate keys nested inside a 2D array: [[{"k": 1, "k": 2}]] must be rejected!
	dupObj := buildRawBSONDocWithTwoKeys("k", 1, "k", 2)
	innerArrDoc := buildRawBSONSingleDocElem("0", 0x03, dupObj)      // array {"0": {k:1, k:2}}
	outerArrDoc := buildRawBSONSingleDocElem("0", 0x04, innerArrDoc) // array {"0": [{"k":1, "k":2}]}
	topDoc := buildRawBSONSingleDocElem("matrix", 0x04, outerArrDoc)

	if err := ValidateNoDuplicateBSONKeys(topDoc); err == nil {
		t.Fatalf("expected ValidateNoDuplicateBSONKeys to reject duplicate keys inside nested 2D array")
	}
}

func buildRawBSONDocWithTwoKeys(k1 string, v1 int32, k2 string, v2 int32) []byte {
	var body []byte
	var b4 [4]byte
	body = append(body, 0x10) // int32
	body = append(body, []byte(k1)...)
	body = append(body, 0x00)
	binary.LittleEndian.PutUint32(b4[:], uint32(v1))
	body = append(body, b4[:]...)

	body = append(body, 0x10) // int32
	body = append(body, []byte(k2)...)
	body = append(body, 0x00)
	binary.LittleEndian.PutUint32(b4[:], uint32(v2))
	body = append(body, b4[:]...)

	body = append(body, 0x00) // eoo
	total := len(body) + 4
	out := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(out[:4], uint32(total))
	copy(out[4:], body)
	return out
}

func buildRawBSONSingleDocElem(name string, elemType byte, payload []byte) []byte {
	var body []byte
	body = append(body, elemType)
	body = append(body, []byte(name)...)
	body = append(body, 0x00)
	body = append(body, payload...)
	body = append(body, 0x00)
	out := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(out[:4], uint32(len(out)))
	copy(out[4:], body)
	return out
}

func TestPreReleaseV3_P103_VectorNormOverflowAndEncryptedPITRFailClosed(t *testing.T) {
	// 1. Float32 squared-norm overflow on L2 and Dot must be rejected cleanly.
	overflowVec := []float32{1e20, 1e20, 0, 0}
	if _, err := validateAndPrepareVector(overflowVec, 4, VectorMetricL2, "emb"); err == nil {
		t.Fatalf("expected L2 squared-norm overflow vector to be rejected")
	}
	if _, err := validateAndPrepareVector(overflowVec, 4, VectorMetricDot, "emb"); err == nil {
		t.Fatalf("expected Dot squared-norm overflow vector to be rejected")
	}

	// 2. Backup .enc plaintext downgrade & PITR TargetLSN fail-closed checks.
	dir := t.TempDir()
	_, cm := openPhaseCTestEngine(t, dir, false, true)
	defer func() {
		cm.StopTTLWorker()
		_ = CloseEngine()
	}()

	col, err := cm.CreateCollection("items")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 3; i++ {
		b, _ := bson.Marshal(bson.M{"n": i})
		if err := col.Set("k"+string(rune('0'+i)), b); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}

	bkpDir := t.TempDir()
	plainPath := filepath.Join(bkpDir, "snap.tar.zst")
	manifest, err := CreateEncryptedOrPlainLocalBackup(plainPath, nil)
	if err != nil {
		t.Fatalf("CreateEncryptedOrPlainLocalBackup(plain): %v", err)
	}

	// Copy plaintext archive to a .enc filename and attempt restore with a 32-byte key: MUST fail closed!
	downgradedEncPath := filepath.Join(bkpDir, "snap_downgraded.tar.zst.enc")
	rawPlain, err := os.ReadFile(plainPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if err := os.WriteFile(downgradedEncPath, rawPlain, 0600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	key32 := []byte("0123456789abcdef0123456789abcdef")
	if err := RestoreBackup(downgradedEncPath, RestoreOptions{EncryptionKey: key32}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected plaintext downgrade on .enc archive to fail with ErrInvalidBackup, got %v", err)
	}

	// Attempt restore with TargetLSN strictly below manifest.BaseLSN: MUST fail closed!
	if manifest.BaseLSN > 1 {
		if err := RestoreBackup(plainPath, RestoreOptions{TargetLSN: manifest.BaseLSN - 1}); !errors.Is(err, ErrInvalidBackup) {
			t.Fatalf("expected TargetLSN < BaseLSN to fail with ErrInvalidBackup, got %v", err)
		}
	}

	// Attempt restore with unreachable TargetLSN > BaseLSN and no WAL segments: MUST fail closed!
	if err := RestoreBackup(plainPath, RestoreOptions{TargetLSN: manifest.BaseLSN + 500}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected incomplete WAL chain for TargetLSN to fail with ErrInvalidBackup, got %v", err)
	}
}
