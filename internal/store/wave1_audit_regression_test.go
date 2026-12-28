package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/storage"
)

func TestWave1_P002_RestoreBackupPreservesRuntimeStateAndRollsBackOnBadPITR(t *testing.T) {
	cm, _, tmpDir := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	col := cm.GetCollection("items")
	if err := col.Insert("orig", mustMarshal(t, bson.M{"_id": "orig", "v": "before"})); err != nil {
		t.Fatalf("Insert orig: %v", err)
	}

	backupPath := filepath.Join(tmpDir, "base.tar.zst")
	manifest, err := CreateBackup(backupPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Write a post-backup document so rollback vs restore is immediately distinguishable.
	if err := col.Insert("after_backup", mustMarshal(t, bson.M{"_id": "after_backup", "v": "live"})); err != nil {
		t.Fatalf("Insert after_backup: %v", err)
	}

	// Apply dynamic runtime state that MUST survive both rollback and successful restore.
	eng := GetEngine()
	eng.SetLeaseRequired(true)
	eng.SetRole(RolePrimary)
	eng.SetQuota(RuntimeQuota{MaxDiskBytes: 123456789, MaxConns: 42, MaxOpsPerSec: 777})
	eng.Suspend("maintenance")

	// Prepare a corrupted WAL archive segment so PITR replay fails AFTER closing the old engine.
	walDir := filepath.Join(tmpDir, "bad_wal")
	if err := os.MkdirAll(walDir, 0750); err != nil {
		t.Fatalf("MkdirAll bad_wal: %v", err)
	}
	badSeg := filepath.Join(walDir, fmt.Sprintf("term_00000001_lsn_%016d_%016d.lwal.zst", manifest.BaseLSN+1, manifest.BaseLSN+2))
	if err := os.WriteFile(badSeg, []byte("not-a-valid-zstd-wal-segment"), 0640); err != nil {
		t.Fatalf("WriteFile badSeg: %v", err)
	}

	fBad, err := os.Open(backupPath)
	if err != nil {
		t.Fatalf("Open backup (bad PITR): %v", err)
	}
	err = RestoreBackupFromReader(context.Background(), fBad, RestoreOptions{
		WALArchiveDir: walDir,
	})
	_ = fBad.Close()
	if err == nil {
		t.Fatal("expected RestoreBackupFromReader to fail on corrupted PITR WAL segment")
	}

	// Old engine data AND runtime state must be completely restored after rollback!
	engAfterFail := GetEngine()
	if engAfterFail == nil {
		t.Fatal("expected engine reopened after restore rollback")
	}
	if !engAfterFail.IsLeaseRequired() || engAfterFail.Role() != RolePrimary {
		t.Fatalf("rollback lost lease/role state: leaseRequired=%v role=%v", engAfterFail.IsLeaseRequired(), engAfterFail.Role())
	}
	if q := engAfterFail.GetQuota(); q.MaxDiskBytes != 123456789 || q.MaxConns != 42 || q.MaxOpsPerSec != 777 {
		t.Fatalf("rollback lost quota state: %+v", q)
	}
	if susp, reason, retryable := engAfterFail.IsSuspended(); !susp || reason != "maintenance" || retryable {
		t.Fatalf("rollback lost suspended state: susp=%v reason=%q retryable=%v", susp, reason, retryable)
	}
	colAfterFail, ok := cm.GetCollectionIfExists("items")
	if !ok {
		t.Fatal("expected collection 'items' present after rollback")
	}
	if _, found := colAfterFail.Get("after_backup"); !found {
		t.Fatal("expected 'after_backup' doc preserved after restore rollback")
	}

	// Successful restore must replace data with backup AND preserve runtime state.
	fOK, err := os.Open(backupPath)
	if err != nil {
		t.Fatalf("Open backup (ok): %v", err)
	}
	err = RestoreBackupFromReader(context.Background(), fOK, RestoreOptions{})
	_ = fOK.Close()
	if err != nil {
		t.Fatalf("RestoreBackupFromReader (ok) failed: %v", err)
	}

	engAfterOK := GetEngine()
	if engAfterOK == nil {
		t.Fatal("expected engine open after successful restore")
	}
	if !engAfterOK.IsLeaseRequired() || engAfterOK.Role() != RolePrimary {
		t.Fatalf("restore lost lease/role state: leaseRequired=%v role=%v", engAfterOK.IsLeaseRequired(), engAfterOK.Role())
	}
	if q := engAfterOK.GetQuota(); q.MaxDiskBytes != 123456789 || q.MaxConns != 42 || q.MaxOpsPerSec != 777 {
		t.Fatalf("restore lost quota state: %+v", q)
	}
	if susp, reason, retryable := engAfterOK.IsSuspended(); !susp || reason != "maintenance" || retryable {
		t.Fatalf("restore lost suspended state: susp=%v reason=%q retryable=%v", susp, reason, retryable)
	}
	colAfterOK, ok := cm.GetCollectionIfExists("items")
	if !ok {
		t.Fatal("expected collection 'items' present after restore")
	}
	if _, found := colAfterOK.Get("orig"); !found {
		t.Fatal("expected 'orig' doc present after restore")
	}
	if _, found := colAfterOK.Get("after_backup"); found {
		t.Fatal("expected 'after_backup' doc absent after restore to earlier backup")
	}
}

func TestWave1_P003_VecPageCacheGlobalGenAndStaleSnap(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, err := cm.CreateCollection("vec_race")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	spec, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_emb",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "emb"}},
		Vector: &VectorIndexOptions{
			Dimensions:   4,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantFloat32,
		},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	if err := col.Insert("d1", mustMarshal(t, bson.M{"_id": "d1", "emb": []float64{1, 0, 0, 0}})); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	ps, _ := cm.GetPebbleStore("vec_race")
	metaKey := encodeVecMetaKey(ps.colID, spec.ID)

	// 1. PutIfGlobalGen must reject when inFlightWrites > 0.
	eng.vecCache.Clear()
	g0 := eng.vecCache.GlobalWriteGen()
	eng.vecCache.BeginWrite()
	eng.vecCache.PutIfGlobalGen(string(metaKey), []byte{1, 2, 3}, 100, g0)
	eng.vecCache.EndWrite()
	if hit, _ := eng.vecCache.View(metaKey, 1000, func([]byte) error { return nil }); hit {
		t.Fatal("expected PutIfGlobalGen to reject fill while inFlightWrites > 0")
	}

	// 2. PutIfGlobalGen must reject when globalWriteGen advanced (e.g. DeleteKey on a different tag like 'd'/'r').
	g1 := eng.vecCache.GlobalWriteGen()
	dKey := encodeVecDocMapKey(ps.colID, spec.ID, "d1")
	eng.vecCache.DeleteKey(dKey)
	eng.vecCache.PutIfGlobalGen(string(metaKey), []byte{1, 2, 3}, 100, g1)
	if hit, _ := eng.vecCache.View(metaKey, 1000, func([]byte) error { return nil }); hit {
		t.Fatal("expected PutIfGlobalGen to reject fill after globalWriteGen advanced")
	}

	// 3. Off-by-one check: snapshot with readSeq == nextSeq - 1 must NOT populate vecPageCache.
	staleSnap, _, err := eng.CaptureSnapshotAndStartSeq(ctx)
	if err != nil {
		t.Fatalf("CaptureSnapshotAndStartSeq: %v", err)
	}
	defer staleSnap.Close()
	if err := col.Insert("d2", mustMarshal(t, bson.M{"_id": "d2", "emb": []float64{0, 1, 0, 0}})); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}
	eng.vecCache.Clear()
	curNext := eng.nextSeq.Load()
	readSeqOffByOne := curNext - 1
	genNow := eng.vecCache.GlobalWriteGen()
	view := ps.newVecSnapView(staleSnap, readSeqOffByOne, false, genNow)
	if _, err := view.View(ctx, metaKey, func([]byte) error { return nil }); err != nil {
		t.Fatalf("stale view.View: %v", err)
	}
	if hit, _ := eng.vecCache.View(metaKey, curNext+10, func([]byte) error { return nil }); hit {
		t.Fatalf("expected off-by-one readSeq=%d < nextSeq=%d NOT to fill vecPageCache", readSeqOffByOne, curNext)
	}
}

func TestWave1_P004_SweepExpiredTTLSkipsRenewedDoc(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	ctx := context.Background()
	col, err := cm.CreateCollection("ttl_renew")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:       "idx_exp",
		Fields:     []IndexFieldSpec{{Field: "exp", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}
	now := time.Now().UTC()
	if err := col.Insert("expired_doc", mustMarshal(t, bson.M{"_id": "expired_doc", "exp": now.Add(-10 * time.Second)})); err != nil {
		t.Fatalf("Insert expired_doc: %v", err)
	}
	if err := col.Insert("renewed_doc", mustMarshal(t, bson.M{"_id": "renewed_doc", "exp": now.Add(1 * time.Hour)})); err != nil {
		t.Fatalf("Insert renewed_doc: %v", err)
	}
	ps, _ := cm.GetPebbleStore("ttl_renew")
	deleted, err := ps.deleteExpiredMany([]string{"expired_doc", "renewed_doc"}, now)
	if err != nil {
		t.Fatalf("deleteExpiredMany: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("expected exactly 1 expired doc deleted (renewed doc skipped), got %d", deleted)
	}
	if _, found := col.Get("expired_doc"); found {
		t.Fatal("expected expired_doc to be deleted")
	}
	if _, found := col.Get("renewed_doc"); !found {
		t.Fatal("expected renewed_doc to remain intact")
	}
	rep, err := ScrubEngineBijectiveIntegrity(ctx, GetEngine())
	if err != nil || !rep.OK {
		t.Fatalf("scrub failed after deleteExpiredMany: err=%v violations=%v", err, rep.Violations)
	}
}

func TestWave1_P005_DeleteVectorNodeNoResurrectAndFallbackEntry(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, err := cm.CreateCollection("vec_del")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	spec, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:   "idx_emb",
		Type:   IndexTypeVector,
		Fields: []IndexFieldSpec{{Field: "emb"}},
		Vector: &VectorIndexOptions{
			Dimensions:   4,
			Metric:       VectorMetricCosine,
			Quantization: VectorQuantFloat32,
		},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	_ = col.Insert("a", mustMarshal(t, bson.M{"_id": "a", "emb": []float64{1, 0, 0, 0}}))
	_ = col.Insert("b", mustMarshal(t, bson.M{"_id": "b", "emb": []float64{0.9, 0.1, 0, 0}}))
	_ = col.Insert("c", mustMarshal(t, bson.M{"_id": "c", "emb": []float64{0, 1, 0, 0}}))

	ps, _ := cm.GetPebbleStore("vec_del")
	engStorage, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	getNode := func(docID string) (uint64, uint8) {
		raw, found, gErr := engStorage.Get(ctx, encodeVecDocMapKey(ps.colID, spec.ID, docID))
		if gErr != nil || !found {
			t.Fatalf("missing docMap for %s: found=%v err=%v", docID, found, gErr)
		}
		nid, lvl, ok := decodeVecDocMapVal(raw)
		if !ok {
			t.Fatalf("decodeVecDocMapVal failed for %s", docID)
		}
		return nid, lvl
	}
	nodeA, lvlA := getNode("a")
	nodeB, lvlB := getNode("b")
	nodeC, _ := getNode("c")

	// Simulate nodeB already deleted ('g' missing, 'i' tombstoned) while nodeA's adjacency list still references nodeB.
	tbCorrupt, err := eng.NewTrackedBatch(false)
	if err != nil {
		t.Fatalf("NewTrackedBatch corrupt: %v", err)
	}
	for l := uint8(0); l <= lvlB; l++ {
		_ = tbCorrupt.Delete(encodeVecGraphKeyOwned(ps.colID, spec.ID, l, nodeB))
	}
	_ = tbCorrupt.Set(encodeVecNodeKeyOwned(ps.colID, spec.ID, 'i', nodeB), encodeVecReverseVal(true, "b"))
	if err := tbCorrupt.Commit(ctx); err != nil {
		_ = tbCorrupt.Close()
		t.Fatalf("Commit corrupt: %v", err)
	}
	_ = tbCorrupt.Close()

	// Deleting nodeA must NOT resurrect nodeB's 'g' key!
	tbDel, err := eng.NewTrackedBatch(false)
	if err != nil {
		t.Fatalf("NewTrackedBatch del: %v", err)
	}
	ov := newVecBatchOverlay(engStorage, tbDel)
	meta, err := readVecGraphMeta(ctx, ov, ps.colID, spec.ID)
	if err != nil {
		_ = tbDel.Close()
		t.Fatalf("readVecGraphMeta: %v", err)
	}
	if err := deleteVectorNodeInOverlay(ctx, ov, ps.colID, spec, "a", nodeA, lvlA, &meta); err != nil {
		_ = tbDel.Close()
		t.Fatalf("deleteVectorNodeInOverlay: %v", err)
	}
	if err := tbDel.Commit(ctx); err != nil {
		_ = tbDel.Close()
		t.Fatalf("Commit del: %v", err)
	}
	_ = tbDel.Close()

	if _, found, _ := engStorage.Get(ctx, encodeVecGraphKeyOwned(ps.colID, spec.ID, 0, nodeB)); found {
		t.Fatalf("deleteVectorNodeInOverlay resurrected deleted node %d graph key!", nodeB)
	}

	// Verify findFallbackEntryNode skips a node whose 'q' key is missing and selects live nodeC.
	deadNodeID := meta.nextNodeID
	tbGhost, _ := eng.NewTrackedBatch(false)
	ovGhost := newVecBatchOverlay(engStorage, tbGhost)
	_ = ovGhost.Set(encodeVecGraphKeyOwned(ps.colID, spec.ID, 2, deadNodeID), encodeVecNeighbors(nil))
	_ = ovGhost.Set(encodeVecNodeKeyOwned(ps.colID, spec.ID, 'i', deadNodeID), encodeVecReverseVal(false, "ghost"))
	gotID, _, foundFallback := findFallbackEntryNode(ctx, ovGhost, ps.colID, spec.ID, 2, nodeA)
	_ = tbGhost.Close()
	if !foundFallback || gotID != nodeC {
		t.Fatalf("expected findFallbackEntryNode to skip ghost node %d (no 'q') and pick live node %d, got found=%v id=%d", deadNodeID, nodeC, foundFallback, gotID)
	}

	// Verify scrubber flags a dead entryNodeID when activeCount > 0.
	metaBad := meta
	metaBad.entryNodeID = nodeB
	metaBad.activeCount = 1
	tbMeta, _ := eng.NewTrackedBatch(false)
	_ = tbMeta.Set(encodeVecMetaKey(ps.colID, spec.ID), encodeVecMetaValue(metaBad))
	_ = tbMeta.Commit(ctx)
	_ = tbMeta.Close()
	rep, err := ScrubEngineBijectiveIntegrity(ctx, eng)
	if err != nil {
		t.Fatalf("ScrubEngineBijectiveIntegrity: %v", err)
	}
	if rep.OK {
		t.Fatal("expected scrubber to flag non-live HNSW entryNodeID")
	}
}

func TestWave1_P006_UniqueBuildingConcurrentInsertAndDelete(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, err := cm.CreateCollection("uniq_build")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ps, _ := cm.GetPebbleStore("uniq_build")

	// Unit-level verification of BUILDING unique index plan & guarded UniqueDeletes.
	specBuilding := IndexSpec{
		ID:     2,
		Name:   "idx_email",
		Type:   IndexTypeBTree,
		Fields: []IndexFieldSpec{{Field: "email", Direction: "asc"}},
		Unique: true,
		State:  IndexStateBuilding,
	}
	docA := mustMarshal(t, bson.M{"_id": "a", "email": "dup@example.com"})
	planSame, err := computeIndexPlanWithBuildCheck(ps.colID, "a", docA, true, docA, true, []IndexSpec{specBuilding}, nil)
	if err != nil {
		t.Fatalf("computeIndexPlanWithBuildCheck (same): %v", err)
	}
	if len(planSame.UniqueChecks) != 1 {
		t.Fatalf("expected BUILDING unique index to keep UniqueChecks even when ownedByOld, got %d", len(planSame.UniqueChecks))
	}
	planDel, err := computeIndexPlanWithBuildCheck(ps.colID, "a", docA, true, nil, false, []IndexSpec{specBuilding}, nil)
	if err != nil {
		t.Fatalf("computeIndexPlanWithBuildCheck (del): %v", err)
	}
	if len(planDel.UniqueDeletes) != 1 {
		t.Fatalf("expected BUILDING unique index delete to emit UniqueDeletes, got %d", len(planDel.UniqueDeletes))
	}
	uKey := planDel.UniqueDeletes[0]

	// Seed unique key owned by doc "b"; deleting as doc "a" MUST NOT remove "b"'s key!
	tbSeed, _ := eng.NewTrackedBatch(true)
	_ = tbSeed.Set(uKey, storage.EncodeUniqueValue("b", nil))
	if err := tbSeed.Commit(ctx); err != nil {
		_ = tbSeed.Close()
		t.Fatalf("Commit seed: %v", err)
	}
	_ = tbSeed.Close()

	tbDelA, _ := eng.NewTrackedBatch(true)
	if err := verifyAndApplyIndexPlan(tbDelA, "a", planDel); err != nil {
		_ = tbDelA.Close()
		t.Fatalf("verifyAndApplyIndexPlan (del a): %v", err)
	}
	if err := tbDelA.Commit(ctx); err != nil {
		_ = tbDelA.Close()
		t.Fatalf("Commit del a: %v", err)
	}
	_ = tbDelA.Close()

	engStorage, _ := eng.Storage()
	if val, found, _ := engStorage.Get(ctx, uKey); !found {
		t.Fatal("expected doc 'b' unique key to survive guarded UniqueDelete by doc 'a'")
	} else if owner, _, decErr := storage.DecodeUniqueValue(val); decErr != nil || owner != "b" {
		t.Fatalf("expected owner 'b', got %q err=%v", owner, decErr)
	}

	// Clean synthetic key before running concurrent online UNIQUE CreateIndexEx stress.
	tbClr, _ := eng.NewTrackedBatch(false)
	_ = tbClr.Delete(uKey)
	_ = tbClr.Commit(ctx)
	_ = tbClr.Close()

	for i := 0; i < 60; i++ {
		id := fmt.Sprintf("init_%03d", i)
		_ = col.Insert(id, mustMarshal(t, bson.M{"_id": id, "email": fmt.Sprintf("u%03d@example.com", i)}))
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			id := fmt.Sprintf("dyn_%03d", i)
			email := fmt.Sprintf("dyn_%03d@example.com", i%10)
			_ = col.Insert(id, mustMarshal(t, bson.M{"_id": id, "email": email}))
			if i%2 == 0 {
				_ = col.Delete(id)
			}
		}
	}()
	var idxErr error
	go func() {
		defer wg.Done()
		_, idxErr = col.CreateIndexEx(ctx, IndexSpec{
			Name:   "idx_email",
			Type:   IndexTypeBTree,
			Fields: []IndexFieldSpec{{Field: "email", Direction: "asc"}},
			Unique: true,
		})
	}()
	wg.Wait()
	_ = idxErr

	rep, err := ScrubEngineBijectiveIntegrity(ctx, eng)
	if err != nil || !rep.OK {
		t.Fatalf("scrub failed after concurrent UNIQUE BUILDING stress: err=%v violations=%v", err, rep.Violations)
	}
}

func TestWave1_P007_CommittedLocallyOnReplHookError(t *testing.T) {
	cm, _, _ := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	eng := GetEngine()
	col := cm.GetCollection("quorum_test")
	ps, _ := cm.GetPebbleStore("quorum_test")

	eng.SetReplCommitHook(func(lsn uint64, recBytes []byte) error {
		return ErrSyncQuorumUnavailable
	})
	defer eng.SetReplCommitHook(nil)

	err := col.Insert("k1", mustMarshal(t, bson.M{"_id": "k1", "v": 1}))
	if !errors.Is(err, ErrSyncQuorumUnavailable) {
		t.Fatalf("expected ErrSyncQuorumUnavailable from hook, got %v", err)
	}
	if eng.LastLSN() == 0 {
		t.Fatal("expected LastLSN advanced when commit succeeded locally")
	}
	if _, found := col.Get("k1"); !found {
		t.Fatal("expected k1 durably readable after local commit + hook error")
	}
	if ps.approxDocCount.Load() != 1 {
		t.Fatalf("expected approxDocCount=1 after CommittedLocally insert, got %d", ps.approxDocCount.Load())
	}

	// Verify TrackedBatch.CommittedLocally() directly.
	tb, err := eng.NewTrackedBatch(false)
	if err != nil {
		t.Fatalf("NewTrackedBatch: %v", err)
	}
	defer tb.Close()
	if err := tb.Set(storage.EncodeDocKey(ps.colID, "k2"), storage.EncodeRecordEnvelope(mustMarshal(t, bson.M{"_id": "k2"}), time.Now().UTC().UnixNano(), eng.nextSeq.Add(1))); err != nil {
		t.Fatalf("tb.Set: %v", err)
	}
	if err := tb.Commit(context.Background()); !errors.Is(err, ErrSyncQuorumUnavailable) {
		t.Fatalf("expected hook error from tb.Commit, got %v", err)
	}
	if !tb.CommittedLocally() {
		t.Fatal("expected tb.CommittedLocally() == true when only post-commit hook failed")
	}
}

func TestWave1_P105_CodeWithScopeEquivalentNoPanic(t *testing.T) {
	a := primitive.CodeWithScope{Code: "function(){return x;}", Scope: bson.M{"x": int32(5), "tags": bson.A{"a", "b"}}}
	b := primitive.CodeWithScope{Code: "function(){return x;}", Scope: bson.D{{Key: "x", Value: int64(5)}, {Key: "tags", Value: []any{"a", "b"}}}}
	c := primitive.CodeWithScope{Code: "function(){return x;}", Scope: bson.M{"x": int32(6)}}
	d := primitive.CodeWithScope{Code: "function(){return y;}", Scope: bson.M{"x": int32(5)}}

	if !bsonValuesEquivalent(a, b) {
		t.Fatal("expected equivalent CodeWithScope values with equivalent scopes to match")
	}
	if bsonValuesEquivalent(a, c) {
		t.Fatal("expected CodeWithScope values with different scopes not to match")
	}
	if bsonValuesEquivalent(a, d) {
		t.Fatal("expected CodeWithScope values with different code not to match")
	}
	if bsonValuesEquivalent(a, "not-code") {
		t.Fatal("expected CodeWithScope vs string not to match")
	}
	// Arbitrary uncomparable struct/map/slice fallback must not panic.
	type holder struct{ s []int }
	if !bsonValuesEquivalent(holder{s: []int{1, 2}}, holder{s: []int{1, 2}}) {
		t.Fatal("expected reflect.DeepEqual fallback to equate matching uncomparable values without panicking")
	}
	if bsonValuesEquivalent(holder{s: []int{1, 2}}, holder{s: []int{1, 3}}) {
		t.Fatal("expected reflect.DeepEqual fallback to distinguish non-matching values")
	}
}
