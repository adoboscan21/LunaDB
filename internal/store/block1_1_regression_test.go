package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

func TestBlock11_PITRRestoreNewClusterIDRotationAndReadOnlyFile(t *testing.T) {
	cm, _, tmpDir := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	eng := GetEngine()
	origClusterID := eng.ClusterID()
	if err := eng.Promote(3, "term3-lease", 30*time.Second); err != nil {
		t.Fatalf("Promote term 3: %v", err)
	}

	col, err := cm.CreateCollection("pitr_fork")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := col.Insert("orig", mustMarshal(t, bson.M{"_id": "orig", "v": "base"})); err != nil {
		t.Fatalf("Insert orig: %v", err)
	}

	backupPath := filepath.Join(tmpDir, "base_ro.tar.zst")
	manifest, err := CreateBackup(backupPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Capture a post-backup WAL record and archive it into walDir.
	walDir := filepath.Join(tmpDir, "wal")
	if err := col.Insert("after_pitr", mustMarshal(t, bson.M{"_id": "after_pitr", "v": "replayed"})); err != nil {
		t.Fatalf("Insert after_pitr: %v", err)
	}
	afterLSN := eng.LastLSN()
	if afterLSN <= manifest.BaseLSN {
		t.Fatalf("expected afterLSN (%d) > baseLSN (%d)", afterLSN, manifest.BaseLSN)
	}
	st, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	var encodedRecs [][]byte
	for lsn := manifest.BaseLSN + 1; lsn <= afterLSN; lsn++ {
		raw, found, gErr := st.Get(context.Background(), storage.EncodeReplKey(lsn))
		if gErr != nil || !found {
			t.Fatalf("expected NSRepl record at LSN %d (found=%v err=%v)", lsn, found, gErr)
		}
		encodedRecs = append(encodedRecs, raw)
	}
	if _, err := WriteWALArchiveSegmentEx(walDir, 3, manifest.BaseLSN+1, afterLSN, encodedRecs, nil); err != nil {
		t.Fatalf("WriteWALArchiveSegmentEx: %v", err)
	}

	// Simulate :ro backup file permission and verify RestoreBackup neither mutates nor renames it.
	if err := os.Chmod(backupPath, 0444); err != nil {
		t.Fatalf("Chmod backup read-only: %v", err)
	}
	defer func() { _ = os.Chmod(backupPath, 0644) }()

	// Passing the SAME ClusterID must NOT rotate cluster identity.
	if err := RestoreBackup(backupPath, RestoreOptions{
		WALArchiveDir: walDir,
		NewClusterID:  origClusterID,
	}); err != nil {
		t.Fatalf("RestoreBackup (same ClusterID): %v", err)
	}
	eng = GetEngine()
	if eng.ClusterID() != origClusterID || eng.Term() != 3 || eng.LastLSN() != afterLSN {
		t.Fatalf("same ClusterID should not rotate: cid=%s term=%d lsn=%d", eng.ClusterID(), eng.Term(), eng.LastLSN())
	}

	// Passing a DISTINCT NewClusterID must atomically purge NSRepl/MetaRepl, rotate metadata, reset Term=1 and LSN=0, and reload CM.
	const newCID = "forked-cluster-block11"
	if err := RestoreBackup(backupPath, RestoreOptions{
		WALArchiveDir: walDir,
		NewClusterID:  newCID,
	}); err != nil {
		t.Fatalf("RestoreBackup (new ClusterID): %v", err)
	}
	eng = GetEngine()
	if eng == nil {
		t.Fatal("expected rotated engine open")
	}
	meta := eng.Metadata()
	if eng.ClusterID() != newCID {
		t.Fatalf("expected ClusterID=%q, got %q", newCID, eng.ClusterID())
	}
	if meta.ParentClusterID != origClusterID {
		t.Fatalf("expected ParentClusterID=%q, got %q", origClusterID, meta.ParentClusterID)
	}
	if meta.BranchLSN != afterLSN {
		t.Fatalf("expected BranchLSN=%d, got %d", afterLSN, meta.BranchLSN)
	}
	if eng.Term() != 1 || meta.Term != 1 {
		t.Fatalf("expected Term=1 after rotation, got eng.Term=%d meta.Term=%d", eng.Term(), meta.Term)
	}
	if eng.LastLSN() != 0 {
		t.Fatalf("expected LastLSN=0 after rotation, got %d", eng.LastLSN())
	}

	// Verify NSRepl has zero inherited records.
	st, err = eng.Storage()
	if err != nil {
		t.Fatalf("Storage after rotation: %v", err)
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: []byte{storage.NSRepl},
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	})
	if err != nil {
		t.Fatalf("NewIter NSRepl: %v", err)
	}
	hasReplKey := it.First() && it.Valid()
	_ = it.Close()
	if hasReplKey {
		t.Fatal("expected NSRepl completely purged after NewClusterID rotation")
	}

	// Verify CollectionManager reloaded cleanly against the rotated engine and kept PITR data.
	colAfter, ok := cm.GetCollectionIfExists("pitr_fork")
	if !ok {
		t.Fatal("expected collection pitr_fork present after rotation")
	}
	if _, found := colAfter.Get("orig"); !found {
		t.Fatal("expected 'orig' doc present after rotation")
	}
	if _, found := colAfter.Get("after_pitr"); !found {
		t.Fatal("expected 'after_pitr' doc present after rotation")
	}
	if err := colAfter.Insert("post_fork", mustMarshal(t, bson.M{"_id": "post_fork", "v": "new"})); err != nil {
		t.Fatalf("Insert post_fork: %v", err)
	}
	if eng.LastLSN() != 1 || eng.Term() != 1 {
		t.Fatalf("expected first forked write at LSN=1 Term=1, got LSN=%d Term=%d", eng.LastLSN(), eng.Term())
	}
	if _, err := os.Stat(backupPath); err != nil {
		t.Fatalf("expected original read-only backup file untouched: %v", err)
	}
}

func TestBlock11_RestoreBackupLeasedPrimaryAndHookPreservation(t *testing.T) {
	cm, _, tmpDir := setupTestEngine(t, func(o *EngineOptions) {
		o.WALArchiveDir = filepath.Join(t.TempDir(), "archive_unused")
		o.ReplicationEnabled = false
	})
	eng := GetEngine()

	var preCalls, commitCalls atomic.Int32
	eng.SetReplicationEnabled(true)
	eng.SetReplPreCommitHook(func() error {
		preCalls.Add(1)
		return nil
	})
	eng.SetReplCommitHook(func(lsn uint64, recBytes []byte) error {
		commitCalls.Add(1)
		return nil
	})
	if err := eng.RenewLease(eng.Term(), "primary-lease-1", 30*time.Second); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	eng.SetLeaseRequired(true)

	col, err := cm.CreateCollection("leased_items")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := col.Insert("base", mustMarshal(t, bson.M{"_id": "base"})); err != nil {
		t.Fatalf("Insert base: %v", err)
	}
	backupPath := filepath.Join(tmpDir, "leased_base.tar.zst")
	manifest, err := CreateBackup(backupPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if err := col.Insert("live", mustMarshal(t, bson.M{"_id": "live"})); err != nil {
		t.Fatalf("Insert live: %v", err)
	}

	// 1. Trigger rollback via corrupted WAL segment.
	badWAL := filepath.Join(tmpDir, "bad_wal")
	if err := os.MkdirAll(badWAL, 0750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	badSeg := filepath.Join(badWAL, fmt.Sprintf("term_00000001_lsn_%016d_%016d.lwal.zst", manifest.BaseLSN+1, manifest.BaseLSN+2))
	if err := os.WriteFile(badSeg, []byte("corrupt-wal"), 0640); err != nil {
		t.Fatalf("WriteFile badSeg: %v", err)
	}
	fBad, err := os.Open(backupPath)
	if err != nil {
		t.Fatalf("Open bad: %v", err)
	}
	err = RestoreBackupFromReader(context.Background(), fBad, RestoreOptions{WALArchiveDir: badWAL})
	_ = fBad.Close()
	if err == nil {
		t.Fatal("expected RestoreBackupFromReader failure on bad WAL")
	}

	eng = GetEngine()
	if !eng.IsLeaseRequired() || eng.IsFenced() {
		t.Fatalf("rollback must preserve active lease without self-fencing: leaseRequired=%v fenced=%v", eng.IsLeaseRequired(), eng.IsFenced())
	}
	if !eng.replEnabled.Load() || !eng.Options().ReplicationEnabled {
		t.Fatal("rollback lost ReplicationEnabled state")
	}
	preBefore, commitBefore := preCalls.Load(), commitCalls.Load()
	col, _ = cm.GetCollectionIfExists("leased_items")
	if _, found := col.Get("live"); !found {
		t.Fatal("rollback lost live doc")
	}
	if err := col.Insert("after_rollback", mustMarshal(t, bson.M{"_id": "after_rollback"})); err != nil {
		t.Fatalf("Insert after_rollback failed (unexpected fence?): %v", err)
	}
	if preCalls.Load() <= preBefore || commitCalls.Load() <= commitBefore {
		t.Fatalf("rollback lost dynamic repl hooks: pre=%d->%d commit=%d->%d", preBefore, preCalls.Load(), commitBefore, commitCalls.Load())
	}

	// 2. Successful restore must also keep active lease + hooks + replEnabled intact.
	fOK, err := os.Open(backupPath)
	if err != nil {
		t.Fatalf("Open ok: %v", err)
	}
	err = RestoreBackupFromReader(context.Background(), fOK, RestoreOptions{})
	_ = fOK.Close()
	if err != nil {
		t.Fatalf("RestoreBackupFromReader (ok): %v", err)
	}
	eng = GetEngine()
	if !eng.IsLeaseRequired() || eng.IsFenced() {
		t.Fatalf("restore must preserve active lease without self-fencing: leaseRequired=%v fenced=%v", eng.IsLeaseRequired(), eng.IsFenced())
	}
	preBefore, commitBefore = preCalls.Load(), commitCalls.Load()
	col, _ = cm.GetCollectionIfExists("leased_items")
	if err := col.Insert("after_restore", mustMarshal(t, bson.M{"_id": "after_restore"})); err != nil {
		t.Fatalf("Insert after_restore failed (unexpected fence?): %v", err)
	}
	if preCalls.Load() <= preBefore || commitCalls.Load() <= commitBefore {
		t.Fatalf("restore lost dynamic repl hooks: pre=%d->%d commit=%d->%d", preBefore, preCalls.Load(), commitBefore, commitCalls.Load())
	}

	// 3. Dynamically disabling ReplicationEnabled on an engine with WALArchiveDir must also survive restore.
	eng.SetReplicationEnabled(false)
	fOff, err := os.Open(backupPath)
	if err != nil {
		t.Fatalf("Open off: %v", err)
	}
	err = RestoreBackupFromReader(context.Background(), fOff, RestoreOptions{})
	_ = fOff.Close()
	if err != nil {
		t.Fatalf("RestoreBackupFromReader (repl off): %v", err)
	}
	eng = GetEngine()
	if eng.replEnabled.Load() {
		t.Fatal("expected ReplicationEnabled=false to persist across restore even with WALArchiveDir configured")
	}
}

func TestBlock11_ReplicaVecPageCacheMVCCAfterDemoteAndResetLSN(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, err := cm.CreateCollection("vec_mvcc_rep")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ps := col.(*PebbleStore)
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
		t.Fatalf("CreateIndexEx vector: %v", err)
	}
	if err := col.Insert("v1", mustMarshal(t, bson.M{"_id": "v1", "emb": []float64{1, 0, 0, 0}})); err != nil {
		t.Fatalf("Insert v1: %v", err)
	}

	// Simulate demoted primary / ResetLSNToBase(0) where nextSeq is well ahead of incoming replica LSN 1.
	eng.SetRole(RoleReplica)
	if err := eng.ResetLSNToBase(0); err != nil {
		t.Fatalf("ResetLSNToBase(0): %v", err)
	}
	eng.nextSeq.Store(50)

	staleSnap, _, err := eng.CaptureSnapshotAndStartSeq(ctx)
	if err != nil {
		t.Fatalf("CaptureSnapshotAndStartSeq: %v", err)
	}
	defer staleSnap.Close()
	staleReadSeq := eng.nextSeq.Load() // 50
	genBefore := eng.vecCache.GlobalWriteGen()

	// Apply a replica record at LSN=1 (far below nextSeq=50) touching an NSVector key.
	metaKey := encodeVecMetaKey(ps.colID, spec.ID)
	rawRec := EncodeReplRecord(ReplRecord{
		Term:          eng.Term(),
		LSN:           1,
		TimestampNano: time.Now().UTC().UnixNano(),
		Ops:           []ReplOp{{Kind: ReplOpSet, Key: metaKey, Value: []byte("new-meta-bytes-1234567890")}},
	})
	if _, err := eng.ApplyReplRecord(ctx, rawRec); err != nil {
		t.Fatalf("ApplyReplRecord: %v", err)
	}

	// nextSeq must have advanced monotonically strictly past staleReadSeq (50).
	if got := eng.nextSeq.Load(); got <= staleReadSeq {
		t.Fatalf("expected nextSeq > %d after ApplyReplRecord(LSN=1), got %d", staleReadSeq, got)
	}

	// A pre-apply snapshot with readSeq=50 must NOT be able to poison vecPageCache with stale bytes.
	view := ps.newVecSnapView(staleSnap, staleReadSeq, false, genBefore)
	if _, err := view.View(ctx, metaKey, func([]byte) error { return nil }); err != nil {
		t.Fatalf("stale view.View: %v", err)
	}
	if hit, _ := eng.vecCache.View(metaKey, staleReadSeq+100, func([]byte) error { return nil }); hit {
		t.Fatal("stale pre-apply snapshot poisoned vecPageCache after ApplyReplRecord")
	}
}

func TestBlock11_BuildingIndexAndRollupRollbackConsistency(t *testing.T) {
	ctx := context.Background()

	t.Run("IndexPhase1PostCommitHookErrorRollsBack", func(t *testing.T) {
		cm, _, _ := setupTestEngine(t, func(o *EngineOptions) { o.ReplicationEnabled = true })
		col, err := cm.CreateCollection("idx_p1")
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		eng := GetEngine()
		var hookCalls atomic.Int32
		eng.SetReplCommitHook(func(lsn uint64, recBytes []byte) error {
			if hookCalls.Add(1) == 1 {
				return errors.New("injected phase1 post-commit repl error")
			}
			return nil
		})
		if _, err := col.CreateIndexEx(ctx, IndexSpec{
			Name:   "idx_a",
			Fields: []IndexFieldSpec{{Field: "a", Direction: globalconst.SortAsc}},
		}); err == nil {
			t.Fatal("expected Phase 1 hook error")
		}
		eng.SetReplCommitHook(nil)
		if idxs := col.ListIndexes(); len(idxs) != 1 || idxs[0] != globalconst.ID {
			t.Fatalf("expected BUILDING index rolled back from RAM, got %v", idxs)
		}
		if err := cm.ReloadFromDisk(eng); err != nil {
			t.Fatalf("ReloadFromDisk: %v", err)
		}
		colAfter, _ := cm.GetCollectionIfExists("idx_p1")
		if idxs := colAfter.ListIndexes(); len(idxs) != 1 || idxs[0] != globalconst.ID {
			t.Fatalf("expected BUILDING index absent on disk after Phase 1 rollback, got %v", idxs)
		}
	})

	t.Run("IndexPhase3PreCommitFailureKeepsRAMConsistentOnRollbackFailure", func(t *testing.T) {
		cm, _, _ := setupTestEngine(t, func(o *EngineOptions) { o.ReplicationEnabled = true })
		col, err := cm.CreateCollection("idx_p3")
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		eng := GetEngine()
		var preCalls atomic.Int32
		eng.SetReplPreCommitHook(func() error {
			// Allow Phase 1 (call 1), fail Phase 3 (call 2) and rollback (call 3).
			if preCalls.Add(1) >= 2 {
				return errors.New("injected pre-commit failure")
			}
			return nil
		})
		if _, err := col.CreateIndexEx(ctx, IndexSpec{
			Name:   "idx_b",
			Fields: []IndexFieldSpec{{Field: "b", Direction: globalconst.SortAsc}},
		}); err == nil {
			t.Fatal("expected Phase 3 pre-commit error")
		}
		eng.SetReplPreCommitHook(nil)
		// Because tbRoll failed before local commit, RAM MUST still contain idx_b (matching Pebble catalog).
		ps := col.(*PebbleStore)
		ps.metaMu.RLock()
		foundInRAM := false
		for _, idx := range ps.indexes {
			if idx.Name == "idx_b" && idx.State == IndexStateBuilding {
				foundInRAM = true
			}
		}
		ps.metaMu.RUnlock()
		if !foundInRAM {
			t.Fatal("expected BUILDING index retained in RAM when rollback failed before local commit")
		}
	})

	t.Run("RollupPhase1PostCommitHookErrorRollsBack", func(t *testing.T) {
		cm, _, _ := setupTestEngine(t, func(o *EngineOptions) { o.ReplicationEnabled = true })
		col, err := cm.CreateCollection("rlp_p1")
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		eng := GetEngine()
		st, err := eng.Storage()
		if err != nil {
			t.Fatalf("Storage: %v", err)
		}
		catKey := storage.EncodeMetaKey(storage.MetaCatalog, []byte("rlp_p1"))
		var injected atomic.Bool
		eng.SetReplCommitHook(func(lsn uint64, recBytes []byte) error {
			raw, found, gErr := st.Get(context.Background(), catKey)
			if gErr != nil || !found {
				return nil
			}
			dec, dErr := storage.DecodeCheckedBytes(raw)
			if dErr != nil {
				return nil
			}
			var meta CollectionMeta
			if bson.Unmarshal(dec, &meta) != nil {
				return nil
			}
			for _, r := range meta.Rollups {
				if r.Name == "rlp_a" && r.State == RollupStateBuilding && injected.CompareAndSwap(false, true) {
					return errors.New("injected rollup phase1 post-commit repl error")
				}
			}
			return nil
		})
		if _, err := col.CreateRollup(ctx, RollupSpec{
			Name:    "rlp_a",
			GroupBy: []string{"region"},
			Metrics: []RollupMetricSpec{{Alias: "cnt", Func: "count", Field: "*"}},
		}); err == nil {
			t.Fatal("expected rollup Phase 1 hook error")
		}
		eng.SetReplCommitHook(nil)
		if !injected.Load() {
			t.Fatal("expected Phase 1 hook injection to trigger for rlp_a")
		}
		ps := col.(*PebbleStore)
		ps.metaMu.RLock()
		stillInRAM := len(ps.rollups)
		ps.metaMu.RUnlock()
		if stillInRAM != 0 {
			t.Fatalf("expected BUILDING rollup rolled back from RAM, got %d", stillInRAM)
		}
		if err := cm.ReloadFromDisk(eng); err != nil {
			t.Fatalf("ReloadFromDisk: %v", err)
		}
		colAfter, _ := cm.GetCollectionIfExists("rlp_p1")
		if rs := colAfter.ListRollups(); len(rs) != 0 {
			t.Fatalf("expected BUILDING rollup absent on disk, got %+v", rs)
		}
	})

	t.Run("RollupPhase3PreCommitFailureKeepsRAMConsistentOnRollbackFailure", func(t *testing.T) {
		cm, _, _ := setupTestEngine(t, func(o *EngineOptions) { o.ReplicationEnabled = true })
		col, err := cm.CreateCollection("rlp_p3")
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		// Pre-create support index so Phase 1 is the first replicated write inside CreateRollup.
		if _, err := col.CreateIndexEx(ctx, IndexSpec{
			Name:   "idx_region",
			Fields: []IndexFieldSpec{{Field: "region", Direction: globalconst.SortAsc}},
		}); err != nil {
			t.Fatalf("CreateIndexEx support: %v", err)
		}
		eng := GetEngine()
		st, err := eng.Storage()
		if err != nil {
			t.Fatalf("Storage: %v", err)
		}
		catKey := storage.EncodeMetaKey(storage.MetaCatalog, []byte("rlp_p3"))
		var injected atomic.Bool
		eng.SetReplPreCommitHook(func() error {
			// Check Pebble catalog (lock-free w.r.t. metaMu): only once rlp_b Phase 1 has committed
			// locally does rlp_b appear as BUILDING in Pebble, so Phase 3 AND rollback fail before local commit.
			raw, found, gErr := st.Get(context.Background(), catKey)
			if gErr != nil || !found {
				return nil
			}
			dec, dErr := storage.DecodeCheckedBytes(raw)
			if dErr != nil {
				return nil
			}
			var meta CollectionMeta
			if bson.Unmarshal(dec, &meta) != nil {
				return nil
			}
			for _, r := range meta.Rollups {
				if r.Name == "rlp_b" && r.State == RollupStateBuilding {
					injected.Store(true)
					return errors.New("injected rollup pre-commit failure")
				}
			}
			return nil
		})
		if _, err := col.CreateRollup(ctx, RollupSpec{
			Name:    "rlp_b",
			GroupBy: []string{"region"},
			Metrics: []RollupMetricSpec{{Alias: "cnt", Func: "count", Field: "*"}},
		}); err == nil {
			t.Fatal("expected rollup Phase 3 pre-commit error")
		}
		eng.SetReplPreCommitHook(nil)
		if !injected.Load() {
			t.Fatal("expected rollup Phase 3 pre-commit injection to arm on rlp_b")
		}
		ps := col.(*PebbleStore)
		ps.metaMu.RLock()
		foundInRAM := false
		for _, r := range ps.rollups {
			if r.Name == "rlp_b" && r.State == RollupStateBuilding {
				foundInRAM = true
			}
		}
		ps.metaMu.RUnlock()
		if !foundInRAM {
			t.Fatal("expected BUILDING rollup retained in RAM when rollback failed before local commit")
		}
	})

	t.Run("ReloadFromDiskRegistersSystemOnPostCommitReplError", func(t *testing.T) {
		dir := t.TempDir()
		opts := testEngineOptions(dir)
		opts.ReplicationEnabled = true
		if err := InitEngine(opts); err != nil {
			t.Fatalf("InitEngine: %v", err)
		}
		defer func() { _ = CloseEngine() }()

		eng := GetEngine()
		cm := NewCollectionManager()
		defer cm.StopTTLWorker()
		eng.SetReplCommitHook(func(lsn uint64, recBytes []byte) error {
			return errors.New("injected _system post-commit repl error")
		})

		err := cm.ReloadFromDisk(eng)
		if err == nil {
			t.Fatal("expected ReloadFromDisk to surface post-commit repl hook error")
		}
		sysCol, ok := cm.GetCollectionIfExists(globalconst.SystemCollectionName)
		if !ok || sysCol == nil {
			t.Fatal("expected _system registered in cm.collections even when post-commit repl hook errored")
		}
		if got := cm.CollectionNameByID(0); got != globalconst.SystemCollectionName {
			t.Fatalf("expected _system registered in cm.byID/historicalNames for colID=0, got %q", got)
		}
	})
}
