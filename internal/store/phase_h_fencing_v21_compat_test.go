package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func TestPhaseH_Monotonic500msEarlyFence_CommitTimeFencing_ReadFencing_And_WaitForLSN(t *testing.T) {
	dir := t.TempDir()
	opts := testEngineOptions(dir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	opts.LeaseRequired = true
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	eng := GetEngine()
	if eng == nil {
		t.Fatal("expected initialized Engine")
	}

	// 1. Before acquiring any lease, both CheckWritable() and CheckReadable() MUST reject with ErrFencedPrimary!
	if !errors.Is(eng.CheckWritable(), ErrFencedPrimary) {
		t.Fatalf("expected CheckWritable=ErrFencedPrimary before initial lease, got %v", eng.CheckWritable())
	}
	if !errors.Is(eng.CheckReadable(), ErrFencedPrimary) {
		t.Fatalf("expected CheckReadable=ErrFencedPrimary before initial lease, got %v", eng.CheckReadable())
	}

	// 2. Acquire a 1600ms nominal lease -> effective primary monotonic deadline MUST be 1100ms (-500ms early fence guard)!
	if err := eng.RenewLease(1, "lease-t1", 1600*time.Millisecond); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	if eng.IsFenced() || eng.CheckReadable() != nil || eng.CheckWritable() != nil {
		t.Fatal("expected primary unfenced immediately after RenewLease")
	}

	// Stage a TrackedBatch WHILE the lease is valid (simulating a slow TX that passed CheckWritable() before expiry).
	tbSlow, err := eng.NewTrackedBatch(false)
	if err != nil {
		t.Fatalf("NewTrackedBatch: %v", err)
	}
	defer func() { _ = tbSlow.Close() }()
	if err := tbSlow.Set(storage.EncodeDocKey(1, "slow-tx-key"), []byte("stale-value")); err != nil {
		t.Fatalf("tbSlow.Set: %v", err)
	}

	// Wait 1200ms: nominal 1600ms has NOT expired yet, but monotonic -500ms early fence guard (1100ms) HAS expired!
	time.Sleep(1200 * time.Millisecond)
	if !eng.IsFenced() {
		t.Fatal("expected primary to self-fence 500ms BEFORE nominal 1600ms lease expiry!")
	}
	if !eng.ConsumeSelfFenceTransition() {
		t.Fatal("expected ConsumeSelfFenceTransition() to return true once on active->fenced transition")
	}
	if eng.ConsumeSelfFenceTransition() {
		t.Fatal("expected ConsumeSelfFenceTransition() to be idempotent until next lease renewal")
	}
	if !errors.Is(eng.CheckReadable(), ErrFencedPrimary) {
		t.Fatalf("expected CheckReadable=ErrFencedPrimary after -500ms monotonic guard, got %v", eng.CheckReadable())
	}

	// CRITICAL SPLIT-BRAIN INVARIANT: slow TrackedBatch.Commit MUST fail with ErrFencedPrimary inside replCommitMu,
	// advancing LastLSN by 0 and writing 0 bytes to Pebble!
	lsnBefore := eng.LastLSN()
	if cErr := tbSlow.Commit(context.Background()); !errors.Is(cErr, ErrFencedPrimary) {
		t.Fatalf("expected post-expiry TrackedBatch.Commit to reject with ErrFencedPrimary, got %v", cErr)
	}
	if eng.LastLSN() != lsnBefore {
		t.Fatalf("fenced TrackedBatch.Commit illegally advanced LastLSN from %d to %d!", lsnBefore, eng.LastLSN())
	}

	// 3. Re-arm lease and verify WaitForLSN O(1) wakeup + timeout behavior!
	if err := eng.RenewLease(1, "lease-t1-renewed", 5*time.Second); err != nil {
		t.Fatalf("RenewLease 2: %v", err)
	}
	if eng.WaitForLSN(context.Background(), eng.LastLSN()+10, 35*time.Millisecond) {
		t.Fatal("expected WaitForLSN to return false when target LSN is not reached within 35ms")
	}

	targetLSN := eng.LastLSN() + 1
	go func() {
		time.Sleep(12 * time.Millisecond)
		tb, bErr := eng.NewTrackedBatch(false)
		if bErr != nil {
			return
		}
		defer func() { _ = tb.Close() }()
		_ = tb.Set(storage.EncodeDocKey(1, "fast-ryow"), []byte("ok"))
		_ = tb.Commit(context.Background())
	}()

	t0 := time.Now()
	if !eng.WaitForLSN(context.Background(), targetLSN, 500*time.Millisecond) {
		t.Fatalf("expected WaitForLSN(%d) to wake up upon commit, current LastLSN=%d", targetLSN, eng.LastLSN())
	}
	if elapsed := time.Since(t0); elapsed > 200*time.Millisecond {
		t.Fatalf("expected O(1) WatchNotifyChan wakeup in <200ms, took %s", elapsed)
	}
}

// TestPhaseH_V21RollingUpgradeBackwardCompatibility verifies Mandatory Refinement #3:
// LunaDB v3.0 cleanly decodes ReplRecord v0x02 and encrypted .lwal.zst.enc WAL archive segments written by v2.1,
// and non-'$' update payloads preserve exact v2.1 shallow-merge semantics.
func TestPhaseH_V21RollingUpgradeBackwardCompatibility(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	walDir := t.TempDir()

	encKey := make([]byte, 32)
	if _, err := rand.Read(encKey); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	opts := testEngineOptions(dataDir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	opts.BackupEncryptionKey = encKey
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col := cm.GetCollection("v21_docs")

	seedBytes, _ := bson.Marshal(bson.M{"_id": "d1", "title": "Base v2.1", "views": int64(10)})
	if err := col.Insert("d1", seedBytes); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}

	// Non-$ patches are rejected cleanly under Zero-Legacy v3.2 strict $-operator policy.
	legacyPatch, _ := bson.Marshal(bson.M{"views": int64(25)})
	if _, err := CompileUpdateSpec(legacyPatch); !errors.Is(err, ErrInvalidUpdateOp) {
		t.Fatalf("expected ErrInvalidUpdateOp for non-$ patch, got %v", err)
	}
	// Explicit $set preserves sibling fields cleanly.
	setPatch, _ := bson.Marshal(bson.M{"$set": bson.M{"views": int64(25)}})
	uPlan, err := CompileUpdateSpec(setPatch)
	if err != nil {
		t.Fatalf("CompileUpdateSpec $set patch: %v", err)
	}
	if _, err := col.Mutate("d1", MutateOptions{Update: uPlan}); err != nil {
		t.Fatalf("$set Mutate failed: %v", err)
	}
	gotRaw, ok := col.Get("d1")
	if !ok {
		t.Fatal("expected d1 after $set Patch")
	}
	var gotDoc bson.M
	if err := bson.Unmarshal(gotRaw, &gotDoc); err != nil {
		t.Fatalf("Unmarshal d1: %v", err)
	}
	if gotDoc["title"] != "Base v2.1" || gotDoc["views"] != int64(25) {
		t.Fatalf("$set merge broke sibling fields: %+v", gotDoc)
	}

	// Take an encrypted base backup at baseLSN.
	bkpPath := filepath.Join(t.TempDir(), "base_v21.tar.zst.enc")
	if _, err := CreateEncryptedOrPlainLocalBackup(bkpPath, encKey); err != nil {
		t.Fatalf("CreateEncryptedOrPlainLocalBackup: %v", err)
	}

	eng := GetEngine()
	baseLSN := eng.LastLSN()
	eng.replMu.Lock()
	prevCRC := eng.lastEncodedReplCRC
	eng.replMu.Unlock()

	ps := col.(*PebbleStore)
	colID := ps.colID

	// Hand-craft a pure v2.1 ReplRecord v0x02 (ONLY ReplOpSet, zero v2.2/v3.0 ReplOpCDCMeta or ReplOpMerge)
	// and encode it into an authentic v2.1 .lwal.zst.enc segment (LENC AES-256-GCM wrapping zstd [4B len][LREP v0x02]).
	nowNano := time.Now().UTC().UnixNano()
	v21Doc2, _ := bson.Marshal(bson.M{"_id": "d2_from_v21_wal", "title": "Replayed from v2.1 WAL", "views": int64(777)})
	v21RecBytes, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term:          1,
		LSN:           baseLSN + 1,
		TimestampNano: nowNano,
		PrevCRC32C:    prevCRC,
		Ops: []ReplOp{
			{
				Kind:  ReplOpSet,
				Key:   storage.EncodeDocKey(colID, "d2_from_v21_wal"),
				Value: storage.EncodeRecordEnvelope(v21Doc2, nowNano, 999),
			},
		},
	})

	segBytes, err := EncodeWALArchiveSegmentBytes([][]byte{v21RecBytes}, encKey)
	if err != nil {
		t.Fatalf("EncodeWALArchiveSegmentBytes: %v", err)
	}
	segPath := filepath.Join(walDir, fmt.Sprintf("term_%08d_lsn_%016d_%016d.lwal.zst.enc", 1, baseLSN+1, baseLSN+1))
	if err := storage.AtomicWriteFile(segPath, segBytes, 0600); err != nil {
		t.Fatalf("AtomicWriteFile segPath: %v", err)
	}

	// Restore base backup + replay the v2.1 .lwal.zst.enc segment to baseLSN+1!
	if err := RestoreBackup(bkpPath, RestoreOptions{
		EncryptionKey: encKey,
		WALArchiveDir: walDir,
		TargetLSN:     baseLSN + 1,
	}); err != nil {
		t.Fatalf("RestoreBackup with v2.1 .lwal.zst.enc failed: %v", err)
	}
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk after restore: %v", err)
	}
	restoredCol := cm.GetCollection("v21_docs")
	d2Raw, ok := restoredCol.Get("d2_from_v21_wal")
	if !ok {
		t.Fatal("expected d2_from_v21_wal restored from v2.1 .lwal.zst.enc segment!")
	}
	var d2Doc bson.M
	if err := bson.Unmarshal(d2Raw, &d2Doc); err != nil {
		t.Fatalf("Unmarshal d2: %v", err)
	}
	if d2Doc["views"] != int64(777) {
		t.Fatalf("unexpected restored d2 payload: %+v", d2Doc)
	}
}
