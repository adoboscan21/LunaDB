package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func initTestPrimaryForReplAudit(t *testing.T, archiveDir string, replicaWALArchive bool) (*store.Engine, *store.CollectionManager) {
	t.Helper()
	dir := t.TempDir()
	if err := store.InitEngine(store.EngineOptions{
		DataDir:            dir,
		CacheSizeBytes:     8 << 20,
		MemTableSizeBytes:  4 << 20,
		MinFreeDiskBytes:   0,
		Role:               store.RolePrimary,
		ReplicationEnabled: true,
		ReplicaWALArchive:  replicaWALArchive,
		WALArchiveDir:      archiveDir,
	}); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	t.Cleanup(func() { _ = store.CloseEngine() })
	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	return store.GetEngine(), cm
}

func TestPreCloud_P0_3_EphemeralSnapshotDoesNotAdvanceVerifiedBackupLSN(t *testing.T) {
	eng, cm := initTestPrimaryForReplAudit(t, "", false)
	col, err := cm.CreateCollection("items")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	doc, _ := bson.Marshal(bson.M{"_id": "d1", "v": 42})
	if err := col.Set("d1", doc); err != nil {
		t.Fatalf("Set: %v", err)
	}

	if got := eng.LatestVerifiedBackupLSN(); got != 0 {
		t.Fatalf("expected initial LatestVerifiedBackupLSN=0, got %d", got)
	}

	var buf bytes.Buffer
	m := NewManager("async", time.Second, "")
	defer m.Close()
	snapLSN, err := sendSnapshotFrame(&buf, eng, &m.snapshotMaxMBps, m.quit, nil)
	if err != nil {
		t.Fatalf("sendSnapshotFrame: %v", err)
	}
	if snapLSN == 0 {
		t.Fatalf("expected snapLSN > 0")
	}
	if got := eng.LatestVerifiedBackupLSN(); got != 0 {
		t.Fatalf("ephemeral snapshot polluted LatestVerifiedBackupLSN: got %d, want 0", got)
	}

	// Real durable backup MUST advance LatestVerifiedBackupLSN.
	realBackup := filepath.Join(t.TempDir(), "real.tar.zst")
	manifest, err := store.CreateBackup(realBackup)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got := eng.LatestVerifiedBackupLSN(); got != manifest.BaseLSN {
		t.Fatalf("real CreateBackup did not advance LatestVerifiedBackupLSN: got %d, want %d", got, manifest.BaseLSN)
	}
}

func TestPreCloud_P0_2_RestoreBackupPreservesReplicaWALArchive(t *testing.T) {
	eng, cm := initTestPrimaryForReplAudit(t, "", true)
	if !eng.ReplicaWALArchive() {
		t.Fatalf("expected ReplicaWALArchive=true after InitEngine")
	}
	col, err := cm.CreateCollection("orders")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	doc, _ := bson.Marshal(bson.M{"_id": "o1", "amount": 100})
	if err := col.Set("o1", doc); err != nil {
		t.Fatalf("Set: %v", err)
	}

	bkp := filepath.Join(t.TempDir(), "snap.tar.zst")
	if _, err := store.CreateEphemeralSnapshotBackup(bkp); err != nil {
		t.Fatalf("CreateEphemeralSnapshotBackup: %v", err)
	}
	if err := store.RestoreBackup(bkp, store.RestoreOptions{}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	newEng := store.GetEngine()
	if newEng == nil {
		t.Fatalf("engine nil after RestoreBackup")
	}
	if !newEng.ReplicaWALArchive() {
		t.Fatalf("RestoreBackupFromReader reset ReplicaWALArchive to false!")
	}
}

func TestPreCloud_P1_3_BootstrappingReplicaDoesNotPinNSReplPrune(t *testing.T) {
	archDir := t.TempDir()
	eng, cm := initTestPrimaryForReplAudit(t, archDir, false)
	col, err := cm.CreateCollection("events")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	m := NewManager("async", time.Second, archDir)
	defer m.Close()
	m.SetHotWindowPolicy(2, 64<<20)

	// Register a replica stuck in bootstrapping with appliedLSN=0.
	bootSess := &replicaSession{id: "boot-rep"}
	bootSess.appliedLSN.Store(0)
	bootSess.bootstrapping.Store(true)
	m.mu.Lock()
	m.replicas["boot-rep"] = bootSess
	m.mu.Unlock()

	for i := 0; i < 12; i++ {
		id := string(rune('a' + i))
		doc, _ := bson.Marshal(bson.M{"_id": id, "n": i})
		if err := col.Set(id, doc); err != nil {
			t.Fatalf("Set %s: %v", id, err)
		}
	}

	m.ArchiveOnce()

	firstLSN, hasAny := firstAvailableReplLSN(eng)
	if !hasAny {
		t.Fatalf("expected hot window records in NSRepl")
	}
	if firstLSN <= 1 {
		t.Fatalf("bootstrapping replica pinned safePruneLSN=0; firstAvailableReplLSN stayed at %d", firstLSN)
	}
}

func TestPreCloud_P1_4_StreamPendingReplRecordsDetectsHotGap(t *testing.T) {
	eng, cm := initTestPrimaryForReplAudit(t, "", false)
	col, err := cm.CreateCollection("logs")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 5; i++ {
		id := string(rune('a' + i))
		doc, _ := bson.Marshal(bson.M{"_id": id, "i": i})
		if err := col.Set(id, doc); err != nil {
			t.Fatalf("Set %s: %v", id, err)
		}
	}
	st, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	b := st.NewBatch(false)
	_ = b.Delete(storage.EncodeReplKey(2))
	_ = b.Commit(context.Background(), storage.SyncNoSync)
	_ = b.Close()

	var buf bytes.Buffer
	_, _, sErr := streamPendingReplRecords(&buf, eng, 1)
	if !errors.Is(sErr, errReplHotGap) {
		t.Fatalf("expected errReplHotGap when LSN 2 missing, got %v", sErr)
	}
}

func TestPreCloud_P1_5_ArchivedLSNPersistenceAndResetAndTermSort(t *testing.T) {
	archDir := t.TempDir()
	eng, cm := initTestPrimaryForReplAudit(t, archDir, false)
	col, err := cm.CreateCollection("metrics")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 5; i++ {
		id := string(rune('a' + i))
		doc, _ := bson.Marshal(bson.M{"_id": id, "i": i})
		if err := col.Set(id, doc); err != nil {
			t.Fatalf("Set %s: %v", id, err)
		}
	}

	m1 := NewManager("async", time.Second, archDir)
	m1.ArchiveOnce()
	wantLSN := eng.LastLSN()
	if m1.archivedLSN.Load() != wantLSN {
		t.Fatalf("expected archivedLSN=%d, got %d", wantLSN, m1.archivedLSN.Load())
	}
	m1.Close()

	// Fresh Manager instance MUST reload persisted MetaRepl/archived_lsn.
	m2 := NewManager("async", time.Second, archDir)
	m2.ArchiveOnce()
	if m2.archivedLSN.Load() != wantLSN {
		t.Fatalf("restarted Manager failed to reload archived_lsn: got %d, want %d", m2.archivedLSN.Load(), wantLSN)
	}

	// ResetArchivedLSN MUST move watermark back (e.g., after snapshot resync to lower BaseLSN).
	m2.ResetArchivedLSN(2)
	if m2.archivedLSN.Load() != 2 {
		t.Fatalf("ResetArchivedLSN(2) failed: got %d", m2.archivedLSN.Load())
	}
	m2.Close()

	// Term-aware segment deduplication: term_00000002 must beat term_00000001 on identical LSN bounds.
	segDir := t.TempDir()
	oldName := "term_00000001_lsn_0000000000000001_0000000000000005.lwal.zst"
	newName := "term_00000002_lsn_0000000000000001_0000000000000005.lwal.zst"
	_ = os.WriteFile(filepath.Join(segDir, oldName), []byte("old"), 0640)
	_ = os.WriteFile(filepath.Join(segDir, newName), []byte("new"), 0640)
	segs := listWALArchiveSegs(segDir)
	if len(segs) != 1 || segs[0].name != newName {
		t.Fatalf("expected single deduped segment %q, got %+v", newName, segs)
	}
}

func TestPreCloud_P0_1_PacedReaderBurstClampAndAckCancel(t *testing.T) {
	// Ensure pacedReader aborts immediately when session cancel channel closes (replica disconnect).
	cancelCh := make(chan struct{})
	var rate atomic.Int64
	rate.Store(1) // 1 MiB/s
	data := bytes.Repeat([]byte("x"), 256*1024)
	pr := &pacedReader{
		r:               bytes.NewReader(data),
		snapshotMaxMBps: &rate,
		cancel:          cancelCh,
		start:           time.Now().Add(-10 * time.Second), // Simulated 10s WAN stall
	}
	chunk := make([]byte, 64*1024)
	if _, err := pr.Read(chunk); err != nil {
		t.Fatalf("first Read failed: %v", err)
	}
	// After stall clamp, elapsed time must have been reset (within ~2s, not 10s).
	if time.Since(pr.start) > 2*time.Second {
		t.Fatalf("pacedReader did not clamp stall burst credit: start elapsed=%v", time.Since(pr.start))
	}
	close(cancelCh)
	_, err := pr.Read(chunk)
	if err == nil {
		t.Fatalf("expected pacedReader to abort on closed cancel channel")
	}

	// Smoke-check replAck frame helper usage compiles cleanly.
	var hdr [9]byte
	hdr[0] = protocol.ReplAckApplied
	binary.LittleEndian.PutUint64(hdr[1:9], 1)
	c1, c2 := net.Pipe()
	_ = c1.Close()
	_ = c2.Close()
}

func TestPreCloud_P0_1_AckDeadlineTransitionDoesNotAbortSlowRestore(t *testing.T) {
	// Phase 1: snapshot bytes still streaming (wasTxDone=false) -> short 15s deadline, MUST retry on timeout
	// even if snapshotTransferDone flips to true while ReadFull is blocked.
	to1, retry1 := ackReadWindow(true, false)
	if to1 != replReadTimeout || !retry1 {
		t.Fatalf("expected (replReadTimeout=%v, retry=true) during snapshot transfer, got (%v, %v)", replReadTimeout, to1, retry1)
	}
	// Phase 2: next loop iteration observes wasTxDone=true -> arms full 10m restore deadline, aborts only if that expires.
	to2, retry2 := ackReadWindow(true, true)
	if to2 != replSnapshotBootstrapTimeout || retry2 {
		t.Fatalf("expected (replSnapshotBootstrapTimeout=%v, retry=false) post-transfer, got (%v, %v)", replSnapshotBootstrapTimeout, to2, retry2)
	}
	// Normal streaming (boot=false): never retries on timeout.
	to3, retry3 := ackReadWindow(false, false)
	if to3 != replReadTimeout || retry3 {
		t.Fatalf("expected (replReadTimeout=%v, retry=false) in live streaming, got (%v, %v)", replReadTimeout, to3, retry3)
	}
}
