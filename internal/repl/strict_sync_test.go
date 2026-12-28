package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func initTestReplEngine(t *testing.T) *store.Engine {
	t.Helper()
	tmp := t.TempDir()
	p := storage.DefaultPebbleOptions(tmp)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:            tmp,
		CacheSizeBytes:     p.CacheSizeBytes,
		MemTableSizeBytes:  p.MemTableSizeBytes,
		MaxOpenFiles:       p.MaxOpenFiles,
		MinFreeDiskBytes:   0,
		MemoryProfile:      "low",
		Role:               store.RolePrimary,
		ReplicationEnabled: true,
	}); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	t.Cleanup(func() { _ = store.CloseEngine() })
	return store.GetEngine()
}

func TestStrictSyncQuorumFailClosedAndHotReload(t *testing.T) {
	eng := initTestReplEngine(t)
	mgr := NewManager("strict_sync", 300*time.Millisecond, "")
	defer mgr.Close()

	// Unarmed during boot allows writes to proceed without replicas.
	eng.SetReplPreCommitHook(mgr.PreCommitCheck)
	eng.SetReplCommitHook(mgr.OnCommitHook)

	tb, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch: %v", err)
	}
	if err := tb.Set([]byte("boot_k"), []byte("boot_v")); err != nil {
		t.Fatalf("boot Set: %v", err)
	}
	if err := tb.Commit(context.Background()); err != nil {
		t.Fatalf("unarmed strict_sync commit should succeed: %v", err)
	}

	// Arm strict_sync: 0 replicas -> PreCommitCheck fails closed BEFORE assigning LSN / writing Pebble.
	mgr.ArmStrictSync(true)
	lsnBefore := eng.LastLSN()
	tbFail, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch fail: %v", err)
	}
	if err := tbFail.Set([]byte("should_not_exist"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	err = tbFail.Commit(context.Background())
	if !errors.Is(err, store.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected ErrSyncQuorumUnavailable with 0 replicas, got %v", err)
	}
	if eng.LastLSN() != lsnBefore {
		t.Fatalf("LSN advanced on fail-closed reject: before=%d after=%d", lsnBefore, eng.LastLSN())
	}
	st, _ := eng.Storage()
	if _, found, _ := st.Get(context.Background(), []byte("should_not_exist")); found {
		t.Fatalf("rejected strict_sync write leaked into storage!")
	}

	// Verify status snapshot reports quorum_healthy = false.
	snap := mgr.StatusSnapshot()
	if snap.SyncMode != "strict_sync" || snap.QuorumHealthy || snap.ConnectedCount != 0 {
		t.Fatalf("unexpected status snapshot: %+v", snap)
	}

	// Connect 1 mock replica session that ACKs every heartbeat and record.
	now := time.Now().UTC().UnixNano()
	r1 := &replicaSession{
		id:          "rep-1",
		remoteAddr:  "127.0.0.1:40001",
		connectedAt: time.Now().UTC(),
		notifyCh:    make(chan struct{}, 1),
	}
	r1.appliedLSN.Store(lsnBefore)
	r1.lastAckAt.Store(now)
	mgr.mu.Lock()
	mgr.replicas["rep-1"] = r1
	mgr.mu.Unlock()

	// Raising min_sync_replicas to 2 in hot-reload fails closed with only 1 replica.
	if err := mgr.SetReplPolicy("strict_sync", 2, 200*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy(2): %v", err)
	}
	if err := mgr.PreCommitCheck(); !errors.Is(err, store.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected quorum error for min_sync=2 with 1 replica, got %v", err)
	}
	if mgr.StatusSnapshot().QuorumHealthy {
		t.Fatalf("expected quorum_healthy=false when connected=1 min_sync=2")
	}

	// Dropping back to min_sync=1 allows commit to succeed once replica ACKs target LSN.
	if err := mgr.SetReplPolicy("strict_sync", 1, 500*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy(1): %v", err)
	}
	doneAck := make(chan struct{})
	go func() {
		defer close(doneAck)
		select {
		case <-r1.notifyCh:
			r1.appliedLSN.Store(lsnBefore + 1)
			r1.lastAckAt.Store(time.Now().UTC().UnixNano())
			mgr.mu.Lock()
			mgr.ackCond.Broadcast()
			mgr.mu.Unlock()
		case <-time.After(1 * time.Second):
		}
	}()
	tbOK, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch ok: %v", err)
	}
	_ = tbOK.Set([]byte("quorum_ok"), []byte("yes"))
	if err := tbOK.Commit(context.Background()); err != nil {
		t.Fatalf("strict_sync commit with healthy quorum failed: %v", err)
	}
	<-doneAck

	snapOK := mgr.StatusSnapshot()
	if !snapOK.QuorumHealthy || snapOK.InSyncCount != 1 || len(snapOK.Replicas) != 1 || snapOK.Replicas[0].LagLSN != 0 {
		t.Fatalf("unexpected healthy snapshot: %+v", snapOK)
	}

	// Simulate replica stalling (no ACK for commit) -> post-commit returns ErrSyncQuorumUnavailable (NOT swallowed).
	if err := mgr.SetReplPolicy("strict_sync", 1, 120*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy timeout: %v", err)
	}
	tbStall, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch stall: %v", err)
	}
	_ = tbStall.Set([]byte("stall_k"), []byte("v"))
	if err := tbStall.Commit(context.Background()); !errors.Is(err, store.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected timeout ErrSyncQuorumUnavailable on stalled replica, got %v", err)
	}

	// Verify lag_lsn and lag_ms are positive for the stalled replica.
	snapLag := mgr.StatusSnapshot()
	if snapLag.MaxLagLSN == 0 || snapLag.Replicas[0].LagLSN == 0 {
		t.Fatalf("expected positive lag_lsn for stalled replica, got %+v", snapLag)
	}

	// Switching hot back to async succeeds immediately without waiting for replica ACK.
	if err := mgr.SetReplPolicy("async", 1, 500*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy async: %v", err)
	}
	tbAsync, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch async: %v", err)
	}
	_ = tbAsync.Set([]byte("async_k"), []byte("v"))
	if err := tbAsync.Commit(context.Background()); err != nil {
		t.Fatalf("async commit after hot-reload failed: %v", err)
	}
}

func TestReplicaPolicyValidationAndSelfLag(t *testing.T) {
	mgr := NewManager("async", time.Second, "")
	defer mgr.Close()

	if err := mgr.SetReplPolicy("bogus", 1, time.Second); err == nil {
		t.Fatalf("expected invalid sync_mode error")
	}
	if err := mgr.SetReplPolicy("strict_sync", 0, time.Second); err == nil {
		t.Fatalf("expected invalid min_sync_replicas error")
	}

	rc := NewReplicaClient(ReplicaClientConfig{ReplicaID: "r-lag"}, nil)
	rc.appliedLSN.Store(10)
	rc.primaryLSN.Store(15)
	rc.lastHeartbeatAt.Store(time.Now().Add(-50 * time.Millisecond).UTC().UnixNano())
	prim, app, lagLSN, lagMs := rc.ReplicaSelfLag()
	if prim != 15 || app != 10 || lagLSN != 5 || lagMs <= 0 {
		t.Fatalf("unexpected self lag: prim=%d app=%d lagLSN=%d lagMs=%v", prim, app, lagLSN, lagMs)
	}
}

func TestConcurrentReplPolicyAndStreamUnregisterSafety(t *testing.T) {
	eng := initTestReplEngine(t)
	mgr := NewManager("async", 200*time.Millisecond, "")
	defer mgr.Close()
	mgr.ArmStrictSync(true)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			mode := "async"
			if i%2 == 0 {
				mode = "semi_sync"
			}
			_ = mgr.SetReplPolicy(mode, 1, 150*time.Millisecond)
			_ = mgr.StatusSnapshot()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_ = mgr.PreCommitCheck()
			_ = mgr.GetReplPolicy()
		}
	}()
	wg.Wait()

	// Ensure stale session close never deletes a newer session with the same replicaID.
	c1, c2 := net.Pipe()
	defer c2.Close()
	var buf bytes.Buffer
	var hb [9]byte
	hb[0] = protocol.ReplAckApplied
	binary.LittleEndian.PutUint64(hb[1:9], eng.LastLSN())
	_, _ = buf.Write(hb[:])

	sErr := make(chan error, 1)
	go func() {
		sErr <- mgr.ServeReplStream(c1, eng.LastLSN(), "dup-id")
	}()
	time.Sleep(40 * time.Millisecond)
	newer := &replicaSession{id: "dup-id", notifyCh: make(chan struct{}, 1)}
	mgr.mu.Lock()
	mgr.replicas["dup-id"] = newer
	mgr.mu.Unlock()
	_ = c2.Close()
	<-sErr
	mgr.mu.Lock()
	got := mgr.replicas["dup-id"]
	mgr.mu.Unlock()
	if got != newer {
		t.Fatalf("stale disconnect removed newer replica session with same id!")
	}
}
