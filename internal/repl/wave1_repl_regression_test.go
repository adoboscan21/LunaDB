package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func TestServeReplStreamForceSnapshotStaysBootstrappingUntilRealACK(t *testing.T) {
	eng := initTestReplEngine(t)
	mgr := NewManager("strict_sync", 500*time.Millisecond, "")
	defer mgr.Close()
	mgr.ArmStrictSync(true)

	tb, err := eng.NewTrackedBatch(true)
	if err != nil {
		t.Fatalf("NewTrackedBatch: %v", err)
	}
	if err := tb.Set([]byte("seed"), []byte("val")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := tb.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	streamErr := make(chan error, 1)
	go func() {
		streamErr <- mgr.ServeReplStream(serverConn, protocol.ReplForceSnapshotLSN, "snap-rep")
	}()

	// Read snapshot frame completely WITHOUT sending an ACK yet.
	_ = clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var ft [1]byte
	if _, err := io.ReadFull(clientConn, ft[:]); err != nil {
		t.Fatalf("read frame type: %v", err)
	}
	if ft[0] != protocol.ReplFrameSnapshot {
		t.Fatalf("expected ReplFrameSnapshot, got 0x%02x", ft[0])
	}
	var hdr [16]byte
	if _, err := io.ReadFull(clientConn, hdr[:]); err != nil {
		t.Fatalf("read snapshot header: %v", err)
	}
	snapLSN := binary.LittleEndian.Uint64(hdr[0:8])
	snapSize := int64(binary.LittleEndian.Uint64(hdr[8:16]))
	if snapLSN == 0 {
		t.Fatalf("expected snapLSN > 0")
	}
	if _, err := io.CopyN(io.Discard, clientConn, snapSize); err != nil {
		t.Fatalf("drain snapshot archive: %v", err)
	}

	// Verify session remains bootstrapping with appliedLSN=0 and lastAckAt=0 before real ACK.
	checkBootstrapping := func(label string) {
		mgr.mu.Lock()
		sess := mgr.replicas["snap-rep"]
		mgr.mu.Unlock()
		if sess == nil {
			t.Fatalf("%s: expected replica session to be registered", label)
		}
		if !sess.bootstrapping.Load() {
			t.Fatalf("%s: expected bootstrapping=true before real ACK", label)
		}
		if got := sess.appliedLSN.Load(); got != 0 {
			t.Fatalf("%s: expected appliedLSN=0 before real ACK, got %d", label, got)
		}
		if got := sess.lastAckAt.Load(); got != 0 {
			t.Fatalf("%s: expected lastAckAt=0 before real ACK, got %d", label, got)
		}
		snap := mgr.StatusSnapshot()
		if snap.InSyncCount != 0 || snap.QuorumHealthy {
			t.Fatalf("%s: bootstrapping replica must not count as in-sync: %+v", label, snap)
		}
	}
	checkBootstrapping("after snapshot send")

	// Sending a stale ACK < snapLSN must keep bootstrapping=true, appliedLSN=0, lastAckAt=0.
	var ack [9]byte
	ack[0] = protocol.ReplAckApplied
	binary.LittleEndian.PutUint64(ack[1:9], snapLSN-1)
	if _, err := clientConn.Write(ack[:]); err != nil {
		t.Fatalf("write stale ACK: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	checkBootstrapping("after stale ACK < snapLSN")

	// Real ACK >= snapLSN clears bootstrapping and marks replica in-sync.
	binary.LittleEndian.PutUint64(ack[1:9], snapLSN)
	if _, err := clientConn.Write(ack[:]); err != nil {
		t.Fatalf("write real ACK: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.StatusSnapshot()
		if len(snap.Replicas) == 1 && !snap.Replicas[0].Bootstrapping && snap.Replicas[0].AppliedLSN == snapLSN && snap.Replicas[0].InSync {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap := mgr.StatusSnapshot()
	if len(snap.Replicas) != 1 || snap.Replicas[0].Bootstrapping || snap.Replicas[0].AppliedLSN != snapLSN || !snap.Replicas[0].InSync {
		t.Fatalf("expected replica in-sync at snapLSN=%d after real ACK, got %+v", snapLSN, snap)
	}

	_ = clientConn.Close()
	select {
	case err := <-streamErr:
		if err != nil {
			t.Fatalf("ServeReplStream returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("ServeReplStream did not exit after client close")
	}
}

func TestOnCommitHookIgnoresIneligibleAndBootstrappingReplicas(t *testing.T) {
	mgr := NewManager("strict_sync", 150*time.Millisecond, "")
	defer mgr.Close()
	mgr.ArmStrictSync(true)

	now := time.Now().UTC().UnixNano()
	bootRep := &replicaSession{id: "boot", notifyCh: make(chan struct{}, 1)}
	bootRep.bootstrapping.Store(true)
	bootRep.appliedLSN.Store(999)
	bootRep.lastAckAt.Store(now)

	staleRep := &replicaSession{id: "stale", notifyCh: make(chan struct{}, 1)}
	staleRep.appliedLSN.Store(999)
	staleRep.lastAckAt.Store(time.Now().UTC().Add(-60 * time.Second).UnixNano())

	healthyRep := &replicaSession{id: "healthy", notifyCh: make(chan struct{}, 1)}
	healthyRep.appliedLSN.Store(9)
	healthyRep.lastAckAt.Store(now)

	mgr.mu.Lock()
	mgr.replicas["boot"] = bootRep
	mgr.replicas["stale"] = staleRep
	mgr.replicas["healthy"] = healthyRep
	mgr.mu.Unlock()

	// With min_sync_replicas=2, only 1 replica is eligible -> must fail with ErrSyncQuorumUnavailable
	// even though bootRep and staleRep both report appliedLSN=999.
	if err := mgr.SetReplPolicy("strict_sync", 2, 150*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy(2): %v", err)
	}
	if err := mgr.OnCommitHook(10, nil); !errors.Is(err, store.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected ErrSyncQuorumUnavailable, got %v", err)
	}

	// With min_sync_replicas=1, healthyRep has only appliedLSN=9 -> must time out (not count boot/stale!).
	if err := mgr.SetReplPolicy("strict_sync", 1, 100*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy(1): %v", err)
	}
	if err := mgr.OnCommitHook(10, nil); !errors.Is(err, store.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected timeout ErrSyncQuorumUnavailable because healthyRep<10, got %v", err)
	}
}

func TestOnCommitHookHotReloadMidWait(t *testing.T) {
	now := time.Now().UTC().UnixNano()

	t.Run("strict_sync_to_async", func(t *testing.T) {
		mgr := NewManager("strict_sync", 5*time.Second, "")
		defer mgr.Close()
		mgr.ArmStrictSync(true)

		r1 := &replicaSession{id: "r1", notifyCh: make(chan struct{}, 1)}
		r1.appliedLSN.Store(0)
		r1.lastAckAt.Store(now)
		mgr.mu.Lock()
		mgr.replicas["r1"] = r1
		mgr.mu.Unlock()

		done := make(chan error, 1)
		go func() { done <- mgr.OnCommitHook(5, nil) }()
		time.Sleep(40 * time.Millisecond)
		if err := mgr.SetReplPolicy("async", 1, 5*time.Second); err != nil {
			t.Fatalf("SetReplPolicy async: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("expected nil after downgrade to async, got %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("OnCommitHook did not wake after downgrade to async")
		}
	})

	t.Run("lower_min_sync_replicas", func(t *testing.T) {
		mgr := NewManager("strict_sync", 5*time.Second, "")
		defer mgr.Close()
		mgr.ArmStrictSync(true)
		_ = mgr.SetReplPolicy("strict_sync", 2, 5*time.Second)

		r1 := &replicaSession{id: "r1", notifyCh: make(chan struct{}, 1)}
		r1.appliedLSN.Store(5)
		r1.lastAckAt.Store(now)
		r2 := &replicaSession{id: "r2", notifyCh: make(chan struct{}, 1)}
		r2.appliedLSN.Store(4)
		r2.lastAckAt.Store(now)
		mgr.mu.Lock()
		mgr.replicas["r1"] = r1
		mgr.replicas["r2"] = r2
		mgr.mu.Unlock()

		done := make(chan error, 1)
		go func() { done <- mgr.OnCommitHook(5, nil) }()
		time.Sleep(40 * time.Millisecond)
		if err := mgr.SetReplPolicy("strict_sync", 1, 5*time.Second); err != nil {
			t.Fatalf("SetReplPolicy(1): %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("expected nil after lowering min_sync_replicas to 1, got %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("OnCommitHook did not wake after lowering min_sync_replicas")
		}
	})

	t.Run("shorten_sync_timeout", func(t *testing.T) {
		mgr := NewManager("strict_sync", 5*time.Second, "")
		defer mgr.Close()
		mgr.ArmStrictSync(true)

		r1 := &replicaSession{id: "r1", notifyCh: make(chan struct{}, 1)}
		r1.appliedLSN.Store(0)
		r1.lastAckAt.Store(now)
		mgr.mu.Lock()
		mgr.replicas["r1"] = r1
		mgr.mu.Unlock()

		done := make(chan error, 1)
		go func() { done <- mgr.OnCommitHook(5, nil) }()
		time.Sleep(30 * time.Millisecond)
		if err := mgr.SetReplPolicy("strict_sync", 1, 60*time.Millisecond); err != nil {
			t.Fatalf("SetReplPolicy short timeout: %v", err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, store.ErrSyncQuorumUnavailable) {
				t.Fatalf("expected ErrSyncQuorumUnavailable after shortening timeout, got %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("OnCommitHook did not honor shortened sync_timeout mid-wait")
		}
	})
}

func TestSemiSyncHonorsMinSyncReplicas(t *testing.T) {
	mgr := NewManager("semi_sync", 220*time.Millisecond, "")
	defer mgr.Close()
	if err := mgr.SetReplPolicy("semi_sync", 2, 220*time.Millisecond); err != nil {
		t.Fatalf("SetReplPolicy: %v", err)
	}

	now := time.Now().UTC().UnixNano()
	r1 := &replicaSession{id: "r1", notifyCh: make(chan struct{}, 1)}
	r1.appliedLSN.Store(10) // Only r1 ACKed LSN 10
	r1.lastAckAt.Store(now)
	r2 := &replicaSession{id: "r2", notifyCh: make(chan struct{}, 1)}
	r2.appliedLSN.Store(9) // r2 has NOT ACKed LSN 10 yet
	r2.lastAckAt.Store(now)

	mgr.mu.Lock()
	mgr.replicas["r1"] = r1
	mgr.replicas["r2"] = r2
	mgr.mu.Unlock()

	start := time.Now()
	if err := mgr.OnCommitHook(10, nil); err != nil {
		t.Fatalf("semi_sync timeout should return nil, got %v", err)
	}
	if elapsed := time.Since(start); elapsed < 160*time.Millisecond {
		t.Fatalf("semi_sync returned after only 1 ACK in %v (expected wait for minSyncReplicas=2 until ~220ms)", elapsed)
	}

	// Now both r1 and r2 ACK LSN 11 -> must unblock quickly without waiting for timeout.
	go func() {
		time.Sleep(25 * time.Millisecond)
		tNow := time.Now().UTC().UnixNano()
		r1.appliedLSN.Store(11)
		r1.lastAckAt.Store(tNow)
		r2.appliedLSN.Store(11)
		r2.lastAckAt.Store(tNow)
		mgr.mu.Lock()
		mgr.ackCond.Broadcast()
		mgr.mu.Unlock()
	}()
	start = time.Now()
	if err := mgr.OnCommitHook(11, nil); err != nil {
		t.Fatalf("semi_sync commit 11: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 180*time.Millisecond {
		t.Fatalf("semi_sync did not return promptly after 2nd ACK: %v", elapsed)
	}
}

func TestReplicaClientRejectsOversizedRecLen(t *testing.T) {
	eng := initTestReplEngine(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	doneSrv := make(chan struct{})
	go func() {
		defer close(doneSrv)
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

		// Helper to read one framed client command (1-byte cmd + 4-byte LE len + payload)
		skipCmd := func() bool {
			var cmd [1]byte
			if _, err := io.ReadFull(conn, cmd[:]); err != nil {
				return false
			}
			switch protocol.CommandType(cmd[0]) {
			case protocol.CmdHello:
				var lb [4]byte
				if _, err := io.ReadFull(conn, lb[:]); err != nil {
					return false
				}
				_, err := io.CopyN(io.Discard, conn, int64(binary.LittleEndian.Uint32(lb[:])))
				return err == nil
			case protocol.CmdAuthenticate:
				var lb [4]byte
				for i := 0; i < 2; i++ {
					if _, err := io.ReadFull(conn, lb[:]); err != nil {
						return false
					}
					if _, err := io.CopyN(io.Discard, conn, int64(binary.LittleEndian.Uint32(lb[:]))); err != nil {
						return false
					}
				}
				return true
			case protocol.CmdReplStream:
				var lb [12]byte
				if _, err := io.ReadFull(conn, lb[:]); err != nil {
					return false
				}
				_, err := io.CopyN(io.Discard, conn, int64(binary.LittleEndian.Uint32(lb[8:12])))
				return err == nil
			default:
				return false
			}
		}

		// 1. Hello
		if !skipCmd() {
			return
		}
		shBytes, _ := bson.Marshal(protocol.ServerHello{
			ProtocolVersion: 3,
			Term:            eng.Term(),
			ClusterID:       eng.ClusterID(),
		})
		_ = protocol.WriteResponse(conn, protocol.StatusOk, "ok", shBytes)

		// 2. Auth
		if !skipCmd() {
			return
		}
		_ = protocol.WriteResponse(conn, protocol.StatusOk, "ok", nil)

		// 3. ReplStream
		if !skipCmd() {
			return
		}
		_ = protocol.WriteResponse(conn, protocol.StatusOk, "ok", nil)

		// Send oversized ReplFrameRecord header (128 MiB + 1).
		var frame bytes.Buffer
		frame.WriteByte(protocol.ReplFrameRecord)
		var hdr [12]byte
		binary.LittleEndian.PutUint64(hdr[0:8], 1)
		binary.LittleEndian.PutUint32(hdr[8:12], maxReplRecordBytes+1)
		frame.Write(hdr[:])
		_, _ = conn.Write(frame.Bytes())
	}()

	rc := NewReplicaClient(ReplicaClientConfig{
		PrimaryAddr: ln.Addr().String(),
		Username:    "repl",
		Password:    "pass",
		ReplicaID:   "oversized-test",
		UsePlainTCP: true,
	}, nil)
	_, err = rc.runOnce()
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("expected oversized recLen rejection error, got %v", err)
	}
	<-doneSrv
}

func TestReplicaClientRepointResetsStaleServerName(t *testing.T) {
	rc := NewReplicaClient(ReplicaClientConfig{
		PrimaryAddr: "primary-a:5876",
		ServerName:  "primary-a.internal",
	}, nil)
	if err := rc.Repoint("primary-b:5876", "", "", 2); err != nil {
		t.Fatalf("Repoint: %v", err)
	}
	cfg, minTerm := rc.SnapshotConfig()
	if cfg.PrimaryAddr != "primary-b:5876" || cfg.ServerName != "" || minTerm != 2 {
		t.Fatalf("expected stale ServerName reset on address change, got cfg=%+v minTerm=%d", cfg, minTerm)
	}
}
