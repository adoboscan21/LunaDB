package repl

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

type deadlineRecordingConn struct {
	net.Conn
	mu            sync.Mutex
	readDeadlines []time.Duration
	onReadDL      func(d time.Duration)
	onWrite       func(p []byte)
}

func (c *deadlineRecordingConn) SetReadDeadline(t time.Time) error {
	if !t.IsZero() {
		d := time.Until(t)
		c.mu.Lock()
		c.readDeadlines = append(c.readDeadlines, d)
		cb := c.onReadDL
		c.mu.Unlock()
		if cb != nil {
			cb(d)
		}
	}
	return c.Conn.SetReadDeadline(t)
}

func (c *deadlineRecordingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && c.onWrite != nil {
		c.onWrite(p[:n])
	}
	return n, err
}

func (c *deadlineRecordingConn) snapshotReadDeadlines() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Duration, len(c.readDeadlines))
	copy(out, c.readDeadlines)
	return out
}

func TestServeReplStreamBootstrapTimeoutAndEarlyACK(t *testing.T) {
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

	serverRaw, clientConn := net.Pipe()
	defer clientConn.Close()

	var (
		frameBuf  bytes.Buffer
		expected  int64 = -1
		snapLSN   uint64
		ackSent   bool
		earlyDone = make(chan bool, 1)
	)
	serverConn := &deadlineRecordingConn{
		Conn: serverRaw,
		onWrite: func(p []byte) {
			if ackSent {
				return
			}
			frameBuf.Write(p)
			if expected < 0 && frameBuf.Len() >= 17 {
				raw := frameBuf.Bytes()
				if raw[0] == protocol.ReplFrameSnapshot {
					snapLSN = binary.LittleEndian.Uint64(raw[1:9])
					expected = 17 + int64(binary.LittleEndian.Uint64(raw[9:17]))
				}
			}
			if expected > 0 && int64(frameBuf.Len()) >= expected {
				ackSent = true
				// Deliver the ACK strictly BEFORE bw.Flush()/Write returns to prove early ACKs are never discarded.
				var ack [9]byte
				ack[0] = protocol.ReplAckApplied
				binary.LittleEndian.PutUint64(ack[1:9], snapLSN)
				go func() {
					_, _ = clientConn.Write(ack[:])
				}()
				deadline := time.Now().Add(2 * time.Second)
				cleared := false
				for time.Now().Before(deadline) {
					mgr.mu.Lock()
					sess := mgr.replicas["early-ack-rep"]
					mgr.mu.Unlock()
					if sess != nil && !sess.bootstrapping.Load() && sess.appliedLSN.Load() == snapLSN {
						cleared = true
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				earlyDone <- cleared
			}
		},
	}

	streamErr := make(chan error, 1)
	go func() {
		streamErr <- mgr.ServeReplStream(serverConn, protocol.ReplForceSnapshotLSN, "early-ack-rep")
	}()

	// Drain snapshot frame on the client side.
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
		t.Fatalf("read header: %v", err)
	}
	archiveLen := int64(binary.LittleEndian.Uint64(hdr[8:16]))
	if _, err := io.CopyN(io.Discard, clientConn, archiveLen); err != nil {
		t.Fatalf("drain archive: %v", err)
	}

	select {
	case cleared := <-earlyDone:
		if !cleared {
			t.Fatal("early ACK arriving before final bw.Flush() return was discarded; bootstrapping remained true")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for early ACK verification")
	}

	// Wait briefly for the ACK reader loop's next iteration to arm normal replReadTimeout.
	deadline := time.Now().Add(2 * time.Second)
	var dls []time.Duration
	for time.Now().Before(deadline) {
		dls = serverConn.snapshotReadDeadlines()
		if len(dls) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(dls) < 2 {
		t.Fatalf("expected at least 2 read deadline updates (bootstrap then normal), got %v", dls)
	}
	// v3.3.0 two-phase ACK deadline: while snapshot bytes are still transferring,
	// the ACK reader polls with replReadTimeout (non-fatal on timeout); once flushed
	// (snapshotTransferDone=true), it switches to replSnapshotBootstrapTimeout until ACK.
	if dls[0] > replReadTimeout+5*time.Second {
		t.Fatalf("expected transfer-phase polling read deadline ~%v, got %v", replReadTimeout, dls[0])
	}
	lastDL := dls[len(dls)-1]
	if lastDL > replReadTimeout+5*time.Second {
		t.Fatalf("expected post-bootstrap read deadline to drop to ~%v, got %v", replReadTimeout, lastDL)
	}

	_ = clientConn.Close()
	select {
	case err := <-streamErr:
		if err != nil {
			t.Fatalf("ServeReplStream returned unexpected error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeReplStream did not exit after client close")
	}
}

func TestReplicaClientConsumeStreamSnapshotTimeouts(t *testing.T) {
	eng := initTestReplEngine(t)
	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col, err := cm.CreateCollection("snap_to")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	docRaw, err := bson.Marshal(bson.M{"_id": "k1", "v": 1})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if err := col.Insert("k1", docRaw); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	snapPath := filepath.Join(t.TempDir(), "snap.tar.zst")
	manifest, err := store.CreateBackup(snapPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	snapBytes, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatalf("ReadFile snap: %v", err)
	}

	// Switch engine to replica role so snapshot restore keeps replica semantics.
	eng.SetRole(store.RoleReplica)

	clientRaw, serverConn := net.Pipe()
	defer serverConn.Close()
	clientConn := &deadlineRecordingConn{Conn: clientRaw}

	rc := NewReplicaClient(ReplicaClientConfig{ReplicaID: "to-rep"}, cm)
	errCh := make(chan error, 1)
	go func() {
		errCh <- rc.consumeStream(clientConn, nil)
	}()

	// Wait until awaitingFirstFrame sets replSnapshotBootstrapTimeout on the socket.
	waitDL := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDL) {
		if len(clientConn.snapshotReadDeadlines()) >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	dls := clientConn.snapshotReadDeadlines()
	if len(dls) == 0 || dls[0] < replSnapshotBootstrapTimeout-time.Minute {
		t.Fatalf("expected awaitingFirstFrame read deadline ~%v, got %v", replSnapshotBootstrapTimeout, dls)
	}

	// Send ONLY the 1-byte frame type first so the snapshot header read triggers a fresh chunk-timeout read.
	if _, err := serverConn.Write([]byte{protocol.ReplFrameSnapshot}); err != nil {
		t.Fatalf("write snapshot frame type: %v", err)
	}
	waitDL = time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDL) {
		if len(clientConn.snapshotReadDeadlines()) >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	dls = clientConn.snapshotReadDeadlines()
	if len(dls) < 2 || dls[1] < replSnapshotChunkTimeout-5*time.Second || dls[1] > replSnapshotChunkTimeout+5*time.Second {
		t.Fatalf("expected snapshot chunk read deadline ~%v, got %v", replSnapshotChunkTimeout, dls)
	}

	// Stream snapshot header + body.
	var hdr [16]byte
	binary.LittleEndian.PutUint64(hdr[0:8], manifest.BaseLSN)
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(len(snapBytes)))
	if _, err := serverConn.Write(hdr[:]); err != nil {
		t.Fatalf("write snapshot header: %v", err)
	}
	if _, err := serverConn.Write(snapBytes); err != nil {
		t.Fatalf("write snapshot body: %v", err)
	}

	// Read snapshot ACK.
	_ = serverConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var ack [9]byte
	if _, err := io.ReadFull(serverConn, ack[:]); err != nil {
		t.Fatalf("read snapshot ACK: %v", err)
	}
	if ack[0] != protocol.ReplAckApplied || binary.LittleEndian.Uint64(ack[1:9]) != manifest.BaseLSN {
		t.Fatalf("unexpected snapshot ACK: type=0x%02x lsn=%d (want %d)", ack[0], binary.LittleEndian.Uint64(ack[1:9]), manifest.BaseLSN)
	}

	// Wait for consumeStream to loop around to the post-snapshot read and assert replReadTimeout (15s).
	beforeHB := len(clientConn.snapshotReadDeadlines())
	waitDL = time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDL) {
		dls = clientConn.snapshotReadDeadlines()
		if len(dls) > beforeHB {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	dls = clientConn.snapshotReadDeadlines()
	if len(dls) == 0 || dls[len(dls)-1] > replReadTimeout+5*time.Second {
		t.Fatalf("expected post-snapshot read deadline ~%v, got %v", replReadTimeout, dls)
	}

	_ = serverConn.Close()
	select {
	case <-errCh:
	case <-time.After(3 * time.Second):
		t.Fatal("consumeStream did not exit after server close")
	}
}
