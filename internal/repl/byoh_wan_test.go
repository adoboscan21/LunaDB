package repl

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestV33_ArchiveReplayAfterNSReplPruneAndNoSnapshotFallback(t *testing.T) {
	eng := initTestReplEngine(t)
	archDir := filepath.Join(t.TempDir(), "wal_archive")
	mgr := NewManager("async", time.Second, archDir)
	defer mgr.Close()
	mgr.SetHotWindowPolicy(2, 64<<10) // tiny hot window so ArchiveOnce prunes NSRepl aggressively
	eng.SetReplCommitHook(mgr.OnCommitHook)

	for i := 1; i <= 12; i++ {
		tb, err := eng.NewTrackedBatch(true)
		if err != nil {
			t.Fatalf("NewTrackedBatch %d: %v", i, err)
		}
		if err := tb.Set([]byte{byte(0x01), byte(i)}, bytes.Repeat([]byte("v"), 64)); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
		if err := tb.Commit(context.Background()); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}

	mgr.ArchiveOnce()
	firstHot, hasHot := firstAvailableReplLSN(eng)
	if !hasHot || firstHot <= 2 {
		t.Fatalf("expected NSRepl pruned past LSN 2, got hasHot=%v firstHot=%d", hasHot, firstHot)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()
	done := make(chan error, 1)
	go func() {
		done <- mgr.ServeReplStream(serverConn, 1, "cloud-rep-1")
	}()

	br := bufio.NewReader(clientConn)
	gotLSNs := make([]uint64, 0, 12)
	deadline := time.Now().Add(5 * time.Second)
	_ = clientConn.SetReadDeadline(deadline)
	for len(gotLSNs) < 11 {
		ft, err := br.ReadByte()
		if err != nil {
			t.Fatalf("ReadByte failed after %d records: %v", len(gotLSNs), err)
		}
		if ft == protocol.ReplFrameSnapshot {
			t.Fatalf("expected local WAL archive replay instead of ReplFrameSnapshot!")
		}
		if ft == protocol.ReplFrameHeartbeat {
			var hb [8]byte
			_, _ = io.ReadFull(br, hb[:])
			continue
		}
		if ft != protocol.ReplFrameRecord {
			t.Fatalf("unexpected frame type %d", ft)
		}
		var hdr [12]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			t.Fatalf("read hdr: %v", err)
		}
		lsn := binary.LittleEndian.Uint64(hdr[0:8])
		n := binary.LittleEndian.Uint32(hdr[8:12])
		if _, err := io.CopyN(io.Discard, br, int64(n)); err != nil {
			t.Fatalf("read val: %v", err)
		}
		gotLSNs = append(gotLSNs, lsn)
	}
	if gotLSNs[0] != 2 || gotLSNs[len(gotLSNs)-1] != 12 {
		t.Fatalf("expected contiguous replay LSN 2..12, got %v", gotLSNs)
	}
	_ = serverConn.Close()
	<-done
}

func TestV33_WALArchiveRingCapAndReplicaWALArchive(t *testing.T) {
	archDir := filepath.Join(t.TempDir(), "wal_ring")
	if err := os.MkdirAll(archDir, 0750); err != nil {
		t.Fatal(err)
	}
	// Create 4 synthetic archive files of 2 KiB each and enforce 5 KiB cap -> oldest removed, newest kept.
	names := []string{
		"term_00000001_lsn_0000000000000001_0000000000000010.lwal.zst",
		"term_00000001_lsn_0000000000000011_0000000000000020.lwal.zst",
		"term_00000001_lsn_0000000000000021_0000000000000030.lwal.zst",
		"term_00000001_lsn_0000000000000031_0000000000000040.lwal.zst",
	}
	for _, nm := range names {
		if err := os.WriteFile(filepath.Join(archDir, nm), bytes.Repeat([]byte("z"), 2048), 0640); err != nil {
			t.Fatal(err)
		}
	}
	mgr := NewManager("async", time.Second, archDir)
	defer mgr.Close()
	mgr.SetWALArchiveMaxBytes(5000)
	mgr.enforceLocalWALArchiveCap(archDir)

	rem := listWALArchiveSegs(archDir)
	if len(rem) != 2 {
		t.Fatalf("expected 2 remaining segments under 5000B cap, got %d", len(rem))
	}
	if rem[0].startLSN != 21 || rem[1].startLSN != 31 {
		t.Fatalf("expected newest segments 21..40 preserved, got %+v", rem)
	}

	// Verify replica-side WAL archiving when ReplicaWALArchive=true.
	tmp := t.TempDir()
	p := storage.DefaultPebbleOptions(tmp)
	repArch := filepath.Join(tmp, "rep_wal")
	if err := store.InitEngine(store.EngineOptions{
		DataDir:            tmp,
		CacheSizeBytes:     p.CacheSizeBytes,
		MemTableSizeBytes:  p.MemTableSizeBytes,
		MaxOpenFiles:       p.MaxOpenFiles,
		MinFreeDiskBytes:   0,
		MemoryProfile:      "low",
		Role:               store.RoleReplica,
		ReplicationEnabled: true,
		WALArchiveDir:      repArch,
	}); err != nil {
		t.Fatalf("InitEngine replica: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()
	eng := store.GetEngine()
	eng.SetReplicaWALArchive(true)
	repMgr := NewManager("async", time.Second, repArch)
	defer repMgr.Close()
	repMgr.SetReplicaWALArchive(true)

	rec := store.EncodeReplRecord(store.ReplRecord{
		Term:          1,
		LSN:           1,
		TimestampNano: time.Now().UTC().UnixNano(),
		Ops:           []store.ReplOp{{Kind: store.ReplOpSet, Key: []byte("rk"), Value: []byte("rv")}},
	})
	if _, err := eng.ApplyReplRecordsBatch(context.Background(), [][]byte{rec}); err != nil {
		t.Fatalf("ApplyReplRecordsBatch: %v", err)
	}
	repMgr.ArchiveOnce()
	if segs := listWALArchiveSegs(repArch); len(segs) == 0 {
		t.Fatalf("expected replica WAL archiver to produce at least 1 .lwal.zst segment")
	}
}

func TestV33_PacedReaderThrottlingAndQuitCancel(t *testing.T) {
	data := bytes.Repeat([]byte("a"), 192*1024) // 192 KiB
	quit := make(chan struct{})
	pr := &pacedReader{
		r:           bytes.NewReader(data),
		bytesPerSec: 1 << 20, // 1 MiB/s -> 192 KiB takes ~187ms
		quit:        quit,
		start:       time.Now(),
	}
	start := time.Now()
	n, err := io.Copy(io.Discard, pr)
	elapsed := time.Since(start)
	if err != nil || n != int64(len(data)) {
		t.Fatalf("pacedReader copy failed: n=%d err=%v", n, err)
	}
	if elapsed < 120*time.Millisecond {
		t.Fatalf("expected pacedReader to throttle 192 KiB @ 1 MiB/s (>=120ms), got %v", elapsed)
	}

	// Verify immediate abort when quit closes.
	q2 := make(chan struct{})
	pr2 := &pacedReader{
		r:           bytes.NewReader(bytes.Repeat([]byte("b"), 256*1024)),
		bytesPerSec: 1024, // intentionally slow
		quit:        q2,
		start:       time.Now(),
	}
	go func() {
		time.Sleep(30 * time.Millisecond)
		close(q2)
	}()
	cStart := time.Now()
	_, qErr := pr2.Read(make([]byte, 64*1024))
	if qErr == nil || time.Since(cStart) > 500*time.Millisecond {
		t.Fatalf("expected prompt abort on quit close, err=%v elapsed=%v", qErr, time.Since(cStart))
	}
}

func TestV33_ReplicaClientCancelDialDuringShutdown(t *testing.T) {
	// Bind and accept without responding so dial/TLS handshake stays pending until Close().
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				time.Sleep(15 * time.Second)
				_ = conn.Close()
			}(c)
		}
	}()

	rc := NewReplicaClient(ReplicaClientConfig{
		PrimaryAddr:         ln.Addr().String(),
		InsecureSkipVerify:  true,
		MaxReconnectBackoff: 20 * time.Second,
	}, nil)
	rc.Start()
	time.Sleep(80 * time.Millisecond)
	t0 := time.Now()
	rc.Close()
	if elapsed := time.Since(t0); elapsed > 2*time.Second {
		t.Fatalf("expected ReplicaClient.Close() to cancel pending TLS handshake promptly, took %v", elapsed)
	}
}
