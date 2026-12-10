package repl

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func generateReplTestCert(t *testing.T, certPath, keyPath string) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	_ = os.MkdirAll(filepath.Dir(certPath), 0750)
	_ = os.WriteFile(certPath, certPEM, 0644)
	_ = os.WriteFile(keyPath, keyPEM, 0600)

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return cert
}

func TestReplRecordCRC32CAndCorruptionDetection(t *testing.T) {
	orig := store.ReplRecord{
		LSN:           77,
		TimestampNano: time.Now().UTC().UnixNano(),
		Ops: []store.ReplOp{
			{Kind: store.ReplOpSet, Key: []byte{0x01, 0, 0, 0, 1, 'a'}, Value: []byte("payload-alpha")},
			{Kind: store.ReplOpDelete, Key: []byte{0x01, 0, 0, 0, 1, 'b'}},
			{Kind: store.ReplOpDeleteRange, Key: []byte{0x02, 0, 0, 0, 1}, Value: []byte{0x02, 0, 0, 0, 2}},
		},
	}

	encoded := store.EncodeReplRecord(orig)
	decoded, err := store.DecodeReplRecord(encoded)
	if err != nil {
		t.Fatalf("DecodeReplRecord valid: %v", err)
	}
	if decoded.LSN != orig.LSN || len(decoded.Ops) != 3 || string(decoded.Ops[0].Value) != "payload-alpha" {
		t.Fatalf("decoded record mismatch: got %+v", decoded)
	}

	// Flip 1 bit in body -> MUST fail with ErrCorruptedData (CRC32C mismatch)
	corruptBody := append([]byte(nil), encoded...)
	corruptBody[len(corruptBody)-1] ^= 0x01
	if _, err := store.DecodeReplRecord(corruptBody); !errors.Is(err, store.ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData on body bit-flip, got %v", err)
	}

	// Corrupt magic header -> MUST fail with ErrCorruptedData
	corruptMagic := append([]byte(nil), encoded...)
	corruptMagic[0] = 'X'
	if _, err := store.DecodeReplRecord(corruptMagic); !errors.Is(err, store.ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData on bad magic, got %v", err)
	}

	// Truncated buffer -> MUST fail with ErrCorruptedData
	if _, err := store.DecodeReplRecord(encoded[:12]); !errors.Is(err, store.ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData on truncated record, got %v", err)
	}
}

func TestManagerPITRArchiverTargetLSNAndTargetTime(t *testing.T) {
	workDir := t.TempDir()
	dataDir := filepath.Join(workDir, "data")
	walDir := filepath.Join(workDir, "wal_archive")
	backupPath := filepath.Join(workDir, "base.tar.zst")

	mgr := NewManager("async", 2*time.Second, walDir)
	defer mgr.Close()

	opts := store.DefaultEngineOptions(dataDir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	opts.WALArchiveDir = walDir
	opts.OnReplCommit = mgr.OnCommitHook
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col, err := cm.CreateCollection("ledger")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// 1. Write base document and take online .tar.zst backup
	d0, _ := bson.Marshal(bson.M{"_id": "d0", "step": int64(0)})
	if err := col.Insert("d0", d0); err != nil {
		t.Fatalf("Insert d0: %v", err)
	}
	manifest, err := store.CreateBackup(backupPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if manifest.BaseLSN == 0 {
		t.Fatalf("expected BaseLSN > 0 in backup manifest")
	}

	// 2. Write d1 (keep), capture LSN1 & Time1, then write d2 (undo!) and d3 (undo!)
	d1, _ := bson.Marshal(bson.M{"_id": "d1", "step": int64(1)})
	if err := col.Insert("d1", d1); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	lsnAfterD1 := store.GetEngine().LastLSN()
	time.Sleep(120 * time.Millisecond)
	targetTimeAfterD1 := time.Now().UTC()
	time.Sleep(120 * time.Millisecond)

	d2, _ := bson.Marshal(bson.M{"_id": "d2", "step": int64(2)})
	if err := col.Insert("d2", d2); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}
	d3, _ := bson.Marshal(bson.M{"_id": "d3", "step": int64(3)})
	if err := col.Insert("d3", d3); err != nil {
		t.Fatalf("Insert d3: %v", err)
	}

	// Flush WAL archive segments explicitly
	mgr.ArchiveOnce()
	entries, err := os.ReadDir(walDir)
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected archived .lwal.zst segment(s) in %s, err=%v entries=%d", walDir, err, len(entries))
	}

	// 3. PITR Restore by TargetLSN == lsnAfterD1 -> d0 & d1 present, d2 & d3 gone!
	if err := store.RestoreBackup(backupPath, store.RestoreOptions{
		WALArchiveDir: walDir,
		TargetLSN:     lsnAfterD1,
	}); err != nil {
		t.Fatalf("RestoreBackup(TargetLSN): %v", err)
	}
	col = cm.GetCollection("ledger")
	if _, ok := col.Get("d0"); !ok {
		t.Fatalf("expected d0 after TargetLSN restore")
	}
	if _, ok := col.Get("d1"); !ok {
		t.Fatalf("expected d1 after TargetLSN restore")
	}
	if _, ok := col.Get("d2"); ok {
		t.Fatalf("expected d2 rolled back by TargetLSN restore")
	}
	if _, ok := col.Get("d3"); ok {
		t.Fatalf("expected d3 rolled back by TargetLSN restore")
	}

	// 4. PITR Restore by TargetTime == targetTimeAfterD1 -> exact same point-in-time state!
	if err := store.RestoreBackup(backupPath, store.RestoreOptions{
		WALArchiveDir: walDir,
		TargetTime:    targetTimeAfterD1,
	}); err != nil {
		t.Fatalf("RestoreBackup(TargetTime): %v", err)
	}
	col = cm.GetCollection("ledger")
	if _, ok := col.Get("d0"); !ok {
		t.Fatalf("expected d0 after TargetTime restore")
	}
	if _, ok := col.Get("d1"); !ok {
		t.Fatalf("expected d1 after TargetTime restore")
	}
	if _, ok := col.Get("d2"); ok {
		t.Fatalf("expected d2 rolled back by TargetTime restore")
	}
}

// TestManagerSemiSyncStreamingAndReconnect exercises ServeReplStream over a live loopback TLS
// connection in semi_sync mode, including base snapshot bootstrap, live record streaming,
// ACK propagation, replica write rejection, and reconnect catch-up without dropping records.
func TestManagerSemiSyncStreamingAndReconnect(t *testing.T) {
	workDir := t.TempDir()
	dataDir := filepath.Join(workDir, "primary_data")
	certPath := filepath.Join(workDir, "server.crt")
	keyPath := filepath.Join(workDir, "server.key")
	tlsCert := generateReplTestCert(t, certPath, keyPath)

	mgr := NewManager("semi_sync", 3*time.Second, "")
	defer mgr.Close()

	opts := store.DefaultEngineOptions(dataDir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	opts.OnReplCommit = mgr.OnCommitHook
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)

	// Bootstrap root user so CmdReplStream authenticates cleanly over TLS.
	sysCol := cm.GetCollection(globalconst.SystemCollectionName)
	hash, err := handler.HashPassword("replpass")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	uBytes, _ := bson.Marshal(handler.UserInfo{
		Username:     "root",
		PasswordHash: hash,
		IsRoot:       true,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	if err := sysCol.Set(globalconst.UserPrefix+"root", uBytes); err != nil {
		t.Fatalf("seed root user: %v", err)
	}

	col, err := cm.CreateCollection("events")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	seedDoc, _ := bson.Marshal(bson.M{"_id": "seed-1", "n": int64(1)})
	if err := col.Insert("seed-1", seedDoc); err != nil {
		t.Fatalf("Insert seed-1: %v", err)
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			srvWG.Add(1)
			go func(conn net.Conn) {
				defer srvWG.Done()
				h := handler.GetConnectionHandlerFromPool(cm, tm, nil, conn)
				h.ReplStreamer = mgr.ServeReplStream
				h.HandleConnection(conn)
				handler.PutConnectionHandlerToPool(h)
			}(c)
		}
	}()

	// Helper dialing a replica stream session from a given LSN
	dialReplicaStream := func(fromLSN uint64, replicaID string) *tls.Conn {
		c, dErr := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
		})
		if dErr != nil {
			t.Fatalf("tls.Dial replica: %v", dErr)
		}
		if err := protocol.WriteAuthenticateCommand(c, "root", "replpass"); err != nil {
			t.Fatalf("WriteAuthenticateCommand: %v", err)
		}
		if st, msg, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
			t.Fatalf("auth failed: st=%v msg=%q err=%v", st, msg, err)
		}
		if err := protocol.WriteReplStreamCommand(c, fromLSN, replicaID); err != nil {
			t.Fatalf("WriteReplStreamCommand: %v", err)
		}
		if st, msg, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
			t.Fatalf("REPL_STREAM failed: st=%v msg=%q err=%v", st, msg, err)
		}
		return c
	}

	readFrame := func(c net.Conn) (byte, uint64, []byte) {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		var ft [1]byte
		if _, err := readFull(c, ft[:]); err != nil {
			t.Fatalf("read frame type: %v", err)
		}
		switch ft[0] {
		case protocol.ReplFrameSnapshot:
			var hdr [16]byte
			if _, err := readFull(c, hdr[:]); err != nil {
				t.Fatalf("read snapshot hdr: %v", err)
			}
			baseLSN := uint64(hdr[0]) | uint64(hdr[1])<<8 | uint64(hdr[2])<<16 | uint64(hdr[3])<<24 |
				uint64(hdr[4])<<32 | uint64(hdr[5])<<40 | uint64(hdr[6])<<48 | uint64(hdr[7])<<56
			size := uint64(hdr[8]) | uint64(hdr[9])<<8 | uint64(hdr[10])<<16 | uint64(hdr[11])<<24 |
				uint64(hdr[12])<<32 | uint64(hdr[13])<<40 | uint64(hdr[14])<<48 | uint64(hdr[15])<<56
			buf := make([]byte, size)
			if _, err := readFull(c, buf); err != nil {
				t.Fatalf("read snapshot archive (%d bytes): %v", size, err)
			}
			return ft[0], baseLSN, buf
		case protocol.ReplFrameRecord:
			var hdr [12]byte
			if _, err := readFull(c, hdr[:]); err != nil {
				t.Fatalf("read record hdr: %v", err)
			}
			lsn := uint64(hdr[0]) | uint64(hdr[1])<<8 | uint64(hdr[2])<<16 | uint64(hdr[3])<<24 |
				uint64(hdr[4])<<32 | uint64(hdr[5])<<40 | uint64(hdr[6])<<48 | uint64(hdr[7])<<56
			size := uint32(hdr[8]) | uint32(hdr[9])<<8 | uint32(hdr[10])<<16 | uint32(hdr[11])<<24
			buf := make([]byte, size)
			if _, err := readFull(c, buf); err != nil {
				t.Fatalf("read record payload: %v", err)
			}
			return ft[0], lsn, buf
		case protocol.ReplFrameHeartbeat:
			var hdr [8]byte
			if _, err := readFull(c, hdr[:]); err != nil {
				t.Fatalf("read heartbeat: %v", err)
			}
			lsn := uint64(hdr[0]) | uint64(hdr[1])<<8 | uint64(hdr[2])<<16 | uint64(hdr[3])<<24 |
				uint64(hdr[4])<<32 | uint64(hdr[5])<<40 | uint64(hdr[6])<<48 | uint64(hdr[7])<<56
			return ft[0], lsn, nil
		default:
			t.Fatalf("unexpected frame type 0x%02x", ft[0])
			return 0, 0, nil
		}
	}

	sendAck := func(c net.Conn, lsn uint64) {
		var ack [9]byte
		ack[0] = protocol.ReplAckApplied
		for i := 0; i < 8; i++ {
			ack[1+i] = byte(lsn >> (8 * i))
		}
		if _, err := c.Write(ack[:]); err != nil {
			t.Fatalf("write ACK: %v", err)
		}
	}

	// 1. Fresh replica connects from LSN=0 -> receives base Snapshot frame!
	r1 := dialReplicaStream(0, "replica-1")
	ft, baseLSN, snapArchive := readFrame(r1)
	if ft != protocol.ReplFrameSnapshot || baseLSN == 0 || len(snapArchive) == 0 {
		t.Fatalf("expected non-empty base snapshot frame, got ft=0x%x baseLSN=%d len=%d", ft, baseLSN, len(snapArchive))
	}
	sendAck(r1, baseLSN)

	// Confirm ConnectedReplicaCount == 1
	if mgr.ConnectedReplicaCount() != 1 {
		t.Fatalf("expected ConnectedReplicaCount=1, got %d", mgr.ConnectedReplicaCount())
	}

	// 2. Concurrent write on primary in semi_sync mode: write completes swiftly as soon as replica ACKs!
	writeDone := make(chan error, 1)
	go func() {
		doc, _ := bson.Marshal(bson.M{"_id": "live-1", "n": int64(2)})
		writeDone <- col.Insert("live-1", doc)
	}()

	var liveLSN uint64
	for {
		ft2, lsn2, recBytes := readFrame(r1)
		if ft2 == protocol.ReplFrameHeartbeat {
			continue
		}
		if ft2 != protocol.ReplFrameRecord {
			t.Fatalf("expected ReplFrameRecord, got 0x%x", ft2)
		}
		rec, decErr := store.DecodeReplRecord(recBytes)
		if decErr != nil {
			t.Fatalf("DecodeReplRecord streamed frame: %v", decErr)
		}
		if rec.LSN != lsn2 {
			t.Fatalf("frame header LSN %d != record LSN %d", lsn2, rec.LSN)
		}
		liveLSN = lsn2
		sendAck(r1, lsn2)
		break
	}
	select {
	case wErr := <-writeDone:
		if wErr != nil {
			t.Fatalf("semi_sync Insert failed: %v", wErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("semi_sync Insert did not unblock after replica ACK")
	}

	// 3. Drop replica connection; write 2 more records on primary while replica is offline!
	_ = r1.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && mgr.ConnectedReplicaCount() != 0 {
		time.Sleep(20 * time.Millisecond)
	}

	for i := 2; i <= 3; i++ {
		d, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("missed-%d", i), "n": int64(i)})
		if err := col.Insert(fmt.Sprintf("missed-%d", i), d); err != nil {
			t.Fatalf("Insert missed-%d: %v", i, err)
		}
	}

	// 4. Replica reconnects from liveLSN -> MUST stream BOTH missed records incrementally (no full snapshot)!
	r2 := dialReplicaStream(liveLSN, "replica-1")
	defer r2.Close()

	caughtUp := 0
	lastSeen := liveLSN
	for caughtUp < 2 {
		ft3, lsn3, recBytes := readFrame(r2)
		if ft3 == protocol.ReplFrameHeartbeat {
			continue
		}
		if ft3 != protocol.ReplFrameRecord {
			t.Fatalf("expected incremental ReplFrameRecord on reconnect, got 0x%x", ft3)
		}
		if lsn3 <= lastSeen {
			t.Fatalf("expected strictly increasing LSN > %d, got %d", lastSeen, lsn3)
		}
		if _, err := store.DecodeReplRecord(recBytes); err != nil {
			t.Fatalf("corrupted record on reconnect: %v", err)
		}
		lastSeen = lsn3
		caughtUp++
		sendAck(r2, lsn3)
	}

	// 5. Verify RoleReplica guard blocks local writes with ErrReadOnlyReplica
	eng := store.GetEngine()
	eng.SetRole(store.RoleReplica)
	defer eng.SetRole(store.RolePrimary)
	if err := eng.CheckWritable(); !errors.Is(err, store.ErrReadOnlyReplica) {
		t.Fatalf("expected ErrReadOnlyReplica on replica node, got %v", err)
	}
	if _, err := eng.ApplyReplRecord(context.Background(), store.EncodeReplRecord(store.ReplRecord{
		LSN:           lastSeen + 1,
		TimestampNano: time.Now().UTC().UnixNano(),
		Ops:           nil,
	})); err != nil {
		t.Fatalf("ApplyReplRecord on replica failed: %v", err)
	}

	_ = r2.Close()
	_ = ln.Close()
	srvWG.Wait()
}

func readFull(r net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
