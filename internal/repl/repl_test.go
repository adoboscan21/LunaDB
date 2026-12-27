package repl

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/objstore"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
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

	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(dataDir)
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

	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(dataDir)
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
		hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
		if err := protocol.WriteHelloCommand(c, hb); err != nil {
			t.Fatalf("WriteHelloCommand: %v", err)
		}
		if st, msg, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
			t.Fatalf("hello failed: st=%v msg=%q err=%v", st, msg, err)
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

func startInMemoryS3ForReplTest(t *testing.T) (*httptest.Server, *objstore.Client, map[string]*time.Time, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	objs := make(map[string][]byte)
	modTimes := make(map[string]*time.Time)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if objstore.Sha256Hex(body) != r.Header.Get("X-Amz-Content-Sha256") {
			http.Error(w, "sha256 mismatch", http.StatusBadRequest)
			return
		}
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		slash := strings.IndexByte(trimmed, '/')
		key := ""
		if slash >= 0 {
			key = trimmed[slash+1:]
		}
		q := r.URL.Query()

		if r.Method == http.MethodGet && key == "" && q.Get("list-type") == "2" {
			prefix := q.Get("prefix")
			mu.Lock()
			var keys []string
			for k := range objs {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			var sb strings.Builder
			sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>`)
			for _, k := range keys {
				mt := time.Now().UTC()
				if modTimes[k] != nil {
					mt = *modTimes[k]
				}
				fmt.Fprintf(&sb, "<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>\"e\"</ETag><Size>%d</Size></Contents>",
					k, mt.Format(time.RFC3339), len(objs[k]))
			}
			sb.WriteString(`</ListBucketResult>`)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(sb.String()))
			return
		}
		switch r.Method {
		case http.MethodPut:
			mu.Lock()
			objs[key] = append([]byte(nil), body...)
			now := time.Now().UTC()
			modTimes[key] = &now
			mu.Unlock()
			w.Header().Set("ETag", `"etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objs[key]
			mu.Unlock()
			if !ok {
				http.Error(w, "NoSuchKey", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			mu.Lock()
			delete(objs, key)
			delete(modTimes, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			var _ xml.Name
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)

	client, err := objstore.NewClient(objstore.Config{
		Endpoint:       srv.URL,
		Region:         "auto",
		Bucket:         "pitr-bucket",
		Prefix:         "cluster-a",
		AccessKey:      "ak",
		SecretKey:      "sk",
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatalf("objstore.NewClient: %v", err)
	}
	return srv, client, modTimes, &mu
}

func TestReplRecordV2ChainedCRCAndS3EncryptedStreamingBackupPITRRetention(t *testing.T) {
	// 1. Verify ReplRecord v0x02 encodes Term + PrevCRC32C inside CRC32C and detects header tampering.
	raw, crc1 := store.EncodeReplRecordWithCRC(store.ReplRecord{
		Term:          3,
		LSN:           42,
		TimestampNano: 123456789,
		PrevCRC32C:    0xCAFEBABE,
		Ops:           []store.ReplOp{{Kind: store.ReplOpSet, Key: []byte("k"), Value: []byte("v")}},
	})
	dec, err := store.DecodeReplRecord(raw)
	if err != nil || dec.Term != 3 || dec.LSN != 42 || dec.PrevCRC32C != 0xCAFEBABE || dec.CRC32C != crc1 {
		t.Fatalf("ReplRecord v2 round-trip failed: dec=%+v err=%v", dec, err)
	}
	// Flipping 1 bit in Term (byte 5) MUST fail CRC32C!
	tampered := append([]byte(nil), raw...)
	tampered[5] ^= 0x01
	if _, err := store.DecodeReplRecord(tampered); err == nil {
		t.Fatalf("expected tampered Term byte in ReplRecord v2 header to fail CRC32C!")
	}

	// 2. End-to-End Encrypted S3 Hot Streaming Backup + S3 WAL Archiver + Retention Guard + S3 PITR Restore!
	_, s3Client, modTimes, s3Mu := startInMemoryS3ForReplTest(t)
	encKey, err := objstore.ParseEncryptionKey("deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	if err != nil {
		t.Fatalf("ParseEncryptionKey: %v", err)
	}

	tmpDir := t.TempDir()
	engOpts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	engOpts.MinFreeDiskBytes = 0
	engOpts.ObjectStore = s3Client
	engOpts.BackupEncryptionKey = encKey
	if err := store.InitEngine(engOpts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	mgr := NewManager("async", 2*time.Second, "")
	mgr.ConfigureObjectStore(s3Client, encKey, 24) // 24h retention
	defer mgr.Close()
	store.GetEngine().SetReplCommitHook(mgr.OnCommitHook)

	col := cm.GetCollection("accounts")
	mustIns := func(id string, bal int64) {
		b, _ := bson.Marshal(bson.M{"_id": id, "balance": bal})
		if err := col.Insert(id, b); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	mustIns("acc1", 100)
	// Stream encrypted base backup directly to S3 (0 local backup archive!)
	s3Backup1, manifest1, err := store.CreateBackupToS3(context.Background(), s3Client, encKey)
	if err != nil || !strings.HasSuffix(s3Backup1, ".tar.zst.enc") {
		t.Fatalf("CreateBackupToS3 failed: key=%q err=%v", s3Backup1, err)
	}

	// Write acc2 and acc3 AFTER backup1, then archive encrypted WAL segment to S3
	mustIns("acc2", 200)
	lsnAfterAcc2 := store.GetEngine().LastLSN()
	mustIns("acc3", 300)
	mgr.ArchiveOnce()

	walPrefix := s3Client.JoinKey("wal/" + manifest1.ClusterID)
	walObjs, err := s3Client.ListObjectsV2(context.Background(), walPrefix)
	if err != nil || len(walObjs) == 0 {
		t.Fatalf("expected S3 WAL segment uploaded, got %d err=%v", len(walObjs), err)
	}

	// Backdate the WAL segment by 72 hours (> 24h retention):
	// Because its endLSN > latestVerifiedBackupLSN (backup1), PruneRetentionNow MUST NOT delete it!
	oldTime := time.Now().UTC().Add(-72 * time.Hour)
	s3Mu.Lock()
	for k := range modTimes {
		if strings.Contains(k, "/wal/") {
			tCopy := oldTime
			modTimes[k] = &tCopy
		}
	}
	s3Mu.Unlock()
	if pruned, err := mgr.PruneRetentionNow(context.Background(), time.Now().UTC()); err != nil || pruned != 0 {
		t.Fatalf("retention sweeper must NEVER prune WAL segments newer than latest backup! pruned=%d err=%v", pruned, err)
	}

	// Restore from S3 backup1 + S3 WAL PITR stopping right at lsnAfterAcc2:
	// acc1 & acc2 MUST exist; acc3 MUST NOT exist!
	if err := store.RestoreBackupFromS3(context.Background(), s3Client, s3Backup1, store.RestoreOptions{
		TargetLSN: lsnAfterAcc2,
	}); err != nil {
		t.Fatalf("RestoreBackupFromS3 PITR failed: %v", err)
	}
	colRestored := cm.GetCollection("accounts")
	if _, ok := colRestored.Get("acc1"); !ok {
		t.Fatalf("expected acc1 after S3 PITR restore")
	}
	if _, ok := colRestored.Get("acc2"); !ok {
		t.Fatalf("expected acc2 after S3 PITR restore to lsnAfterAcc2")
	}
	if _, ok := colRestored.Get("acc3"); ok {
		t.Fatalf("expected acc3 to be excluded by TargetLSN=%d", lsnAfterAcc2)
	}

	// Take a new backup2 at current LSN, advance backup anchor above the old WAL segment, and verify retention prunes old segment!
	store.GetEngine().SetLatestVerifiedBackupLSN(lsnAfterAcc2 + 100)
	if pruned, err := mgr.PruneRetentionNow(context.Background(), time.Now().UTC()); err != nil || pruned == 0 {
		t.Fatalf("expected expired WAL segment <= latestVerifiedBackupLSN to be pruned, got pruned=%d err=%v", pruned, err)
	}
}

func TestFailoverDynamicPromoteLeaseFencingAndSplitBrainRejoinResync(t *testing.T) {
	// Node B (new promoted Primary at Term 2) starts up, has authoritative Term-2 data.
	// Node A (former Primary isolated at Term 1 with divergent un-replicated split-brain data) rejoins as Replica:
	// ReplicaClient MUST detect localTerm(1) < primaryTerm(2), trigger ReplForceSnapshotLSN snapshot resync,
	// wipe divergent Term-1 records, adopt Term=2, and replicate Term-2 writes cleanly!
	certDir := t.TempDir()
	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(certDir, "server.key")
	tlsCert := generateReplTestCert(t, certPath, keyPath)

	// 1. Prepare a snapshot of divergent Old-Primary directory (Term=1, containing "split_brain_ghost")
	oldPrimaryDir := t.TempDir()
	optsOld := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(oldPrimaryDir)
	optsOld.MinFreeDiskBytes = 0
	optsOld.ReplicationEnabled = true
	optsOld.LeaseRequired = true
	if err := store.InitEngine(optsOld); err != nil {
		t.Fatalf("InitEngine oldPrimary: %v", err)
	}
	oldEng := store.GetEngine()
	// Verify lease fencing blocks writes once lease expires
	if err := oldEng.RenewLease(1, "lease-1", 300*time.Millisecond); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	cmOld := store.NewCollectionManager()
	_ = cmOld.InitializeFromDisk()
	colOld := cmOld.GetCollection("orders")
	ghostDoc, _ := bson.Marshal(bson.M{"_id": "split_brain_ghost", "term": 1})
	if err := colOld.Insert("split_brain_ghost", ghostDoc); err != nil {
		t.Fatalf("insert before lease expiry failed: %v", err)
	}
	time.Sleep(350 * time.Millisecond)
	if !oldEng.IsFenced() || !errors.Is(oldEng.CheckWritable(), store.ErrFencedPrimary) {
		t.Fatalf("expected old primary to self-fence with ErrFencedPrimary upon lease expiry!")
	}
	_ = store.CloseEngine()

	// 2. Boot promoted Primary at Term=2 in primaryDir
	primaryDir := t.TempDir()
	optsNew := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(primaryDir)
	optsNew.MinFreeDiskBytes = 0
	optsNew.ReplicationEnabled = true
	if err := store.InitEngine(optsNew); err != nil {
		t.Fatalf("InitEngine newPrimary: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	if err := store.GetEngine().Promote(2, "lease-2", 30*time.Second); err != nil {
		t.Fatalf("Promote to Term 2 failed: %v", err)
	}

	cmPrimary := store.NewCollectionManager()
	_ = cmPrimary.InitializeFromDisk()
	sysCol := cmPrimary.GetCollection(globalconst.SystemCollectionName)
	pwHash, _ := handler.HashPassword("replpass")
	uBytes, _ := bson.Marshal(handler.UserInfo{
		Username:     "repluser",
		PasswordHash: pwHash,
		Permissions:  map[string]string{globalconst.SystemCollectionName: globalconst.PermissionWrite, "*": globalconst.PermissionRead},
	})
	_ = sysCol.Insert(globalconst.UserPrefix+"repluser", uBytes)

	colPrimary := cmPrimary.GetCollection("orders")
	authDoc, _ := bson.Marshal(bson.M{"_id": "authoritative_term2", "term": 2})
	if err := colPrimary.Insert("authoritative_term2", authDoc); err != nil {
		t.Fatalf("Insert authoritative_term2: %v", err)
	}

	mgr := NewManager("async", 2*time.Second, "")
	defer mgr.Close()
	store.GetEngine().SetReplCommitHook(mgr.OnCommitHook)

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
				h := handler.GetConnectionHandlerFromPool(cmPrimary, nil, nil, conn)
				h.ReplStreamer = mgr.ServeReplStream
				h.HandleConnection(conn)
				handler.PutConnectionHandlerToPool(h)
			}(c)
		}
	}()

	// Since store.Engine is a process-wide singleton in unit tests, test the exact server-side
	// ReplForceSnapshotLSN + Term=2 snapshot stream over the real wire protocol!
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	pool := x509.NewCertPool()
	pemBytes, _ := os.ReadFile(certPath)
	pool.AppendCertsFromPEM(pemBytes)
	cConn, err := tls.DialWithDialer(dialer, "tcp", ln.Addr().String(), &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Dial primary: %v", err)
	}
	defer cConn.Close()

	// Verify CmdHello advertises Term = 2 and ServerVersion = 3.2.0
	helloReq, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	_ = protocol.WriteHelloCommand(cConn, helloReq)
	st, _, hData, err := protocol.ReadResponse(cConn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("HELLO failed: %v %v", st, err)
	}
	var sh protocol.ServerHello
	_ = bson.Unmarshal(hData, &sh)
	if sh.Term != 2 || sh.ServerVersion != "3.2.0" {
		t.Fatalf("expected ServerHello Term=2 ServerVersion=3.2.0, got %+v", sh)
	}

	// Authenticate and send ReplForceSnapshotLSN (triggered whenever localTerm=1 < primaryTerm=2)
	_ = protocol.WriteAuthenticateCommand(cConn, "repluser", "replpass")
	if st, msg, _, err := protocol.ReadResponse(cConn); err != nil || st != protocol.StatusOk {
		t.Fatalf("AUTH failed: %v %s %v", st, msg, err)
	}
	_ = protocol.WriteReplStreamCommand(cConn, protocol.ReplForceSnapshotLSN, "rejoining-old-primary")
	if st, msg, _, err := protocol.ReadResponse(cConn); err != nil || st != protocol.StatusOk {
		t.Fatalf("REPL_STREAM failed: %v %s %v", st, msg, err)
	}

	// Read snapshot frame streamed by Term-2 Primary
	var ft [1]byte
	if _, err := readFull(cConn, ft[:]); err != nil || ft[0] != protocol.ReplFrameSnapshot {
		t.Fatalf("expected ReplFrameSnapshot on ReplForceSnapshotLSN, got 0x%x err=%v", ft[0], err)
	}
	var snapHdr [16]byte
	if _, err := readFull(cConn, snapHdr[:]); err != nil {
		t.Fatalf("read snapHdr: %v", err)
	}
	archLen := int64(uint64(snapHdr[8]) | uint64(snapHdr[9])<<8 | uint64(snapHdr[10])<<16 | uint64(snapHdr[11])<<24 |
		uint64(snapHdr[12])<<32 | uint64(snapHdr[13])<<40 | uint64(snapHdr[14])<<48 | uint64(snapHdr[15])<<56)
	snapBytes := make([]byte, archLen)
	if _, err := readFull(cConn, snapBytes); err != nil {
		t.Fatalf("read snapBytes: %v", err)
	}
	_ = cConn.Close()
	_ = ln.Close()
	srvWG.Wait()

	// Now reopen the divergent Old-Primary directory (Term=1 with split_brain_ghost) and apply the received snapshot:
	// MUST wipe split_brain_ghost, converge Term=2, and contain authoritative_term2!
	_ = store.CloseEngine()
	optsRejoin := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(oldPrimaryDir)
	optsRejoin.MinFreeDiskBytes = 0
	optsRejoin.Role = store.RoleReplica
	if err := store.InitEngine(optsRejoin); err != nil {
		t.Fatalf("reopen oldPrimaryDir: %v", err)
	}
	cmRejoin := store.NewCollectionManager()
	_ = cmRejoin.InitializeFromDisk()
	if _, hasGhost := cmRejoin.GetCollection("orders").Get("split_brain_ghost"); !hasGhost {
		t.Fatalf("precondition failed: expected split_brain_ghost before resync")
	}

	snapFile := filepath.Join(t.TempDir(), "resync.tar.zst")
	_ = os.WriteFile(snapFile, snapBytes, 0600)
	if err := store.RestoreBackup(snapFile, store.RestoreOptions{}); err != nil {
		t.Fatalf("RestoreBackup resync failed: %v", err)
	}
	if store.GetEngine().Term() != 2 {
		t.Fatalf("expected rejoined replica Term to converge to 2, got %d", store.GetEngine().Term())
	}
	colConverged := cmRejoin.GetCollection("orders")
	if _, hasGhost := colConverged.Get("split_brain_ghost"); hasGhost {
		t.Fatalf("split-brain ghost record survived timeline resync!")
	}
	if _, hasAuth := colConverged.Get("authoritative_term2"); !hasAuth {
		t.Fatalf("expected authoritative_term2 record after timeline resync!")
	}
}

func TestReplicaClient_BatchApplyAndDrainingCatchUp(t *testing.T) {
	// 1. Unit-verify WaitReplicasCaughtUp wakes connected replicas and waits until ACK reaches targetLSN.
	mgr := NewManager("async", 2*time.Second, "")
	defer mgr.Close()
	sess := &replicaSession{id: "rep-drain-1", notifyCh: make(chan struct{}, 1)}
	sess.appliedLSN.Store(10)
	mgr.mu.Lock()
	mgr.replicas[sess.id] = sess
	mgr.mu.Unlock()

	if mgr.WaitReplicasCaughtUp(25, 40*time.Millisecond) {
		t.Fatal("expected WaitReplicasCaughtUp to return false while replica is behind targetLSN")
	}
	done := make(chan bool, 1)
	go func() {
		done <- mgr.WaitReplicasCaughtUp(25, 2*time.Second)
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case <-sess.notifyCh:
	default:
		t.Fatal("expected WaitReplicasCaughtUp to signal replica notifyCh")
	}
	sess.appliedLSN.Store(25)
	mgr.mu.Lock()
	mgr.ackCond.Broadcast()
	mgr.mu.Unlock()
	if !<-done {
		t.Fatal("expected WaitReplicasCaughtUp to return true once replica ACKed targetLSN")
	}

	// 2. Verify server allows HELLO + AUTH + REPL_STREAM during Suspend("draining") while blocking regular commands.
	srvDir := t.TempDir()
	srvOpts := storage.DefaultPebbleOptions(srvDir)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:            srvDir,
		CacheSizeBytes:     srvOpts.CacheSizeBytes,
		MemTableSizeBytes:  srvOpts.MemTableSizeBytes,
		MaxOpenFiles:       srvOpts.MaxOpenFiles,
		MemoryProfile:      "balanced",
		Role:               store.RolePrimary,
		ReplicationEnabled: true,
	}); err != nil {
		t.Fatalf("InitEngine server: %v", err)
	}
	srvCM := store.NewCollectionManager()
	_ = srvCM.InitializeFromDisk()
	pwHash, _ := handler.HashPassword("drainpass")
	uBytes, _ := bson.Marshal(handler.UserInfo{
		Username:     "drainrepl",
		PasswordHash: pwHash,
		Permissions:  map[string]string{globalconst.SystemCollectionName: globalconst.PermissionWrite},
	})
	if err := srvCM.GetCollection(globalconst.SystemCollectionName).Insert(globalconst.UserPrefix+"drainrepl", uBytes); err != nil {
		t.Fatalf("insert user: %v", err)
	}
	store.GetEngine().Suspend("draining")

	certDir := t.TempDir()
	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(certDir, "server.key")
	tlsCert := generateReplTestCert(t, certPath, keyPath)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	streamStarted := make(chan uint64, 1)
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
				h := handler.GetConnectionHandlerFromPool(srvCM, nil, nil, conn)
				h.ReplStreamer = func(sc net.Conn, fromLSN uint64, _ string) error {
					streamStarted <- fromLSN
					return nil
				}
				h.HandleConnection(conn)
				handler.PutConnectionHandlerToPool(h)
			}(c)
		}
	}()

	pemBytes, _ := os.ReadFile(certPath)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pemBytes)
	helloReq, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Dial: %v", err)
	}
	defer conn.Close()

	// HELLO + AUTH + CmdReplStream MUST succeed during Suspend("draining")!
	_ = protocol.WriteHelloCommand(conn, helloReq)
	if st, msg, _, rErr := protocol.ReadResponse(conn); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("HELLO during draining failed: status=%v msg=%q err=%v", st, msg, rErr)
	}
	_ = protocol.WriteAuthenticateCommand(conn, "drainrepl", "drainpass")
	if st, msg, _, rErr := protocol.ReadResponse(conn); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("AUTH during draining failed: status=%v msg=%q err=%v", st, msg, rErr)
	}
	_ = protocol.WriteReplStreamCommand(conn, 42, "rep-drain-test")
	if st, msg, _, rErr := protocol.ReadResponse(conn); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("REPL_STREAM during draining failed: status=%v msg=%q err=%v", st, msg, rErr)
	}
	select {
	case gotLSN := <-streamStarted:
		if gotLSN != 42 {
			t.Fatalf("expected fromLSN=42, got %d", gotLSN)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for draining REPL_STREAM handler")
	}

	// Normal client commands MUST still be rejected during Suspend("draining")!
	conn2, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Dial conn2: %v", err)
	}
	defer conn2.Close()
	_ = protocol.WriteHelloCommand(conn2, helloReq)
	if st, msg, _, rErr := protocol.ReadResponse(conn2); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("HELLO conn2 during draining failed: status=%v msg=%q err=%v", st, msg, rErr)
	}
	_ = protocol.WriteAuthenticateCommand(conn2, "drainrepl", "drainpass")
	if st, msg, _, rErr := protocol.ReadResponse(conn2); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("AUTH conn2 during draining failed: status=%v msg=%q err=%v", st, msg, rErr)
	}
	_ = protocol.WriteCollectionListCommand(conn2)
	if st, _, _, rErr := protocol.ReadResponse(conn2); rErr != nil || st == protocol.StatusOk {
		t.Fatalf("expected regular command to be rejected during draining, got status=%v err=%v", st, rErr)
	}
	_ = conn.Close()
	_ = conn2.Close()
	_ = ln.Close()
	srvWG.Wait()
	_ = store.CloseEngine()

	// 3. End-to-end verify ReplicaClient greedily coalesces pipelined ReplFrameRecord frames into a single ACK.
	repDir := t.TempDir()
	repOpts := storage.DefaultPebbleOptions(repDir)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:            repDir,
		CacheSizeBytes:     repOpts.CacheSizeBytes,
		MemTableSizeBytes:  repOpts.MemTableSizeBytes,
		MaxOpenFiles:       repOpts.MaxOpenFiles,
		MemoryProfile:      "balanced",
		Role:               store.RoleReplica,
		ReplicationEnabled: true,
	}); err != nil {
		t.Fatalf("InitEngine replica: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()
	repClusterID := store.GetEngine().ClusterID()

	batchLN, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("batch tls.Listen: %v", err)
	}
	defer batchLN.Close()

	ackedLSNs := make(chan uint64, 8)
	var mockWG sync.WaitGroup
	mockWG.Add(1)
	go func() {
		defer mockWG.Done()
		c, aErr := batchLN.Accept()
		if aErr != nil {
			return
		}
		defer c.Close()
		// Consume HELLO
		if _, err := protocol.ReadCommandType(c); err != nil {
			return
		}
		_, _ = protocol.ReadHelloCommand(c)
		shBytes, _ := bson.Marshal(protocol.ServerHello{
			ProtocolVersion: 3,
			ServerVersion:   "3.2.0",
			Term:            1,
			ClusterID:       repClusterID,
			Capabilities:    protocol.ServerCapabilitiesV3,
		})
		_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", shBytes)
		// Consume AUTH
		if _, err := protocol.ReadCommandType(c); err != nil {
			return
		}
		_, _, _ = protocol.ReadAuthenticateCommand(c)
		_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
		// Consume REPL_STREAM
		if _, err := protocol.ReadCommandType(c); err != nil {
			return
		}
		_, _, _ = protocol.ReadReplStreamCommand(c)
		_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)

		// Blast 5 contiguous ReplFrameRecord frames in one contiguous TCP write!
		var wire []byte
		var prevCRC uint32
		for lsn := uint64(1); lsn <= 5; lsn++ {
			raw, crc := store.EncodeReplRecordWithCRC(store.ReplRecord{
				Term:          1,
				LSN:           lsn,
				TimestampNano: int64(lsn),
				PrevCRC32C:    prevCRC,
				Ops:           []store.ReplOp{{Kind: store.ReplOpSet, Key: storage.EncodeDocKey(1, fmt.Sprintf("b%d", lsn)), Value: []byte("ok")}},
			})
			prevCRC = crc
			wire = append(wire, protocol.ReplFrameRecord)
			var hdr [12]byte
			binary.LittleEndian.PutUint64(hdr[0:8], lsn)
			binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(raw)))
			wire = append(wire, hdr[:]...)
			wire = append(wire, raw...)
		}
		_, _ = c.Write(wire)
		for {
			var ack [9]byte
			if _, rErr := readFull(c, ack[:]); rErr != nil {
				return
			}
			if ack[0] == protocol.ReplAckApplied {
				ackedLSNs <- binary.LittleEndian.Uint64(ack[1:9])
			}
		}
	}()

	rc := NewReplicaClient(ReplicaClientConfig{
		PrimaryAddr: batchLN.Addr().String(),
		Username:    "drainrepl",
		Password:    "drainpass",
		CertPath:    certPath,
		ServerName:  "localhost",
		ReplicaID:   "rep-batch-test",
	}, nil)
	rc.Start()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && store.GetEngine().LastLSN() < 5 {
		time.Sleep(15 * time.Millisecond)
	}
	rc.Close()
	_ = batchLN.Close()
	mockWG.Wait()
	if got := store.GetEngine().LastLSN(); got != 5 {
		t.Fatalf("expected replica LastLSN=5 after pipelined batch apply, got %d", got)
	}
	close(ackedLSNs)
	var lastAck uint64
	for a := range ackedLSNs {
		lastAck = a
	}
	if lastAck != 5 {
		t.Fatalf("expected replica to ACK LSN 5, got %d", lastAck)
	}
}
