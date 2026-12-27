package chaos

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func buildServerBinary(t *testing.T, outDir string) string {
	t.Helper()
	binName := "lunadb-server"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(outDir, binName)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", binPath, ".")
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build lunadb-server failed: %v\n%s", err, string(out))
	}
	return binPath
}

func generateSelfSignedCert(t *testing.T, certPath, keyPath, commonName string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-1 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(certPath), 0750); err != nil {
		t.Fatalf("MkdirAll cert dir: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	// Atomic write so hot-reloader never sees a half-written cert/key pair
	tmpKey := keyPath + ".tmp"
	tmpCert := certPath + ".tmp"
	if err := os.WriteFile(tmpKey, keyPEM, 0600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	if err := os.WriteFile(tmpCert, certPEM, 0644); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.Rename(tmpKey, keyPath); err != nil {
		t.Fatalf("rename key: %v", err)
	}
	if err := os.Rename(tmpCert, certPath); err != nil {
		t.Fatalf("rename cert: %v", err)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startServerProcess(t *testing.T, binPath, workDir string, port int, extraEnv []string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(binPath)
	cmd.Dir = workDir
	env := append(os.Environ(),
		fmt.Sprintf("LUNADB_PORT=127.0.0.1:%d", port),
		"LUNADB_DATA_DIR="+filepath.Join(workDir, "data"),
		"LUNADB_ROOT_PASSWORD=chaosrootpass",
		"LUNADB_ADMIN_PASSWORD=chaosadminpass",
		"LUNADB_MIN_FREE_DISK_MB=0",
		"LUNADB_LOG_LEVEL=warn",
	)
	env = append(env, extraEnv...)
	cmd.Env = env
	if err := cmd.Start(); err != nil {
		t.Fatalf("start lunadb-server: %v", err)
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 300 * time.Millisecond}, "tcp", addr, &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
		})
		if err == nil {
			_ = conn.Close()
			return cmd
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_, _ = cmd.Process.Wait()
	t.Fatalf("lunadb-server on %s failed to become ready within 10s", addr)
	return nil
}

func dialAndAuth(t *testing.T, addr, user, pass string, sendHello bool) *tls.Conn {
	t.Helper()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", addr, &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
	})
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	if sendHello {
		hb, _ := bson.Marshal(protocol.ClientHello{
			ProtocolVersion: 3,
			ClientName:      "chaos-test",
			Capabilities:    protocol.ServerCapabilitiesV3,
		})
		if err := protocol.WriteHelloCommand(conn, hb); err != nil {
			_ = conn.Close()
			t.Fatalf("WriteHelloCommand: %v", err)
		}
		if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
			_ = conn.Close()
			t.Fatalf("Hello failed: st=%v msg=%q err=%v", st, msg, err)
		}
	}
	if err := protocol.WriteAuthenticateCommand(conn, user, pass); err != nil {
		_ = conn.Close()
		t.Fatalf("WriteAuthenticateCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		_ = conn.Close()
		t.Fatalf("Auth failed: st=%v msg=%q err=%v", st, msg, err)
	}
	return conn
}

func TestChaosSIGKILLCrashRecoveryDurability(t *testing.T) {
	workDir := t.TempDir()
	binPath := buildServerBinary(t, workDir)
	generateSelfSignedCert(t, filepath.Join(workDir, "certificates", "server.crt"), filepath.Join(workDir, "certificates", "server.key"), "localhost")

	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)

	var ackedMu sync.Mutex
	ackedDocs := make(map[string]int64)
	var seq atomic.Int64

	// Run 3 violent SIGKILL crash-recovery cycles under active concurrent ACID write load!
	for cycle := 1; cycle <= 3; cycle++ {
		cmd := startServerProcess(t, binPath, workDir, port, nil)

		if cycle == 1 {
			setupConn := dialAndAuth(t, addr, "root", "chaosrootpass", true)
			_ = protocol.WriteCollectionCreateCommand(setupConn, "ledger")
			_, _, _, _ = protocol.ReadResponse(setupConn)
			specBytes, _ := bson.Marshal(bson.M{"name": "seq", "fields": []bson.M{{"field": "seq", "direction": "asc"}}})
			_ = protocol.WriteIndexCreateExCommand(setupConn, "ledger", specBytes)
			_, _, _, _ = protocol.ReadResponse(setupConn)
			_ = setupConn.Close()
		}

		stopWorkers := make(chan struct{})
		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{
					MinVersion:         tls.VersionTLS12,
					InsecureSkipVerify: true,
				})
				if err != nil {
					return
				}
				defer c.Close()
				hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
				if err := protocol.WriteHelloCommand(c, hb); err != nil {
					return
				}
				if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
					return
				}
				if err := protocol.WriteAuthenticateCommand(c, "admin", "chaosadminpass"); err != nil {
					return
				}
				if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
					return
				}
				for {
					select {
					case <-stopWorkers:
						return
					default:
					}
					n := seq.Add(1)
					key := fmt.Sprintf("c%d-w%d-%06d", cycle, workerID, n)
					docBytes, _ := bson.Marshal(bson.M{"_id": key, "seq": n, "cycle": cycle})

					if n%3 == 0 {
						// ACID Transaction path
						if err := protocol.WriteBeginExCommand(c, nil); err != nil {
							return
						}
						if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
							return
						}
						if err := protocol.WriteCollectionItemSetCommand(c, "ledger", key, docBytes); err != nil {
							return
						}
						if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
							return
						}
						if err := protocol.WriteCommitCommand(c); err != nil {
							return
						}
						if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
							return
						}
					} else {
						// Direct Set path
						if err := protocol.WriteCollectionItemSetCommand(c, "ledger", key, docBytes); err != nil {
							return
						}
						if st, _, _, err := protocol.ReadResponse(c); err != nil || st != protocol.StatusOk {
							return
						}
					}

					// Server sent StatusOk -> MUST survive an immediate SIGKILL!
					ackedMu.Lock()
					ackedDocs[key] = n
					ackedMu.Unlock()
				}
			}(w)
		}

		// Let concurrent writers hammer disk for 250ms, then execute violent SIGKILL mid-load!
		time.Sleep(250 * time.Millisecond)
		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("cycle %d SIGKILL failed: %v", cycle, err)
		}
		_, _ = cmd.Process.Wait()
		close(stopWorkers)
		wg.Wait()
	}

	// Restart server after 3 violent SIGKILLs and verify ZERO lost ACK'd commits and ZERO corruption!
	verifyCmd := startServerProcess(t, binPath, workDir, port, nil)
	defer func() {
		_ = verifyCmd.Process.Kill()
		_, _ = verifyCmd.Process.Wait()
	}()

	conn := dialAndAuth(t, addr, "admin", "chaosadminpass", true)
	defer conn.Close()

	ackedMu.Lock()
	totalAcked := len(ackedDocs)
	ackedMu.Unlock()
	if totalAcked < 15 {
		t.Fatalf("expected at least 15 ACK'd writes across 3 SIGKILL cycles, got %d", totalAcked)
	}

	for k, expectedSeq := range ackedDocs {
		if err := protocol.WriteCollectionItemGetCommand(conn, "ledger", k); err != nil {
			t.Fatalf("Get %s write failed: %v", k, err)
		}
		st, msg, data, err := protocol.ReadResponse(conn)
		if err != nil || st != protocol.StatusOk {
			t.Fatalf("DURABILITY VIOLATION! ACK'd key %s lost after SIGKILL: st=%v msg=%q err=%v", k, st, msg, err)
		}
		var doc bson.M
		if err := bson.Unmarshal(data, &doc); err != nil {
			t.Fatalf("CORRUPTION! ACK'd key %s failed BSON unmarshal: %v", k, err)
		}
		if doc["seq"] != expectedSeq {
			t.Fatalf("DATA MISMATCH on %s: expected seq=%d, got %v", k, expectedSeq, doc["seq"])
		}
	}

	// Also verify secondary index integrity via COUNT(*)
	qBytes, _ := bson.Marshal(bson.M{"count": true, "filter": bson.M{"field": "seq", "op": ">=", "value": int64(1)}})
	if err := protocol.WriteCollectionQueryCommand(conn, "ledger", qBytes); err != nil {
		t.Fatalf("WriteCollectionQueryCommand: %v", err)
	}
	st, msg, data, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("index COUNT query failed after crash recovery: st=%v msg=%q err=%v", st, msg, err)
	}
	var qRes bson.M
	_ = bson.Unmarshal(data, &qRes)
	cnt := qRes["results"].(bson.M)["count"]
	var cntInt int64
	switch v := cnt.(type) {
	case int32:
		cntInt = int64(v)
	case int64:
		cntInt = v
	}
	if cntInt < int64(totalAcked) {
		t.Fatalf("INDEX CORRUPTION! indexed count %d < totalAcked %d", cntInt, totalAcked)
	}
	t.Logf("SIGKILL chaos durability verified: %d/%d ACK'd commits survived 3 violent crashes (indexed=%d)", totalAcked, totalAcked, cntInt)
}

func TestChaosPrimaryReplicaLiveStreamingAndReadOnlyRejection(t *testing.T) {
	baseDir := t.TempDir()
	binPath := buildServerBinary(t, baseDir)

	primDir := filepath.Join(baseDir, "primary")
	repDir := filepath.Join(baseDir, "replica")
	generateSelfSignedCert(t, filepath.Join(primDir, "certificates", "server.crt"), filepath.Join(primDir, "certificates", "server.key"), "localhost")
	generateSelfSignedCert(t, filepath.Join(repDir, "certificates", "server.crt"), filepath.Join(repDir, "certificates", "server.key"), "localhost")

	primPort := freePort(t)
	repPort := freePort(t)
	primAddr := fmt.Sprintf("127.0.0.1:%d", primPort)
	repAddr := fmt.Sprintf("127.0.0.1:%d", repPort)

	// 1. Start Primary and write bootstrap seed docs BEFORE replica joins (tests Checkpoint() bootstrap!)
	primCmd := startServerProcess(t, binPath, primDir, primPort, []string{
		"LUNADB_ROLE=primary",
		"LUNADB_REPL_ENABLED=true",
		"LUNADB_REPL_SYNC_MODE=semi_sync",
	})
	defer func() {
		_ = primCmd.Process.Kill()
		_, _ = primCmd.Process.Wait()
	}()

	pConn := dialAndAuth(t, primAddr, "root", "chaosrootpass", true)
	defer pConn.Close()

	_ = protocol.WriteCollectionCreateCommand(pConn, "orders")
	_, _, _, _ = protocol.ReadResponse(pConn)
	seedDoc, _ := bson.Marshal(bson.M{"_id": "ord-seed", "total": int64(100), "stage": "bootstrap"})
	_ = protocol.WriteCollectionItemSetCommand(pConn, "orders", "ord-seed", seedDoc)
	if st, msg, _, _ := protocol.ReadResponse(pConn); st != protocol.StatusOk {
		t.Fatalf("primary seed write failed: %v %s", st, msg)
	}

	// 2. Start Replica pointing at Primary
	repCmd := startServerProcess(t, binPath, repDir, repPort, []string{
		"LUNADB_ROLE=replica",
		"LUNADB_PRIMARY_ADDR=" + primAddr,
		"LUNADB_REPL_USER=root",
		"LUNADB_REPL_PASSWORD=chaosrootpass",
		"LUNADB_REPL_INSECURE_SKIP_VERIFY=true",
	})
	defer func() {
		_ = repCmd.Process.Kill()
		_, _ = repCmd.Process.Wait()
	}()

	// Wait until Replica bootstraps _system & orders from Primary snapshot
	var rConn *tls.Conn
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: 1 * time.Second}, "tcp", repAddr, &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
		})
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
		_ = protocol.WriteHelloCommand(c, hb)
		_, _, _, _ = protocol.ReadResponse(c)
		_ = protocol.WriteAuthenticateCommand(c, "admin", "chaosadminpass")
		if st, _, _, err := protocol.ReadResponse(c); err == nil && st == protocol.StatusOk {
			_ = protocol.WriteCollectionItemGetCommand(c, "orders", "ord-seed")
			if stG, _, _, errG := protocol.ReadResponse(c); errG == nil && stG == protocol.StatusOk {
				rConn = c
				break
			}
		}
		_ = c.Close()
		time.Sleep(150 * time.Millisecond)
	}
	if rConn == nil {
		t.Fatalf("replica failed to bootstrap ord-seed from primary within 10s")
	}
	defer rConn.Close()

	// 3. Write live doc on Primary and confirm streaming replication reaches Replica!
	liveDoc, _ := bson.Marshal(bson.M{"_id": "ord-live", "total": int64(250), "stage": "streamed"})
	_ = protocol.WriteCollectionItemSetCommand(pConn, "orders", "ord-live", liveDoc)
	if st, msg, _, _ := protocol.ReadResponse(pConn); st != protocol.StatusOk {
		t.Fatalf("primary live write failed: %v %s", st, msg)
	}

	replicated := false
	for i := 0; i < 40; i++ {
		_ = protocol.WriteCollectionItemGetCommand(rConn, "orders", "ord-live")
		st, _, data, err := protocol.ReadResponse(rConn)
		if err == nil && st == protocol.StatusOk {
			var doc bson.M
			_ = bson.Unmarshal(data, &doc)
			if doc["total"] == int64(250) {
				replicated = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !replicated {
		t.Fatalf("live write ord-live did not replicate to replica within 4s")
	}

	// 4. Attempting a write on Replica MUST fail with StatusError + ERR_READ_ONLY_REPLICA!
	badDoc, _ := bson.Marshal(bson.M{"_id": "illegal", "v": 1})
	_ = protocol.WriteCollectionItemSetCommand(rConn, "orders", "illegal", badDoc)
	st, msg, errData, err := protocol.ReadResponse(rConn)
	if err != nil {
		t.Fatalf("ReadResponse on replica write failed: %v", err)
	}
	if st != protocol.StatusError {
		t.Fatalf("expected StatusError on replica write, got status=%v msg=%q", st, msg)
	}
	var se protocol.StructuredError
	if err := bson.Unmarshal(errData, &se); err != nil || se.Code != protocol.ErrCodeReadOnlyReplica {
		t.Fatalf("expected structured error %s, got %+v (err=%v, msg=%q)", protocol.ErrCodeReadOnlyReplica, se, err, msg)
	}
}

func TestChaosEndToEndPITRRecovery(t *testing.T) {
	workDir := t.TempDir()
	binPath := buildServerBinary(t, workDir)
	generateSelfSignedCert(t, filepath.Join(workDir, "certificates", "server.crt"), filepath.Join(workDir, "certificates", "server.key"), "localhost")

	walDir := filepath.Join(workDir, "wal_archive")
	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)

	cmd := startServerProcess(t, binPath, workDir, port, []string{
		"LUNADB_WAL_ARCHIVE_DIR=" + walDir,
	})

	conn := dialAndAuth(t, addr, "root", "chaosrootpass", true)
	_ = protocol.WriteCollectionCreateCommand(conn, "pitr_col")
	_, _, _, _ = protocol.ReadResponse(conn)

	// Base doc before backup
	b0, _ := bson.Marshal(bson.M{"_id": "base", "step": 0})
	_ = protocol.WriteCollectionItemSetCommand(conn, "pitr_col", "base", b0)
	_, _, _, _ = protocol.ReadResponse(conn)

	// Take online .tar.zst backup
	_ = protocol.WriteBackupCommand(conn)
	stB, msgB, _, errB := protocol.ReadResponse(conn)
	if errB != nil || stB != protocol.StatusOk {
		t.Fatalf("Backup failed: st=%v msg=%q err=%v", stB, msgB, errB)
	}
	// Extract backup filename from "Saved as '<name>'."
	startIdx := strings.Index(msgB, "'")
	endIdx := strings.LastIndex(msgB, "'")
	if startIdx < 0 || endIdx <= startIdx {
		t.Fatalf("unexpected backup message: %q", msgB)
	}
	backupName := msgB[startIdx+1 : endIdx]
	backupPath := filepath.Join(workDir, "backups", backupName)

	// Insert doc_t1, capture T1, pause, insert doc_t2 (the accidental mutation to undo!)
	b1, _ := bson.Marshal(bson.M{"_id": "doc_t1", "step": 1})
	_ = protocol.WriteCollectionItemSetCommand(conn, "pitr_col", "doc_t1", b1)
	_, _, _, _ = protocol.ReadResponse(conn)

	time.Sleep(150 * time.Millisecond)
	targetTime := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(150 * time.Millisecond)

	b2, _ := bson.Marshal(bson.M{"_id": "doc_t2", "step": 2})
	_ = protocol.WriteCollectionItemSetCommand(conn, "pitr_col", "doc_t2", b2)
	_, _, _, _ = protocol.ReadResponse(conn)
	_ = conn.Close()

	// Graceful stop so PITR archiver flushes final .lwal.zst segment.
	// On Windows, Process.Signal(os.Interrupt) returns EWINDOWS; wait past the 2s PITR archiver tick and terminate.
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		time.Sleep(2400 * time.Millisecond)
		_ = cmd.Process.Kill()
	}
	_, _ = cmd.Process.Wait()

	// Restart with boot-time PITR restore to targetTime!
	cmd2 := startServerProcess(t, binPath, workDir, port, []string{
		"LUNADB_WAL_ARCHIVE_DIR=" + walDir,
		"LUNADB_RESTORE_FILE=" + backupPath,
		"LUNADB_RESTORE_TARGET_TIME=" + targetTime,
	})
	defer func() {
		_ = cmd2.Process.Kill()
		_, _ = cmd2.Process.Wait()
	}()

	conn2 := dialAndAuth(t, addr, "root", "chaosrootpass", true)
	defer conn2.Close()

	_ = protocol.WriteCollectionItemGetCommand(conn2, "pitr_col", "base")
	if st, _, _, _ := protocol.ReadResponse(conn2); st != protocol.StatusOk {
		t.Fatalf("expected 'base' doc after PITR restore, got %v", st)
	}
	_ = protocol.WriteCollectionItemGetCommand(conn2, "pitr_col", "doc_t1")
	if st, _, _, _ := protocol.ReadResponse(conn2); st != protocol.StatusOk {
		t.Fatalf("expected 'doc_t1' doc after PITR restore, got %v", st)
	}
	_ = protocol.WriteCollectionItemGetCommand(conn2, "pitr_col", "doc_t2")
	if st, _, _, _ := protocol.ReadResponse(conn2); st != protocol.StatusNotFound {
		t.Fatalf("expected 'doc_t2' to be rolled back by PITR target time, got %v", st)
	}
	if _, err := os.Stat(backupPath + ".restored"); err != nil {
		t.Fatalf("expected boot-time backup renamed to .restored: %v", err)
	}
}

func buildAPIBinary(t *testing.T, outDir string) string {
	t.Helper()
	bin := filepath.Join(outDir, "lunadb-api")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "../../cmd/api")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build lunadb-api for chaos test: %v\n%s", err, string(out))
	}
	return bin
}

func TestChaosHotTLSReloadMetricsFastAuthAndHTTP2Gateway(t *testing.T) {
	workDir := t.TempDir()
	binPath := buildServerBinary(t, workDir)
	apiBinPath := buildAPIBinary(t, workDir)
	certPath := filepath.Join(workDir, "certificates", "server.crt")
	keyPath := filepath.Join(workDir, "certificates", "server.key")
	generateSelfSignedCert(t, certPath, keyPath, "cert-v1")

	port := freePort(t)
	metricsPort := freePort(t)
	httpPort := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)
	httpAddr := fmt.Sprintf("127.0.0.1:%d", httpPort)

	cmd := startServerProcess(t, binPath, workDir, port, []string{
		"LUNADB_METRICS_ADDR=" + metricsAddr,
	})
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()

	// Launch decoupled standalone cmd/api (lunadb-api) subprocess connected over TLS to lunadb-server!
	apiCmd := exec.Command(apiBinPath)
	apiCmd.Dir = workDir
	apiCmd.Env = append(os.Environ(),
		"LUNADB_API_LISTEN_ADDR="+httpAddr,
		"LUNADB_API_TLS_CERT="+certPath,
		"LUNADB_API_TLS_KEY="+keyPath,
		"LUNADB_API_UPSTREAM_HOST=127.0.0.1",
		fmt.Sprintf("LUNADB_API_UPSTREAM_PORT=%d", port),
		"LUNADB_API_UPSTREAM_CA="+certPath,
		"LUNADB_API_UPSTREAM_INSECURE=true",
		"LUNADB_API_POOL_SIZE=16",
		"LUNADB_API_LOG_LEVEL=warn",
	)
	if err := apiCmd.Start(); err != nil {
		t.Fatalf("failed to start standalone lunadb-api subprocess: %v", err)
	}
	defer func() {
		_ = apiCmd.Process.Kill()
		_, _ = apiCmd.Process.Wait()
	}()
	// Wait for standalone lunadb-api TCP listener
	apiDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(apiDeadline) {
		if c, dErr := net.DialTimeout("tcp", httpAddr, 100*time.Millisecond); dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 1. Verify /healthz, /readyz, and /metrics (Prometheus exposition)
	respH, err := http.Get("http://" + metricsAddr + "/healthz")
	if err != nil || respH.StatusCode != 200 {
		t.Fatalf("/healthz failed: err=%v resp=%v", err, respH)
	}
	_ = respH.Body.Close()

	respR, err := http.Get("http://" + metricsAddr + "/readyz")
	if err != nil || respR.StatusCode != 200 {
		t.Fatalf("/readyz failed: err=%v resp=%v", err, respR)
	}
	_ = respR.Body.Close()

	respM, err := http.Get("http://" + metricsAddr + "/metrics")
	if err != nil || respM.StatusCode != 200 {
		t.Fatalf("/metrics failed: err=%v resp=%v", err, respM)
	}
	metricsBody, _ := io.ReadAll(respM.Body)
	_ = respM.Body.Close()
	if !strings.Contains(string(metricsBody), "lunadb_storage_last_lsn") {
		t.Fatalf("/metrics missing lunadb_storage_last_lsn")
	}

	// 2. Fast-Auth: Issue HMAC token via CmdTokenIssue, authenticate fresh conn via CmdAuthToken
	c1 := dialAndAuth(t, addr, "admin", "chaosadminpass", true)
	if c1.ConnectionState().PeerCertificates[0].Subject.CommonName != "cert-v1" {
		t.Fatalf("expected initial TLS cert CN=cert-v1, got %s", c1.ConnectionState().PeerCertificates[0].Subject.CommonName)
	}
	_ = protocol.WriteTokenIssueCommand(c1, 300)
	stT, msgT, dataT, errT := protocol.ReadResponse(c1)
	if errT != nil || stT != protocol.StatusOk {
		t.Fatalf("TokenIssue failed: st=%v msg=%q err=%v", stT, msgT, errT)
	}
	var tokDoc bson.M
	_ = bson.Unmarshal(dataT, &tokDoc)
	sessionTok := tokDoc["token"].(string)
	_ = c1.Close()

	c2, err := tls.Dial("tcp", addr, &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true})
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	hb2, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	if err := protocol.WriteHelloCommand(c2, hb2); err != nil {
		t.Fatalf("hello c2: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(c2); err != nil || st != protocol.StatusOk {
		t.Fatalf("hello c2 failed: st=%v msg=%q err=%v", st, msg, err)
	}
	_ = protocol.WriteAuthTokenCommand(c2, sessionTok)
	if st, msg, _, err := protocol.ReadResponse(c2); err != nil || st != protocol.StatusOk {
		t.Fatalf("AuthToken failed: st=%v msg=%q err=%v", st, msg, err)
	}
	_ = c2.Close()

	// 3. HTTP/2 Edge Gateway: POST /v1/auth/token -> Bearer -> POST /v1/rpc (set, get) -> POST /v1/query
	httpClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true},
			ForceAttemptHTTP2: true,
		},
	}
	tokenReqBody := `{"username":"admin","password":"chaosadminpass","ttl_seconds":300}`
	tokResp, err := httpClient.Post("https://"+httpAddr+"/v1/auth/token", "application/json", strings.NewReader(tokenReqBody))
	if err != nil || tokResp.StatusCode != 200 {
		t.Fatalf("HTTP/2 /v1/auth/token failed: err=%v resp=%v", err, tokResp)
	}
	var tokJSON map[string]any
	_ = json.NewDecoder(tokResp.Body).Decode(&tokJSON)
	_ = tokResp.Body.Close()
	bearer := tokJSON["token"].(string)

	setBody := `{"op":"set","collection":"edge_items","key":"e1","doc":{"title":"Cloudflare Worker Ready","score":99}}`
	reqSet, _ := http.NewRequest(http.MethodPost, "https://"+httpAddr+"/v1/rpc", bytes.NewBufferString(setBody))
	reqSet.Header.Set("Authorization", "Bearer "+bearer)
	reqSet.Header.Set("Content-Type", "application/json")
	setResp, err := httpClient.Do(reqSet)
	if err != nil || setResp.StatusCode != 200 {
		t.Fatalf("HTTP/2 /v1/rpc set failed: err=%v resp=%v", err, setResp)
	}
	_ = setResp.Body.Close()

	qBody := `{"collection":"edge_items","query":{"filter":{"field":"score","op":"=","value":99}}}`
	reqQ, _ := http.NewRequest(http.MethodPost, "https://"+httpAddr+"/v1/query", bytes.NewBufferString(qBody))
	reqQ.Header.Set("Authorization", "Bearer "+bearer)
	reqQ.Header.Set("Content-Type", "application/json")
	qResp, err := httpClient.Do(reqQ)
	if err != nil || qResp.StatusCode != 200 {
		t.Fatalf("HTTP/2 /v1/query failed: err=%v resp=%v", err, qResp)
	}
	var qJSON map[string]any
	_ = json.NewDecoder(qResp.Body).Decode(&qJSON)
	_ = qResp.Body.Close()
	if resArr, ok := qJSON["results"].([]any); !ok || len(resArr) != 1 {
		t.Fatalf("unexpected HTTP/2 query results: %+v", qJSON)
	}

	// 4. Hot TLS cert rotation (zero downtime, zero restart): replace cert with CN=cert-v2 and verify!
	time.Sleep(1100 * time.Millisecond) // Ensure filesystem mtime advances cleanly on 1s filesystems
	generateSelfSignedCert(t, certPath, keyPath, "cert-v2")

	// Wait up to 8s for mtime hot-reloader (5s interval) to swap cert live
	rotated := false
	for i := 0; i < 40; i++ {
		cCheck, dErr := tls.Dial("tcp", addr, &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true})
		if dErr == nil {
			cn := cCheck.ConnectionState().PeerCertificates[0].Subject.CommonName
			_ = cCheck.Close()
			if cn == "cert-v2" {
				rotated = true
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !rotated {
		t.Fatalf("TLS certificate did not hot-reload to CN=cert-v2 without restart")
	}
}
