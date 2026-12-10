package obs

import (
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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func generateTestCert(t *testing.T, certPath, keyPath, commonName string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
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
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := os.MkdirAll(filepath.Dir(certPath), 0750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(certPath, certPEM, 0644); err != nil {
		t.Fatalf("WriteFile cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}
}

func TestAdminServerMetricsHealthzAndReadyz(t *testing.T) {
	var ready atomic.Bool
	var diskRO atomic.Bool
	var lastLSN atomic.Uint64
	ready.Store(true)
	lastLSN.Store(42)

	srv, err := StartAdminServer("127.0.0.1:0", func() EngineMetricsSnapshot {
		return EngineMetricsSnapshot{
			Ready:              ready.Load(),
			Role:               "primary",
			ClusterID:          "cluster-obs-test",
			LastLSN:            lastLSN.Load(),
			ActiveTransactions: 3,
			CommitLogEntries:   17,
			DiskReadOnly:       diskRO.Load(),
			FreeDiskBytes:      1024 * 1024 * 1024,
			ConnectedReplicas:  2,
			ReplicaAppliedLSN:  40,
		}
	})
	if err != nil {
		t.Fatalf("StartAdminServer: %v", err)
	}
	defer func() { _ = srv.Close() }()

	baseURL := "http://" + srv.Addr()

	// 1. /healthz
	resp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	var hz map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&hz)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hz["status"] != "ok" {
		t.Fatalf("unexpected /healthz response: status=%d body=%+v", resp.StatusCode, hz)
	}

	// 2. /readyz -> 200 when ready and writable
	resp, err = http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	var rz EngineMetricsSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&rz)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !rz.Ready || rz.ClusterID != "cluster-obs-test" {
		t.Fatalf("unexpected /readyz healthy response: status=%d snap=%+v", resp.StatusCode, rz)
	}

	// 3. /readyz -> 503 when DiskReadOnly or !Ready
	diskRO.Store(true)
	resp, err = http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (diskRO): %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when DiskReadOnly=true, got %d", resp.StatusCode)
	}
	diskRO.Store(false)
	ready.Store(false)
	resp, err = http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (!ready): %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Ready=false, got %d", resp.StatusCode)
	}
	ready.Store(true)

	// 4. /metrics -> valid Prometheus format reflecting live counter increments
	beforeCmds := Global.TotalCommands.Load()
	Global.TotalCommands.Add(7)
	Global.MVCCConflicts.Add(2)
	Global.UniqueViolations.Add(1)
	Global.AuthTokenSuccesses.Add(5)
	lastLSN.Store(99)

	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	body := string(bodyBytes)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/plain") {
		t.Fatalf("expected Prometheus text/plain Content-Type, got %q", resp.Header.Get("Content-Type"))
	}
	expectedSnippets := []string{
		"# TYPE lunadb_commands_total counter",
		fmt.Sprintf("lunadb_commands_total %d", beforeCmds+7),
		"lunadb_storage_last_lsn 99",
		"lunadb_storage_active_transactions 3",
		"lunadb_storage_commit_log_entries 17",
		"lunadb_repl_connected_replicas 2",
		"lunadb_repl_applied_lsn 40",
		"lunadb_storage_disk_readonly 0",
		"lunadb_process_goroutines ",
		"lunadb_process_heap_alloc_bytes ",
	}
	for _, want := range expectedSnippets {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing expected snippet %q\nbody:\n%s", want, body)
		}
	}
}

func TestTLSReloaderHotReloadAndCorruptResilience(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	generateTestCert(t, certPath, keyPath, "cn-initial")

	rel, err := NewTLSReloader(certPath, keyPath, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewTLSReloader: %v", err)
	}
	defer rel.Close()

	getCN := func() string {
		c, gErr := rel.GetCertificate(&tls.ClientHelloInfo{})
		if gErr != nil {
			t.Fatalf("GetCertificate: %v", gErr)
		}
		leaf, pErr := x509.ParseCertificate(c.Certificate[0])
		if pErr != nil {
			t.Fatalf("ParseCertificate: %v", pErr)
		}
		return leaf.Subject.CommonName
	}

	if cn := getCN(); cn != "cn-initial" {
		t.Fatalf("expected initial CN=cn-initial, got %q", cn)
	}
	if rel.ReloadCount() != 1 {
		t.Fatalf("expected initial ReloadCount=1, got %d", rel.ReloadCount())
	}

	// Replace certificate on disk with updated mtime and verify automatic watchLoop hot reload.
	generateTestCert(t, certPath, keyPath, "cn-rotated")
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(certPath, future, future)
	_ = os.Chtimes(keyPath, future, future)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if getCN() == "cn-rotated" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if cn := getCN(); cn != "cn-rotated" {
		t.Fatalf("expected automatic hot-reload to CN=cn-rotated, got %q", cn)
	}
	if rel.ReloadCount() < 2 {
		t.Fatalf("expected ReloadCount >= 2, got %d", rel.ReloadCount())
	}

	// Corrupt certificate on disk: Reload() must fail cleanly while GetCertificate keeps serving cn-rotated!
	if err := os.WriteFile(certPath, []byte("NOT A VALID PEM CERTIFICATE"), 0644); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	future2 := future.Add(2 * time.Second)
	_ = os.Chtimes(certPath, future2, future2)
	if err := rel.Reload(); err == nil {
		t.Fatalf("expected Reload() to fail on corrupted certificate")
	}
	// Let background watcher also observe corrupt file without crashing or clearing valid cert.
	time.Sleep(150 * time.Millisecond)
	if cn := getCN(); cn != "cn-rotated" {
		t.Fatalf("corrupt cert must NOT overwrite previously valid certificate; got %q", cn)
	}
}

func TestRotatingFileWriterRotationMaxBackupsAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "lunadb.log")

	const maxBytes = 128
	const maxBackups = 3
	w, err := NewRotatingFileWriter(logPath, maxBytes, maxBackups)
	if err != nil {
		t.Fatalf("NewRotatingFileWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Write concurrently from 8 goroutines to trigger multiple rotations safely under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				line := fmt.Sprintf(`{"worker":%d,"seq":%d,"msg":"rotation-stress-payload"}`+"\n", id, i)
				if n, wErr := w.Write([]byte(line)); wErr != nil || n != len(line) {
					t.Errorf("Write failed: n=%d err=%v", n, wErr)
				}
			}
		}(g)
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Base file and .1 .. .3 backups should exist; .4 MUST NOT exist!
	for _, p := range []string{logPath, logPath + ".1", logPath + ".2", logPath + ".3"} {
		fi, sErr := os.Stat(p)
		if sErr != nil {
			t.Fatalf("expected rotated file %s to exist: %v", filepath.Base(p), sErr)
		}
		if fi.Size() == 0 {
			t.Fatalf("expected non-empty rotated file %s", filepath.Base(p))
		}
	}
	if _, err := os.Stat(logPath + ".4"); !os.IsNotExist(err) {
		t.Fatalf("expected %s.4 not to exist (maxBackups=%d), err=%v", logPath, maxBackups, err)
	}
}
