package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestLoadAPIConfigPrecedenceAndValidation(t *testing.T) {
	t.Setenv("LUNADB_API_LISTEN_ADDR", "127.0.0.1:9443")
	t.Setenv("LUNADB_API_UPSTREAM_HOST", "db.internal")
	t.Setenv("LUNADB_API_UPSTREAM_PORT", "6876")
	t.Setenv("LUNADB_API_POOL_SIZE", "64")
	t.Setenv("LUNADB_API_CORS_ORIGINS", "https://a.example.com, https://b.example.com")
	t.Setenv("LUNADB_API_LOG_LEVEL", "warn")
	t.Setenv("LUNADB_API_REQUEST_TIMEOUT", "45s")

	// Env overrides defaults
	cfg, err := LoadAPIConfig(nil)
	if err != nil {
		t.Fatalf("LoadAPIConfig(env): %v", err)
	}
	if cfg.ListenAddr != "127.0.0.1:9443" || cfg.UpstreamHost != "db.internal" || cfg.UpstreamPort != 6876 || cfg.PoolSize != 64 {
		t.Fatalf("unexpected env config: %+v", cfg)
	}
	if cfg.LogLevel != slog.LevelWarn || cfg.RequestTimeout != 45*time.Second || len(cfg.CORSOrigins) != 2 {
		t.Fatalf("unexpected env extras: %+v", cfg)
	}

	// CLI flags override env vars
	cfg2, err := LoadAPIConfig([]string{
		"-listen", "127.0.0.1:18443",
		"-upstream-host", "127.0.0.1",
		"-upstream-port", "5876",
		"-pool-size", "16",
		"-cors-origins", "*",
		"-log-level", "debug",
		"-tls-disabled",
	})
	if err != nil {
		t.Fatalf("LoadAPIConfig(flags): %v", err)
	}
	if cfg2.ListenAddr != "127.0.0.1:18443" || cfg2.UpstreamHost != "127.0.0.1" || cfg2.UpstreamPort != 5876 ||
		cfg2.PoolSize != 16 || !cfg2.TLSDisabled || cfg2.LogLevel != slog.LevelDebug || len(cfg2.CORSOrigins) != 1 || cfg2.CORSOrigins[0] != "*" {
		t.Fatalf("unexpected flag override config: %+v", cfg2)
	}

	// Invalid inputs rejected cleanly
	if _, err := LoadAPIConfig([]string{"-upstream-port", "99999"}); err == nil {
		t.Fatalf("expected error on invalid port")
	}
	if _, err := LoadAPIConfig([]string{"-pool-size", "0"}); err == nil {
		t.Fatalf("expected error on pool-size=0")
	}
	if _, err := LoadAPIConfig([]string{"-log-level", "verbose"}); err == nil {
		t.Fatalf("expected error on invalid log level")
	}
}

func generateAPITestCert(t *testing.T, certPath, keyPath string) {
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
}

func freeTestPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTestPort: %v", err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func TestStandaloneAPIRunEndToEndAndGracefulShutdown(t *testing.T) {
	workDir := t.TempDir()
	binName := "lunadb-server"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	srvBin := filepath.Join(workDir, binName)
	buildCmd := exec.Command("go", "build", "-buildvcs=false", "-o", srvBin, "../..")
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build lunadb-server: %v\n%s", err, string(out))
	}

	certPath := filepath.Join(workDir, "certificates", "server.crt")
	keyPath := filepath.Join(workDir, "certificates", "server.key")
	generateAPITestCert(t, certPath, keyPath)

	srvPort := freeTestPort(t)
	srvAddr := fmt.Sprintf("127.0.0.1:%d", srvPort)
	srvCmd := exec.Command(srvBin)
	srvCmd.Dir = workDir
	srvCmd.Env = append(os.Environ(),
		"LUNADB_PORT="+srvAddr,
		"LUNADB_DATA_DIR="+filepath.Join(workDir, "data"),
		"LUNADB_MIN_FREE_DISK_MB=0",
		"LUNADB_ROOT_PASSWORD=apirootpass",
		"LUNADB_ADMIN_PASSWORD=apiadminpass",
		"LUNADB_LOG_LEVEL=warn",
	)
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start lunadb-server: %v", err)
	}
	defer func() {
		_ = srvCmd.Process.Kill()
		_, _ = srvCmd.Process.Wait()
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", srvAddr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	apiPort := freeTestPort(t)
	apiAddr := fmt.Sprintf("127.0.0.1:%d", apiPort)
	logFile := filepath.Join(workDir, "logs", "api.log")

	cfg := DefaultAPIConfig()
	cfg.ListenAddr = apiAddr
	cfg.TLSCertPath = certPath
	cfg.TLSKeyPath = keyPath
	cfg.UpstreamHost = "127.0.0.1"
	cfg.UpstreamPort = srvPort
	cfg.UpstreamCAPath = certPath
	cfg.PoolSize = 8
	cfg.LogFile = logFile
	cfg.LogLevel = slog.LevelInfo

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- run(ctx, cfg)
	}()

	pool := x509.NewCertPool()
	pemBytes, _ := os.ReadFile(certPath)
	pool.AppendCertsFromPEM(pemBytes)
	hc := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: "127.0.0.1"},
			ForceAttemptHTTP2: true,
		},
	}

	// Wait for lunadb-api listener
	var hResp *http.Response
	var hErr error
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		hResp, hErr = hc.Get("https://" + apiAddr + "/v1/health")
		if hErr == nil && hResp.StatusCode == 200 {
			break
		}
		if hResp != nil {
			_ = hResp.Body.Close()
		}
		time.Sleep(50 * time.Millisecond)
	}
	if hErr != nil || hResp == nil || hResp.StatusCode != 200 {
		cancel()
		t.Fatalf("lunadb-api /v1/health failed: err=%v resp=%v", hErr, hResp)
	}
	_ = hResp.Body.Close()

	// Authenticate via /v1/auth/token -> /v1/rpc set -> /v1/query
	tokResp, err := hc.Post("https://"+apiAddr+"/v1/auth/token", "application/json",
		strings.NewReader(`{"username":"admin","password":"apiadminpass","ttl_seconds":300}`))
	if err != nil || tokResp.StatusCode != 200 {
		cancel()
		t.Fatalf("/v1/auth/token failed: err=%v resp=%v", err, tokResp)
	}
	var tokDoc map[string]any
	_ = json.NewDecoder(tokResp.Body).Decode(&tokDoc)
	_ = tokResp.Body.Close()
	bearer := tokDoc["token"].(string)

	reqSet, _ := http.NewRequest(http.MethodPost, "https://"+apiAddr+"/v1/rpc",
		bytes.NewBufferString(`{"op":"set","collection":"standalone_api","key":"k1","doc":{"ok":true,"n":42}}`))
	reqSet.Header.Set("Authorization", "Bearer "+bearer)
	reqSet.Header.Set("Content-Type", "application/json")
	setResp, err := hc.Do(reqSet)
	if err != nil || setResp.StatusCode != 200 {
		cancel()
		t.Fatalf("/v1/rpc set failed: err=%v resp=%v", err, setResp)
	}
	_ = setResp.Body.Close()

	reqQ, _ := http.NewRequest(http.MethodPost, "https://"+apiAddr+"/v1/query",
		bytes.NewBufferString(`{"collection":"standalone_api","query":{"filter":{"field":"n","op":"=","value":42}}}`))
	reqQ.Header.Set("Authorization", "Bearer "+bearer)
	reqQ.Header.Set("Content-Type", "application/json")
	qResp, err := hc.Do(reqQ)
	if err != nil || qResp.StatusCode != 200 {
		cancel()
		t.Fatalf("/v1/query failed: err=%v resp=%v", err, qResp)
	}
	var qDoc map[string]any
	_ = json.NewDecoder(qResp.Body).Decode(&qDoc)
	_ = qResp.Body.Close()
	if arr, ok := qDoc["results"].([]any); !ok || len(arr) != 1 {
		cancel()
		t.Fatalf("unexpected query results: %+v", qDoc)
	}

	// Verify rotating log file was created and written
	if fi, err := os.Stat(logFile); err != nil || fi.Size() == 0 {
		cancel()
		t.Fatalf("expected non-empty rotating API log file at %s: err=%v", logFile, err)
	}

	// Trigger graceful shutdown and confirm clean nil error return
	cancel()
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("run() returned error on graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("lunadb-api did not shut down within 5s")
	}
}

func TestRunAPIHealthcheckSetsLocalhostHostHeader(t *testing.T) {
	var seenHost string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/health" {
			http.NotFound(w, r)
			return
		}
		seenHost = r.Host
		if r.Host != "localhost" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "https://")
	t.Setenv("LUNADB_API_LISTEN_ADDR", addr)
	t.Setenv("LUNADB_API_TLS_DISABLED", "false")

	code := runAPIHealthcheck(nil)
	if code != 0 {
		t.Fatalf("expected runAPIHealthcheck exit 0 when server requires Host: localhost, got %d (seenHost=%q)", code, seenHost)
	}
	if seenHost != "localhost" {
		t.Fatalf("expected Host header 'localhost', got %q", seenHost)
	}
}
