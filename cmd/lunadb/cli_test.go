package main

import (
	"bufio"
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
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lunadb/internal/httpapi"
)

var (
	cliTestServerOnce sync.Once
	cliTestServerBin  string
	cliTestServerErr  error
)

func buildCLITestServer(t *testing.T) string {
	t.Helper()
	cliTestServerOnce.Do(func() {
		tmpDir, err := os.MkdirTemp("", "lunadb-cli-srv-*")
		if err != nil {
			cliTestServerErr = err
			return
		}
		binName := "lunadb-server"
		if runtime.GOOS == "windows" {
			binName += ".exe"
		}
		out := filepath.Join(tmpDir, binName)
		cmd := exec.Command("go", "build", "-buildvcs=false", "-o", out, "../..")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if rawOut, err := cmd.CombinedOutput(); err != nil {
			cliTestServerErr = fmt.Errorf("build lunadb-server: %v\n%s", err, string(rawOut))
			return
		}
		cliTestServerBin = out
	})
	if cliTestServerErr != nil {
		t.Fatalf("%v", cliTestServerErr)
	}
	return cliTestServerBin
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func makeSelfSignedCert(t *testing.T, certPath, keyPath string) tls.Certificate {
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

	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return pair
}

func startCLITestStack(t *testing.T) (l4URI, edgeURL, certPath string, stop func()) {
	t.Helper()
	bin := buildCLITestServer(t)
	workDir := t.TempDir()
	certPath = filepath.Join(workDir, "certificates", "server.crt")
	keyPath := filepath.Join(workDir, "certificates", "server.key")
	tlsPair := makeSelfSignedCert(t, certPath, keyPath)

	l4Port := allocFreePort(t)
	l4Addr := fmt.Sprintf("127.0.0.1:%d", l4Port)
	srvCmd := exec.Command(bin)
	srvCmd.Dir = workDir
	srvCmd.Env = append(os.Environ(),
		"LUNADB_PORT="+l4Addr,
		"LUNADB_DATA_DIR="+filepath.Join(workDir, "data"),
		"LUNADB_MIN_FREE_DISK_MB=0",
		"LUNADB_ROOT_PASSWORD=clirootpass",
		"LUNADB_ADMIN_PASSWORD=cliadminpass",
		"LUNADB_TOKEN_SECRET=phase-d-cli-token-secret-32-bytes!",
		"LUNADB_REPLICATION_ENABLED=true",
		"LUNADB_LOG_LEVEL=warn",
	)
	var srvLogs bytes.Buffer
	srvCmd.Stdout = &srvLogs
	srvCmd.Stderr = &srvLogs
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start lunadb-server: %v", err)
	}

	ready := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", l4Addr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		_ = srvCmd.Process.Kill()
		_, _ = srvCmd.Process.Wait()
		t.Fatalf("lunadb-server failed to start:\n%s", srvLogs.String())
	}

	caPool := x509.NewCertPool()
	pemBytes, _ := os.ReadFile(certPath)
	caPool.AppendCertsFromPEM(pemBytes)

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig:  &tls.Config{Certificates: []tls.Certificate{tlsPair}},
		Upstream: httpapi.UpstreamConfig{
			Addr:       l4Addr,
			PoolSize:   8,
			TLSConfig:  &tls.Config{RootCAs: caPool, ServerName: "127.0.0.1"},
			ServerName: "127.0.0.1",
		},
	})
	if err != nil {
		_ = srvCmd.Process.Kill()
		_, _ = srvCmd.Process.Wait()
		t.Fatalf("StartGateway: %v", err)
	}

	l4URI = fmt.Sprintf("lunadb://admin:cliadminpass@%s/default", l4Addr)
	edgeURL = "https://" + gw.Addr()
	return l4URI, edgeURL, certPath, func() {
		_ = gw.Close()
		_ = srvCmd.Process.Kill()
		_, _ = srvCmd.Process.Wait()
	}
}

func execCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runCLI(context.Background(), args, strings.NewReader(""), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestPhaseD_EndToEndCIPipeline_100kExtJSONImport_AndSchemaIdempotency(t *testing.T) {
	l4URI, edgeURL, certPath, stopStack := startCLITestStack(t)
	defer stopStack()

	cfgFile := filepath.Join(t.TempDir(), "lunadb", "config.json")
	t.Setenv("LUNADB_CONFIG_PATH", cfgFile)
	t.Setenv("LUNADB_API_KEY", "")
	t.Setenv("LUNADB_URI", "")
	t.Setenv("LUNADB_EDGE_URL", "")

	// Mock Control Plane HTTP server verifying CI auth login, slug resolution, idempotent branch create, url redaction, and delete!
	const ciAPIKey = "ldb_live_phased_ci_secret_token_998877"
	var branchCreated atomic.Bool
	var createCalls atomic.Int32

	cpMux := http.NewServeMux()
	cpMux.HandleFunc("GET /api/v1/auth/me", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ciAPIKey {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "ERR_UNAUTHENTICATED", "error": "unauthorized"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":   true,
			"user": map[string]any{"email": "ci-bot@lunadb.local"},
			"organizations": []map[string]any{
				{"id": "org_1", "slug": "acme-cloud", "name": "Acme Cloud"},
			},
		})
	})
	cpMux.HandleFunc("POST /api/v1/projects/ci-app/branches", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ciAPIKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		cnt := createCalls.Add(1)
		already := branchCreated.Swap(true)
		if already && r.URL.Query().Get("if_not_exists") != "true" {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "ERR_CONFLICT", "error": "branch exists"})
			return
		}
		status := http.StatusCreated
		if already {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":              true,
			"created":         !already,
			"already_existed": already,
			"calls":           cnt,
			"branch":          map[string]any{"id": "br_pr42", "project_id": "prj_ci1", "name": "pr-42"},
			"endpoint":        map[string]any{"id": "ep_pr42", "endpoint_slug": "ep-pr42"},
			"connections": map[string]any{
				"project_id":   "prj_ci1",
				"branch_id":    "br_pr42",
				"endpoint_id":  "ep_pr42",
				"host":         "127.0.0.1",
				"uri":          l4URI,
				"redacted_uri": redactURI(l4URI),
				"edge_url":     edgeURL,
			},
		})
	})
	cpMux.HandleFunc("GET /api/v1/projects/ci-app/branches/pr-42", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":               true,
			"branch":           map[string]any{"id": "br_pr42", "name": "pr-42"},
			"primary_endpoint": map[string]any{"id": "ep_pr42"},
		})
	})
	cpMux.HandleFunc("POST /api/v1/endpoints/ep_pr42/connection-uri", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"endpoint": map[string]any{"id": "ep_pr42"},
			"connections": map[string]any{
				"host":         "127.0.0.1",
				"uri":          l4URI,
				"redacted_uri": redactURI(l4URI),
				"edge_url":     edgeURL,
			},
		})
	})
	cpMux.HandleFunc("DELETE /api/v1/projects/ci-app/branches/pr-42", func(w http.ResponseWriter, _ *http.Request) {
		branchCreated.Store(false)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})
	cpSrv := httptest.NewServer(cpMux)
	defer cpSrv.Close()

	// 1. Auth login via --api-key-stdin -> saves config with 0600 permissions and masks secret in status!
	var loginOut, loginErr bytes.Buffer
	code := runCLI(context.Background(), []string{
		"auth", "login", "--console-url", cpSrv.URL, "--api-key-stdin", "--project", "ci-app",
	}, strings.NewReader(ciAPIKey+"\n"), &loginOut, &loginErr)
	if code != 0 {
		t.Fatalf("auth login failed (%d): %s / %s", code, loginOut.String(), loginErr.String())
	}
	if strings.Contains(loginOut.String(), ciAPIKey) {
		t.Fatal("security regression: auth login echoed raw API key to stdout!")
	}
	if runtime.GOOS != "windows" {
		st, err := os.Stat(cfgFile)
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatalf("expected 0600 permissions on %s, got mode=%v err=%v", cfgFile, st.Mode().Perm(), err)
		}
	}

	code, statusOut, statusErr := execCLI(t, "auth", "status")
	if code != 0 || strings.Contains(statusOut, ciAPIKey) || !strings.Contains(statusOut, "Authenticated:    true") {
		t.Fatalf("auth status failed (%d): out=%s err=%s", code, statusOut, statusErr)
	}

	// 2. Branch create --if-not-exists (twice!) + secret redaction check on `branch url` vs `--output env`
	code, envOut1, bErr1 := execCLI(t, "branch", "create", "pr-42", "--if-not-exists", "--output", "env")
	if code != 0 || !strings.Contains(envOut1, "LUNADB_URI="+l4URI) || !strings.Contains(envOut1, "LUNADB_EDGE_URL="+edgeURL) {
		t.Fatalf("branch create 1st run failed (%d): out=%s err=%s", code, envOut1, bErr1)
	}
	code, envOut2, bErr2 := execCLI(t, "branch", "create", "pr-42", "--if-not-exists", "--output", "env")
	if code != 0 || envOut2 != envOut1 {
		t.Fatalf("branch create 2nd idempotent run failed (%d): out=%s err=%s", code, envOut2, bErr2)
	}

	code, urlDefaultOut, _ := execCLI(t, "branch", "url", "pr-42")
	if code != 0 || strings.Contains(urlDefaultOut, "cliadminpass") || !strings.Contains(urlDefaultOut, ":***@") {
		t.Fatalf("expected branch url default output to mask password, got:\n%s", urlDefaultOut)
	}

	// 3. Declarative Schema & Hybrid Index Migration (B-Tree UNIQUE + BM25 Full-Text + HNSW Vector) + 2-Run Idempotency!
	schemaPath := filepath.Join(t.TempDir(), "lunadb.schema.json")
	schemaJSON := `{
  "version": 1,
  "collections": {
    "articles": {
      "schema": {
        "mode": "strict",
        "required": ["slug", "title", "embedding"],
        "additional_properties": false,
        "properties": {
          "slug": { "type": "string", "min": 2, "max": 64 },
          "title": { "type": "string" },
          "embedding": { "type": "vector", "dimensions": 4 }
        }
      },
      "indexes": [
        { "name": "idx_slug_uniq", "type": "btree", "fields": [{ "field": "slug", "direction": "ASC" }], "unique": true },
        { "name": "idx_title_ft", "type": "fulltext", "fields": [{ "field": "title" }], "fulltext": { "language": "es" } },
        { "name": "idx_emb_vec", "type": "vector", "fields": [{ "field": "embedding" }], "vector": { "dimensions": 4, "metric": "cosine", "quantization": "int8" } }
      ]
    },
    "events": {}
  }
}`
	if err := os.WriteFile(schemaPath, []byte(schemaJSON), 0644); err != nil {
		t.Fatalf("WriteFile schema: %v", err)
	}

	// Before apply -> diff --exit-code MUST return 2 (drift detected)
	code, diffPre, diffPreErr := execCLI(t, "schema", "diff", "--uri", l4URI, "--cert", certPath, "--file", schemaPath, "--exit-code")
	if code != 2 {
		t.Fatalf("expected exit code 2 on pre-apply drift, got %d (out=%s err=%s)", code, diffPre, diffPreErr)
	}

	// 1st schema apply -> applies all collections, indexes, and strict schema
	code, apply1Out, apply1Err := execCLI(t, "schema", "apply", "--uri", l4URI, "--cert", certPath, "--file", schemaPath, "--output", "json")
	if code != 0 {
		t.Fatalf("1st schema apply failed (%d): out=%s err=%s", code, apply1Out, apply1Err)
	}
	var apply1Res struct {
		AppliedCount int `json:"applied_count"`
	}
	_ = json.Unmarshal([]byte(apply1Out), &apply1Res)
	if apply1Res.AppliedCount != 6 { // 2 collections + 3 indexes + 1 schema
		t.Fatalf("expected 6 changes on 1st schema apply, got %d (%s)", apply1Res.AppliedCount, apply1Out)
	}

	// 2nd consecutive schema apply (over HTTP/2 Edge --edge-url!) -> MUST report 0 changes!
	code, apply2Out, apply2Err := execCLI(t, "schema", "apply", "--edge-url", edgeURL, "--user", "admin", "--password", "cliadminpass", "--cert", certPath, "--file", schemaPath, "--output", "json")
	if code != 0 {
		t.Fatalf("2nd schema apply over Edge HTTP/2 failed (%d): out=%s err=%s", code, apply2Out, apply2Err)
	}
	var apply2Res struct {
		AppliedCount int `json:"applied_count"`
	}
	_ = json.Unmarshal([]byte(apply2Out), &apply2Res)
	if apply2Res.AppliedCount != 0 {
		t.Fatalf("Gate D FAILED: expected 0 changes on 2nd consecutive schema apply, got %d:\n%s", apply2Res.AppliedCount, apply2Out)
	}

	// Post-apply diff --exit-code MUST return 0!
	code, diffPost, diffPostErr := execCLI(t, "schema", "diff", "--uri", l4URI, "--cert", certPath, "--file", schemaPath, "--exit-code")
	if code != 0 {
		t.Fatalf("expected exit code 0 after schema apply, got %d (out=%s err=%s)", code, diffPost, diffPostErr)
	}

	// 4. Gate D 100,000-Document MongoDB Extended JSON v2 Streaming Import (< 40 MiB CLI Heap!)
	extPath := filepath.Join(t.TempDir(), "mongoexport_100k.jsonl")
	f, err := os.Create(extPath)
	if err != nil {
		t.Fatalf("Create 100k jsonl: %v", err)
	}
	bw := bufio.NewWriterSize(f, 256<<10)
	const totalDocs = 100000
	const exactBigBase int64 = 9007199254740993 // > 2^53 (2^53 + 1)
	for i := 0; i < totalDocs; i++ {
		fmt.Fprintf(bw, `{"_id":{"$oid":"evt_%06d"},"seq":{"$numberLong":"%d"},"bucket":%d,"ts":{"$date":"2026-12-14T00:00:00Z"}}`+"\n",
			i, exactBigBase+int64(i), i%100)
	}
	if err := bw.Flush(); err != nil {
		t.Fatalf("Flush 100k jsonl: %v", err)
	}
	_ = f.Close()

	runtime.GC()
	var baseMem runtime.MemStats
	runtime.ReadMemStats(&baseMem)

	var peakHeapAlloc atomic.Uint64
	stopMemSample := make(chan struct{})
	var memWG sync.WaitGroup
	memWG.Add(1)
	go func() {
		defer memWG.Done()
		tk := time.NewTicker(10 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopMemSample:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > peakHeapAlloc.Load() {
					peakHeapAlloc.Store(ms.HeapAlloc)
				}
			}
		}
	}()

	t0 := time.Now()
	code, impOut, impErr := execCLI(t,
		"import",
		"--uri", l4URI,
		"--cert", certPath,
		"--collection", "events",
		"--file", extPath,
		"--format", "mongo-extjson",
		"--batch-size", "1000",
		"--concurrency", "4",
		"--on-duplicate", "fail",
	)
	importDur := time.Since(t0)
	close(stopMemSample)
	memWG.Wait()

	if code != 0 {
		t.Fatalf("100k mongo-extjson import failed (%d): out=%s err=%s", code, impOut, impErr)
	}
	var impRes struct {
		Inserted int64 `json:"inserted"`
	}
	_ = json.Unmarshal([]byte(impOut), &impRes)
	if impRes.Inserted != totalDocs {
		t.Fatalf("expected %d inserted docs, got %d (%s)", totalDocs, impRes.Inserted, impOut)
	}

	peakMiB := float64(peakHeapAlloc.Load()) / (1024 * 1024)
	t.Logf("Gate D 100k Extended JSON Import: inserted=%d duration=%v peakCLIHeapAlloc=%.2f MiB", impRes.Inserted, importDur, peakMiB)
	if peakMiB >= 40.0 {
		t.Fatalf("Gate D FAILED: CLI peak HeapAlloc %.2f MiB >= 40.0 MiB during 100k streaming import", peakMiB)
	}

	// 5. Verify exact > 2^53 int64 fidelity via `lunadb query` + `lunadb explain` + keyset `lunadb export`!
	code, qOut, qErr := execCLI(t,
		"query",
		"--edge-url", edgeURL,
		"--user", "admin",
		"--password", "cliadminpass",
		"--cert", certPath,
		"--collection", "events",
		"--query", `{"filter":{"_id":"evt_099999"},"limit":1}`,
	)
	if code != 0 || !strings.Contains(qOut, "9007199254840992") { // 9007199254740993 + 99999
		t.Fatalf("exact >2^53 int64 query check failed (%d): out=%s err=%s", code, qOut, qErr)
	}

	code, expPlanOut, expPlanErr := execCLI(t,
		"explain",
		"--uri", l4URI,
		"--cert", certPath,
		"--collection", "articles",
		"--query", `{"search":{"query":"optimizacion"}}`,
	)
	if code != 0 || !strings.Contains(expPlanOut, "Full-Text BM25") {
		t.Fatalf("lunadb explain failed (%d): out=%s err=%s", code, expPlanOut, expPlanErr)
	}

	// Export subset bucket==7 (1,000 docs out of 100,000) across multiple keyset pages (--page-size 300)
	exportPath := filepath.Join(t.TempDir(), "exported_bucket7.jsonl")
	code, _, expErr := execCLI(t,
		"export",
		"--uri", l4URI,
		"--cert", certPath,
		"--collection", "events",
		"--filter", `{"bucket":7}`,
		"--page-size", "300",
		"--out", exportPath,
	)
	if code != 0 {
		t.Fatalf("lunadb export failed (%d): %s", code, expErr)
	}
	expBytes, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatalf("ReadFile export: %v", err)
	}
	expLines := strings.Split(strings.TrimSpace(string(expBytes)), "\n")
	if len(expLines) != 1000 {
		t.Fatalf("expected 1000 keyset-exported lines for bucket==7, got %d", len(expLines))
	}

	// 6. Tear down preview branch cleanly (`lunadb branch delete pr-42`)
	code, delOut, delErr := execCLI(t, "branch", "delete", "pr-42")
	if code != 0 || !strings.Contains(delOut, "Deleted branch pr-42") {
		t.Fatalf("branch delete failed (%d): out=%s err=%s", code, delOut, delErr)
	}
}
