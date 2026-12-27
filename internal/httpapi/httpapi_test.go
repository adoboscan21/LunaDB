package httpapi_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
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
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

var (
	buildServerOnce sync.Once
	builtServerBin  string
	buildServerErr  error
)

func getTestServerBinary(t *testing.T) string {
	t.Helper()
	buildServerOnce.Do(func() {
		tmpDir, err := os.MkdirTemp("", "lunadb-httpapi-bin-*")
		if err != nil {
			buildServerErr = err
			return
		}
		name := "lunadb-server"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		outPath := filepath.Join(tmpDir, name)
		cmd := exec.Command("go", "build", "-buildvcs=false", "-o", outPath, "../..")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildServerErr = fmt.Errorf("go build lunadb-server failed: %v\n%s", err, string(out))
			return
		}
		builtServerBin = outPath
	})
	if buildServerErr != nil {
		t.Fatalf("%v", buildServerErr)
	}
	return builtServerBin
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func generateSelfSignedCert(t *testing.T, certPath, keyPath string) tls.Certificate {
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

func startTempLunaServer(t *testing.T, extraEnv []string) (port int, certPath, keyPath string, stop func()) {
	t.Helper()
	bin := getTestServerBinary(t)
	workDir := t.TempDir()
	certPath = filepath.Join(workDir, "certificates", "server.crt")
	keyPath = filepath.Join(workDir, "certificates", "server.key")
	generateSelfSignedCert(t, certPath, keyPath)

	port = freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	cmd := exec.Command(bin)
	cmd.Dir = workDir
	cmd.Env = append(os.Environ(),
		"LUNADB_PORT="+addr,
		"LUNADB_DATA_DIR="+filepath.Join(workDir, "data"),
		"LUNADB_MIN_FREE_DISK_MB=0",
		"LUNADB_ROOT_PASSWORD=httprootpass",
		"LUNADB_ADMIN_PASSWORD=httpadminpass",
		"LUNADB_LOG_LEVEL=warn",
	)
	cmd.Env = append(cmd.Env, extraEnv...)
	var outBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start lunadb-server: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		t.Fatalf("lunadb-server did not start on %s:\n%s", addr, outBuf.String())
	}

	return port, certPath, keyPath, func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
}

func newHTTP2TestClient(certPath string) *http.Client {
	pool := x509.NewCertPool()
	if pemBytes, err := os.ReadFile(certPath); err == nil {
		pool.AppendCertsFromPEM(pemBytes)
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    pool,
				ServerName: "127.0.0.1",
			},
			ForceAttemptHTTP2: true,
		},
	}
}

func TestGatewayEndToEndHTTP2ProtocolAndPool(t *testing.T) {
	srvPort, certPath, keyPath, stopSrv := startTempLunaServer(t, nil)
	defer stopSrv()

	gwCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{gwCert},
			MinVersion:   tls.VersionTLS12,
		},
		MaxBodyBytes: 64 * 1024, // 64 KiB cap to test 413 cleanly
		CORSOrigins:  []string{"https://edge.example.com"},
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           srvPort,
			CACertPath:     certPath,
			PoolSize:       8,
			DialTimeout:    5 * time.Second,
			RequestTimeout: 10 * time.Second,
			AcquireTimeout: 5 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	baseURL := "https://" + gw.Addr()
	hc := newHTTP2TestClient(certPath)

	doReq := func(method, path string, headers map[string]string, body []byte) (*http.Response, map[string]any) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, baseURL+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var decoded map[string]any
		if len(raw) > 0 && strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			_ = dec.Decode(&decoded)
		}
		return resp, decoded
	}

	// 1. GET /v1/health (over HTTP/2 + live upstream CmdHello probe)
	resp, hBody := doReq(http.MethodGet, "/v1/health", nil, nil)
	if resp.StatusCode != http.StatusOK || hBody["status"] != "ok" || hBody["role"] != "primary" {
		t.Fatalf("unexpected /v1/health: status=%d proto=%s body=%+v", resp.StatusCode, resp.Proto, hBody)
	}
	if resp.ProtoMajor != 2 {
		t.Fatalf("expected HTTP/2 negotiated, got %s", resp.Proto)
	}

	// 2. CORS preflight OPTIONS
	optResp, _ := doReq(http.MethodOptions, "/v1/query", map[string]string{"Origin": "https://edge.example.com"}, nil)
	if optResp.StatusCode != http.StatusNoContent || optResp.Header.Get("Access-Control-Allow-Origin") != "https://edge.example.com" {
		t.Fatalf("unexpected CORS preflight: status=%d allow=%q", optResp.StatusCode, optResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 3. POST /v1/auth/token (invalid credentials -> 401; valid credentials -> Bearer token)
	badAuthResp, badAuthBody := doReq(http.MethodPost, "/v1/auth/token",
		map[string]string{"Content-Type": "application/json"},
		[]byte(`{"username":"admin","password":"wrong"}`),
	)
	if badAuthResp.StatusCode != http.StatusUnauthorized || badAuthBody["code"] != protocol.ErrCodeAuthInvalid {
		t.Fatalf("expected 401 ERR_AUTH_INVALID, got status=%d body=%+v", badAuthResp.StatusCode, badAuthBody)
	}

	tokResp, tokBody := doReq(http.MethodPost, "/v1/auth/token",
		map[string]string{"Content-Type": "application/json"},
		[]byte(`{"username":"admin","password":"httpadminpass","ttl_seconds":300}`),
	)
	if tokResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/auth/token, got %d body=%+v", tokResp.StatusCode, tokBody)
	}
	bearer, _ := tokBody["token"].(string)
	if !strings.HasPrefix(bearer, "v2.") {
		t.Fatalf("unexpected token: %q", bearer)
	}
	authHdr := map[string]string{
		"Authorization": "Bearer " + bearer,
		"Content-Type":  "application/json",
	}

	// Also verify Basic Auth header fallback on /v1/auth/token
	basicVal := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:httpadminpass"))
	bTokResp, bTokBody := doReq(http.MethodPost, "/v1/auth/token", map[string]string{"Authorization": basicVal}, nil)
	if bTokResp.StatusCode != http.StatusOK || !strings.HasPrefix(fmt.Sprint(bTokBody["token"]), "v2.") {
		t.Fatalf("Basic fallback on /v1/auth/token failed: status=%d body=%+v", bTokResp.StatusCode, bTokBody)
	}

	// 4. Collection lifecycle + Schema + UNIQUE + Composite Covering Index
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"collection_create","collection":"accounts"}`)); r.StatusCode != 200 {
		t.Fatalf("collection_create failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{
		"op":"index_create_ex","collection":"accounts",
		"index_spec":{"name":"idx_email_uniq","fields":[{"field":"email","direction":"asc"}],"unique":true}
	}`)); r.StatusCode != 200 || b["index"] == nil {
		t.Fatalf("index_create_ex unique failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{
		"op":"index_create_ex","collection":"accounts",
		"index_spec":{"name":"idx_org_score","fields":[{"field":"org","direction":"asc"},{"field":"score","direction":"desc"}],"include":["email"]}
	}`)); r.StatusCode != 200 {
		t.Fatalf("index_create_ex composite failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{
		"op":"schema_set","collection":"accounts",
		"schema":{"mode":"strict","required":["org","score"],"properties":{"org":{"type":"string"},"score":{"type":"number","min":0}}}
	}`)); r.StatusCode != 200 {
		t.Fatalf("schema_set failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"schema_get","collection":"accounts"}`)); r.StatusCode != 200 || b["schema"] == nil {
		t.Fatalf("schema_get failed: %d %+v", r.StatusCode, b)
	}

	// 5. CRUD + int64 > 2^53 fidelity + structured errors (ERR_SCHEMA_VIOLATION, ERR_UNIQUE_VIOLATION, ERR_KEY_EXISTS)
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{
		"op":"set","collection":"accounts","key":"a1",
		"doc":{"org":"acme","email":"a1@edge.io","score":100,"snowflake":9007199254740993}
	}`)); r.StatusCode != 200 {
		t.Fatalf("set a1 failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"get","collection":"accounts","key":"a1"}`)); r.StatusCode != 200 || b["found"] != true {
		t.Fatalf("get a1 failed: %d %+v", r.StatusCode, b)
	} else {
		val := b["value"].(map[string]any)
		if fmt.Sprint(val["snowflake"]) != "9007199254740993" {
			t.Fatalf("int64 > 2^53 precision lost over HTTP/2: got %v", val["snowflake"])
		}
	}
	// Missing key -> 200 { found: false }
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"get","collection":"accounts","key":"nonexistent"}`)); r.StatusCode != 200 || b["found"] != false {
		t.Fatalf("expected 200 found=false, got %d %+v", r.StatusCode, b)
	}
	// Duplicate key -> 409 ERR_KEY_EXISTS
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"set","collection":"accounts","key":"a1","doc":{"org":"acme","email":"other@edge.io","score":1}}`)); r.StatusCode != http.StatusConflict || b["code"] != protocol.ErrCodeKeyExists {
		t.Fatalf("expected 409 ERR_KEY_EXISTS, got %d %+v", r.StatusCode, b)
	}
	// Duplicate unique email -> 409 ERR_UNIQUE_VIOLATION
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"set","collection":"accounts","key":"a2","doc":{"org":"acme","email":"a1@edge.io","score":50}}`)); r.StatusCode != http.StatusConflict || b["code"] != protocol.ErrCodeUniqueViolation {
		t.Fatalf("expected 409 ERR_UNIQUE_VIOLATION, got %d %+v", r.StatusCode, b)
	}
	// Negative score -> 400 ERR_SCHEMA_VIOLATION
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"set","collection":"accounts","key":"a3","doc":{"org":"acme","email":"a3@edge.io","score":-1}}`)); r.StatusCode != http.StatusBadRequest || b["code"] != protocol.ErrCodeSchemaViolation {
		t.Fatalf("expected 400 ERR_SCHEMA_VIOLATION, got %d %+v", r.StatusCode, b)
	}

	// Mutate, SetMany, Analyze, Query with keyset cursor & aggregations
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"mutate","collection":"accounts","key":"a1","update":{"$set":{"score":150}}}`)); r.StatusCode != 200 {
		t.Fatalf("mutate a1 failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{
		"op":"set_many","collection":"accounts",
		"docs":[
			{"_id":"a2","org":"acme","email":"a2@edge.io","score":200},
			{"_id":"a3","org":"acme","email":"a3@edge.io","score":300},
			{"_id":"a4","org":"acme","email":"a4@edge.io","score":400}
		]
	}`)); r.StatusCode != 200 {
		t.Fatalf("set_many failed: %d %+v", r.StatusCode, b)
	}
	if r, b := doReq(http.MethodPost, "/v1/rpc", authHdr, []byte(`{"op":"analyze","collection":"accounts"}`)); r.StatusCode != 200 {
		t.Fatalf("analyze failed: %d %+v", r.StatusCode, b)
	}

	// Keyset cursor pagination via POST /v1/query
	r1, q1 := doReq(http.MethodPost, "/v1/query", authHdr, []byte(`{
		"collection":"accounts",
		"query":{"filter":{"field":"org","op":"=","value":"acme"},"order_by":[{"field":"score","direction":"desc"}],"projection":["_id","score","email"],"limit":2}
	}`))
	if r1.StatusCode != 200 {
		t.Fatalf("/v1/query page1 failed: %d %+v", r1.StatusCode, q1)
	}
	nc, _ := q1["next_cursor"].(string)
	if nc == "" {
		t.Fatalf("expected next_cursor in page1 response: %+v", q1)
	}
	r2, q2 := doReq(http.MethodPost, "/v1/query", authHdr, []byte(fmt.Sprintf(`{
		"collection":"accounts",
		"query":{"filter":{"field":"org","op":"=","value":"acme"},"order_by":[{"field":"score","direction":"desc"}],"projection":["_id","score","email"],"limit":2,"after_cursor":%q}
	}`, nc)))
	if r2.StatusCode != 200 || len(q2["results"].([]any)) != 2 {
		t.Fatalf("/v1/query page2 failed: %d %+v", r2.StatusCode, q2)
	}

	// GROUP BY aggregation via /v1/query
	rAgg, qAgg := doReq(http.MethodPost, "/v1/query", authHdr, []byte(`{
		"collection":"accounts",
		"query":{"group_by":["org"],"aggregations":{"cnt":{"func":"count","field":"*"},"sum_score":{"func":"sum","field":"score"}}}
	}`))
	if rAgg.StatusCode != 200 || len(qAgg["results"].([]any)) != 1 {
		t.Fatalf("/v1/query group_by failed: %d %+v", rAgg.StatusCode, qAgg)
	}

	// 6. BSON Content-Type + Accept content negotiation
	bsonReqBytes, _ := bson.Marshal(bson.M{"op": "get", "collection": "accounts", "key": "a1"})
	reqB, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", bytes.NewReader(bsonReqBytes))
	reqB.Header.Set("Authorization", "Bearer "+bearer)
	reqB.Header.Set("Content-Type", "application/bson")
	reqB.Header.Set("Accept", "application/bson")
	respB, err := hc.Do(reqB)
	if err != nil {
		t.Fatalf("BSON /v1/rpc failed: %v", err)
	}
	rawB, _ := io.ReadAll(respB.Body)
	_ = respB.Body.Close()
	if respB.StatusCode != 200 || !strings.Contains(respB.Header.Get("Content-Type"), "application/bson") {
		t.Fatalf("expected application/bson response, got status=%d ct=%q", respB.StatusCode, respB.Header.Get("Content-Type"))
	}
	var bsonRespDoc bson.M
	if err := bson.Unmarshal(rawB, &bsonRespDoc); err != nil || bsonRespDoc["found"] != true {
		t.Fatalf("unexpected BSON response doc: %+v err=%v", bsonRespDoc, err)
	}

	// 7. Body size cap -> 413 Request Entity Too Large
	oversized := bytes.Repeat([]byte("A"), 70*1024)
	rBig, bBig := doReq(http.MethodPost, "/v1/rpc", authHdr, oversized)
	if rBig.StatusCode != http.StatusRequestEntityTooLarge || bBig["code"] != "ERR_PAYLOAD_TOO_LARGE" {
		t.Fatalf("expected 413 ERR_PAYLOAD_TOO_LARGE, got status=%d body=%+v", rBig.StatusCode, bBig)
	}

	// 8. Concurrent pool reuse stress (24 workers > PoolSize=8)
	var wg sync.WaitGroup
	errCh := make(chan error, 24)
	for w := 0; w < 24; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 4; i++ {
				req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", strings.NewReader(`{"op":"get","collection":"accounts","key":"a1"}`))
				req.Header.Set("Authorization", "Bearer "+bearer)
				req.Header.Set("Content-Type", "application/json")
				rr, rErr := hc.Do(req)
				if rErr != nil {
					errCh <- rErr
					return
				}
				bodyBytes, _ := io.ReadAll(rr.Body)
				_ = rr.Body.Close()
				if rr.StatusCode != 200 {
					errCh <- fmt.Errorf("status %d: %s", rr.StatusCode, string(bodyBytes))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent HTTP/2 pool worker failed: %v", e)
	}
	totalConns, idleConns := gw.UpstreamPool().PoolStats()
	if totalConns == 0 || totalConns > 8 || idleConns != totalConns {
		t.Fatalf("unexpected pool stats after concurrent burst: total=%d idle=%d (max=8)", totalConns, idleConns)
	}

	// 9. Graceful shutdown closes pool cleanly
	if err := gw.Close(); err != nil {
		t.Fatalf("gw.Close: %v", err)
	}
	if _, err := gw.UpstreamPool().HealthHello(context.Background()); err != httpapi.ErrPoolClosed {
		t.Fatalf("expected ErrPoolClosed after Close(), got %v", err)
	}
}

func TestGatewayReadOnlyReplicaErrorMappingAndUnavailableUpstream(t *testing.T) {
	// 1. Gateway pointed at a closed port -> /v1/health returns 503 ERR_UPSTREAM_UNAVAILABLE
	deadPort := freePort(t)
	gwDead, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:               "127.0.0.1",
			Port:               deadPort,
			InsecureSkipVerify: true,
			DialTimeout:        500 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway dead upstream: %v", err)
	}
	defer func() { _ = gwDead.Close() }()

	respDead, err := http.Get("http://" + gwDead.Addr() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health dead: %v", err)
	}
	_ = respDead.Body.Close()
	if respDead.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when upstream unreachable, got %d", respDead.StatusCode)
	}

	// 2. Primary + Replica: writing through gateway pointed at Replica returns 503 ERR_READ_ONLY_REPLICA!
	pPort, pCert, _, stopPrimary := startTempLunaServer(t, []string{"LUNADB_REPL_ENABLED=true"})
	defer stopPrimary()

	rPort, rCert, _, stopReplica := startTempLunaServer(t, []string{
		"LUNADB_ROLE=replica",
		fmt.Sprintf("LUNADB_PRIMARY_ADDR=127.0.0.1:%d", pPort),
		"LUNADB_REPL_USER=root",
		"LUNADB_REPL_PASSWORD=httprootpass",
		"LUNADB_REPL_INSECURE_SKIP_VERIFY=true",
	})
	defer stopReplica()

	gwRep, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:               "127.0.0.1",
			Port:               rPort,
			CACertPath:         rCert,
			InsecureSkipVerify: true,
			PoolSize:           4,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway replica: %v", err)
	}
	defer func() { _ = gwRep.Close() }()

	// Wait until replica has bootstrapped default users from primary
	basicAdmin := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:httpadminpass"))
	var lastStatus int
	var lastBody map[string]any
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodPost, "http://"+gwRep.Addr()+"/v1/rpc",
			strings.NewReader(`{"op":"collection_create","collection":"blocked_on_replica"}`))
		req.Header.Set("Authorization", basicAdmin)
		req.Header.Set("Content-Type", "application/json")
		r, rErr := http.DefaultClient.Do(req)
		if rErr == nil {
			lastStatus = r.StatusCode
			lastBody = nil
			_ = json.NewDecoder(r.Body).Decode(&lastBody)
			_ = r.Body.Close()
			if lastStatus == http.StatusServiceUnavailable && lastBody["code"] == protocol.ErrCodeReadOnlyReplica {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	_ = pCert
	if lastStatus != http.StatusServiceUnavailable || lastBody["code"] != protocol.ErrCodeReadOnlyReplica {
		t.Fatalf("expected 503 ERR_READ_ONLY_REPLICA from replica gateway, got status=%d body=%+v", lastStatus, lastBody)
	}

	// Verify /v1/health reports role="replica"
	hResp, err := http.Get("http://" + gwRep.Addr() + "/v1/health")
	if err != nil {
		t.Fatalf("GET replica /v1/health: %v", err)
	}
	var hMap map[string]any
	_ = json.NewDecoder(hResp.Body).Decode(&hMap)
	_ = hResp.Body.Close()
	if hResp.StatusCode != 200 || hMap["role"] != "replica" {
		t.Fatalf("expected replica health role='replica', got status=%d body=%+v", hResp.StatusCode, hMap)
	}
}

func TestGatewayRequestTimeout504(t *testing.T) {
	// Mock slow TLS upstream that accepts TLS + HELLO + AUTH, then hangs on command to verify 504 timeout.
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	cert := generateSelfSignedCert(t, certPath, keyPath)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen mock: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				// 1. Read CmdHello
				var cmd [1]byte
				if _, err := io.ReadFull(conn, cmd[:]); err != nil {
					return
				}
				_, _ = protocol.ReadHelloCommand(conn)
				shBytes, _ := bson.Marshal(protocol.ServerHello{ProtocolVersion: 3, ServerVersion: "2.0.0", Role: "primary"})
				_ = protocol.WriteResponse(conn, protocol.StatusOk, "OK", shBytes)
				// 2. Read CmdAuthenticate
				if _, err := io.ReadFull(conn, cmd[:]); err != nil {
					return
				}
				_, _, _ = protocol.ReadAuthenticateCommand(conn)
				_ = protocol.WriteResponse(conn, protocol.StatusOk, "OK", nil)
				// 3. Hang on next command until client times out!
				time.Sleep(5 * time.Second)
			}(c)
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	var mockPort int
	_, _ = fmt.Sscanf(portStr, "%d", &mockPort)

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:           host,
			Port:           mockPort,
			CACertPath:     certPath,
			ServerName:     "127.0.0.1",
			RequestTimeout: 250 * time.Millisecond,
			DialTimeout:    2 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway mock timeout: %v", err)
	}
	defer func() { _ = gw.Close() }()

	req, _ := http.NewRequest(http.MethodPost, "http://"+gw.Addr()+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:pass")))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do slow request: %v", err)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout || body["code"] != protocol.ErrCodeTimeout || body["retryable"] != true {
		t.Fatalf("expected 504 ERR_TIMEOUT retryable=true, got status=%d body=%+v", resp.StatusCode, body)
	}
}
