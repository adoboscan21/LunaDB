package httpapi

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
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func wave1SelfSignedTLS(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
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
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return cert, certPEM
}

func TestWave1_SyncQuorumUnavailableHTTP503(t *testing.T) {
	rec := httptest.NewRecorder()
	writeUpstreamStatusHTTP(rec, UpstreamResponse{
		Status:  protocol.StatusError,
		Message: "sync quorum unavailable",
		Structured: &protocol.StructuredError{
			Code:      protocol.ErrCodeSyncQuorumUnavailable,
			Message:   "not enough sync replicas",
			Retryable: true,
		},
	})
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d (%s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("expected Retry-After=1, got %q", got)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["code"] != protocol.ErrCodeSyncQuorumUnavailable {
		t.Fatalf("expected code %q, got %#v", protocol.ErrCodeSyncQuorumUnavailable, body["code"])
	}
}

func TestWave1_GatewayCloseUnblocksActiveWatch(t *testing.T) {
	srvCert, caPEM := wave1SelfSignedTLS(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	watchEntered := make(chan struct{})
	var watchOnce sync.Once
	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, rErr := protocol.ReadCommandType(c)
					if rErr != nil {
						return
					}
					switch cmd {
					case protocol.CmdHello:
						_, _ = protocol.ReadHelloCommand(c)
						raw, _ := bson.Marshal(protocol.ServerHello{
							ProtocolVersion: 3,
							ServerVersion:   "3.2.0",
							Role:            "primary",
						})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					case protocol.CmdAuthToken:
						_, _ = protocol.ReadAuthTokenCommand(c)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					case protocol.CmdWatch:
						_, _ = protocol.ReadWatchCommand(c)
						hs, _ := bson.Marshal(bson.M{"resume_token": "tok-1", "term": 1, "lsn": 1})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", hs)
						watchOnce.Do(func() { close(watchEntered) })
						// Block until peer closes socket on Gateway.Close().
						buf := make([]byte, 16)
						_, _ = c.Read(buf)
						return
					default:
						_ = protocol.DiscardCommandPayload(c, cmd)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					}
				}
			}(conn)
		}
	}()

	gw, err := StartGateway(GatewayConfig{
		ListenAddr:      "127.0.0.1:0",
		ShutdownTimeout: 5 * time.Second,
		Upstream: UpstreamConfig{
			Addr:           ln.Addr().String(),
			CACertPEM:      caPEM,
			ServerName:     "127.0.0.1",
			PoolSize:       2,
			DialTimeout:    3 * time.Second,
			RequestTimeout: 5 * time.Second,
			AcquireTimeout: 3 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}

	req, _ := http.NewRequest(http.MethodGet, "http://"+gw.Addr()+"/v1/watch", nil)
	req.Header.Set("Authorization", "Bearer watch-user-token")
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/watch: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/watch, got %d", resp.StatusCode)
	}

	select {
	case <-watchEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for upstream CmdWatch")
	}

	start := time.Now()
	if err := gw.Close(); err != nil {
		t.Fatalf("Gateway.Close returned error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("Gateway.Close stalled with active /v1/watch: %v (ShutdownTimeout=5s)", elapsed)
	}
}

func TestWave1_HealthHelloCoalescingAndCaching(t *testing.T) {
	srvCert, caPEM := wave1SelfSignedTLS(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	var helloCount atomic.Int32
	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				cmd, rErr := protocol.ReadCommandType(c)
				if rErr != nil || cmd != protocol.CmdHello {
					return
				}
				_, _ = protocol.ReadHelloCommand(c)
				helloCount.Add(1)
				time.Sleep(50 * time.Millisecond)
				raw, _ := bson.Marshal(protocol.ServerHello{
					ProtocolVersion: 3,
					ServerVersion:   "3.2.0",
					Role:            "primary",
					ClusterID:       "cid-test",
					Term:            7,
				})
				_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
			}(conn)
		}
	}()

	pool, err := NewUpstreamPool(UpstreamConfig{
		Addr:        ln.Addr().String(),
		CACertPEM:   caPEM,
		ServerName:  "127.0.0.1",
		PoolSize:    2,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewUpstreamPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sh, hErr := pool.HealthHello(context.Background())
			if hErr != nil {
				errs <- hErr
				return
			}
			if sh.ClusterID != "cid-test" || sh.Term != 7 {
				errs <- io.ErrUnexpectedEOF
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("HealthHello error: %v", e)
	}
	if got := helloCount.Load(); got != 1 {
		t.Fatalf("expected concurrent HealthHello flood to coalesce to 1 CmdHello, got %d", got)
	}

	// Cached calls within 1.5s TTL must not dial upstream again.
	for i := 0; i < 5; i++ {
		sh, hErr := pool.HealthHello(context.Background())
		if hErr != nil || sh.ServerVersion != "3.2.0" {
			t.Fatalf("cached HealthHello failed: %v %+v", hErr, sh)
		}
	}
	if got := helloCount.Load(); got != 1 {
		t.Fatalf("expected cached HealthHello hits to stay at 1 CmdHello, got %d", got)
	}
}

func TestWave1_ExtractHTTPClientIPRightmost(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/query", nil)
	req.RemoteAddr = "10.0.0.9:12345"
	req.Header.Add("X-Forwarded-For", "1.1.1.1, 2.2.2.2")
	req.Header.Add("X-Forwarded-For", "3.3.3.3, not-an-ip")

	if got := extractHTTPClientIP(req, true); got != "3.3.3.3" {
		t.Fatalf("expected rightmost valid XFF IP 3.3.3.3, got %q", got)
	}
	if got := extractHTTPClientIP(req, false); got != "10.0.0.9" {
		t.Fatalf("expected RemoteAddr IP 10.0.0.9 when untrusted, got %q", got)
	}

	req6 := httptest.NewRequest(http.MethodPost, "/v1/query", nil)
	req6.RemoteAddr = "10.0.0.9:12345"
	req6.Header.Set("X-Forwarded-For", "203.0.113.5, 2001:db8::1")
	if got := extractHTTPClientIP(req6, true); got != "2001:db8::1" {
		t.Fatalf("expected IPv6 2001:db8::1, got %q", got)
	}
}

func TestWave1_CollectionsRESTEscapedPathAndRollupEmptyBody(t *testing.T) {
	srvCert, caPEM := wave1SelfSignedTLS(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var seenMGetCols []string
	var seenQueryCol string
	var seenMinLSN any
	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, rErr := protocol.ReadCommandType(c)
					if rErr != nil {
						return
					}
					switch cmd {
					case protocol.CmdHello:
						_, _ = protocol.ReadHelloCommand(c)
						raw, _ := bson.Marshal(protocol.ServerHello{ProtocolVersion: 3, ServerVersion: "3.2.0", Role: "primary"})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					case protocol.CmdAuthToken:
						_, _ = protocol.ReadAuthTokenCommand(c)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					case protocol.CmdCollectionItemGetMany:
						col, _, _ := protocol.ReadCollectionItemGetManyCommand(c)
						mu.Lock()
						seenMGetCols = append(seenMGetCols, col)
						mu.Unlock()
						raw, _ := bson.Marshal(bson.M{"results": bson.A{}, "missing": bson.A{"k1"}})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					case protocol.CmdRollupQuery:
						_, _, _, _ = protocol.ReadRollupQueryCommand(c)
						raw, _ := bson.Marshal(bson.M{"results": bson.A{bson.M{"cnt": 3}}})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					case protocol.CmdCollectionQuery:
						col, qBytes, _ := protocol.ReadCollectionQueryCommand(c)
						var q bson.M
						_ = bson.Unmarshal(qBytes, &q)
						mu.Lock()
						seenQueryCol = col
						seenMinLSN = q["min_lsn"]
						mu.Unlock()
						raw, _ := bson.Marshal(bson.M{"results": bson.A{bson.M{"_id": "k1", "ok": true}}})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					default:
						_ = protocol.DiscardCommandPayload(c, cmd)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					}
				}
			}(conn)
		}
	}()

	gw, err := StartGateway(GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: UpstreamConfig{
			Addr:           ln.Addr().String(),
			CACertPEM:      caPEM,
			ServerName:     "127.0.0.1",
			PoolSize:       4,
			DialTimeout:    3 * time.Second,
			RequestTimeout: 5 * time.Second,
			AcquireTimeout: 3 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	base := "http://" + gw.Addr()
	// 1. Extra path segment on /documents/{key}/extra must return 404.
	patchReq, _ := http.NewRequest(http.MethodPatch, base+"/v1/collections/col/documents/k1/extra", bytes.NewReader([]byte(`{"$set":{"a":1}}`)))
	patchReq.Header.Set("Authorization", "Bearer tok")
	patchReq.Header.Set("Content-Type", "application/json")
	patchResp, err := http.DefaultClient.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH extra: %v", err)
	}
	_ = patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for /documents/k1/extra, got %d", patchResp.StatusCode)
	}

	// 2. %2F stays inside the collection name segment (single unescape -> "my/col").
	mgReq1, _ := http.NewRequest(http.MethodPost, base+"/v1/collections/my%2Fcol/mget", bytes.NewReader([]byte(`{"keys":["k1"]}`)))
	mgReq1.Header.Set("Authorization", "Bearer tok")
	mgReq1.Header.Set("Content-Type", "application/json")
	mgResp1, err := http.DefaultClient.Do(mgReq1)
	if err != nil || mgResp1.StatusCode != http.StatusOK {
		t.Fatalf("mget %%2F failed: resp=%v err=%v", mgResp1, err)
	}
	_ = mgResp1.Body.Close()

	// 3. %252F is only unescaped ONCE -> "a%2Fb" (not "a/b").
	mgReq2, _ := http.NewRequest(http.MethodPost, base+"/v1/collections/a%252Fb/mget", bytes.NewReader([]byte(`{"keys":["k1"]}`)))
	mgReq2.Header.Set("Authorization", "Bearer tok")
	mgReq2.Header.Set("Content-Type", "application/json")
	mgResp2, err := http.DefaultClient.Do(mgReq2)
	if err != nil || mgResp2.StatusCode != http.StatusOK {
		t.Fatalf("mget %%252F failed: resp=%v err=%v", mgResp2, err)
	}
	_ = mgResp2.Body.Close()

	mu.Lock()
	gotCols := append([]string(nil), seenMGetCols...)
	mu.Unlock()
	if len(gotCols) != 2 || gotCols[0] != "my/col" || gotCols[1] != "a%2Fb" {
		t.Fatalf("unexpected unescaped collection names: %v", gotCols)
	}

	// 4. Empty rollup query body (including whitespace) succeeds with 200.
	rReq, _ := http.NewRequest(http.MethodPost, base+"/v1/collections/col/rollups/r1/query", bytes.NewReader([]byte("   \n")))
	rReq.Header.Set("Authorization", "Bearer tok")
	rReq.Header.Set("Content-Type", "application/json")
	rResp, err := http.DefaultClient.Do(rReq)
	if err != nil || rResp.StatusCode != http.StatusOK {
		t.Fatalf("empty rollup query failed: resp=%v err=%v", rResp, err)
	}
	_ = rResp.Body.Close()

	// 5. op="get" with min_lsn > 0 in static mode (repPool == nil) enforces min_lsn via CmdCollectionQuery.
	gReq, _ := http.NewRequest(http.MethodPost, base+"/v1/rpc", bytes.NewReader([]byte(`{"op":"get","collection":"orders","key":"k1","min_lsn":42}`)))
	gReq.Header.Set("Authorization", "Bearer tok")
	gReq.Header.Set("Content-Type", "application/json")
	gResp, err := http.DefaultClient.Do(gReq)
	if err != nil || gResp.StatusCode != http.StatusOK {
		t.Fatalf("causal get failed: resp=%v err=%v", gResp, err)
	}
	_ = gResp.Body.Close()

	mu.Lock()
	qCol, qLSN := seenQueryCol, seenMinLSN
	mu.Unlock()
	if qCol != "orders" || qLSN == nil {
		t.Fatalf("expected op=get with min_lsn>0 to use CmdCollectionQuery, got col=%q min_lsn=%#v", qCol, qLSN)
	}
}

func TestWave1_ResolverInvalidateReplicaAndBestIdx(t *testing.T) {
	res, err := newMultiTenantResolver(ResolverConfig{
		URL:            "http://127.0.0.1:1",
		CacheTTL:       time.Minute,
		MaxTenantPools: 4,
	}, UpstreamConfig{Host: "127.0.0.1", Port: 5876})
	if err != nil {
		t.Fatalf("newMultiTenantResolver: %v", err)
	}
	defer func() { _ = res.Close() }()

	res.routeMu.Lock()
	ent := &routeCacheEntry{
		hostKey: "tenant.example.com",
		resolved: ResolvedEndpoint{
			EndpointID: "ep-prim",
			Host:       "10.0.0.1",
			Port:       5876,
			Status:     "ready",
			Replicas: []ResolvedReplicaTarget{
				{EndpointID: "ep-rep-1", Host: "10.0.0.2", Port: 5876, LastLSN: 100},
			},
		},
		expiresAt: time.Now().Add(time.Minute),
	}
	res.routeItems[ent.hostKey] = res.routeLRU.PushFront(ent)
	res.routeMu.Unlock()

	if evicted := res.Invalidate("ep-rep-1", ""); evicted != 1 {
		t.Fatalf("expected invalidating replica ep-rep-1 to evict primary route referencing it, evicted=%d", evicted)
	}
	res.routeMu.Lock()
	remaining := len(res.routeItems)
	res.routeMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 cached routes remaining, got %d", remaining)
	}
}
