package httpapi_test

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

func newMockSuspendedTLSUpstream(t *testing.T, cert tls.Certificate) (net.Listener, error) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var cmd [1]byte
				if _, err := io.ReadFull(conn, cmd[:]); err != nil {
					return
				}
				_, _ = protocol.ReadHelloCommand(conn)
				shBytes, _ := bson.Marshal(protocol.ServerHello{
					ProtocolVersion: 2,
					ServerVersion:   "2.1.0",
					Role:            "primary",
					Capabilities:    protocol.ServerCapabilitiesV2,
				})
				_ = protocol.WriteResponse(conn, protocol.StatusOk, "OK", shBytes)

				if _, err := io.ReadFull(conn, cmd[:]); err != nil {
					return
				}
				_, _, _ = protocol.ReadAuthenticateCommand(conn)
				seBytes := protocol.EncodeStructuredError(protocol.StructuredError{
					Code:      protocol.ErrCodeTenantSuspended,
					Message:   "ERROR: database instance is suspended (billing)",
					Retryable: false,
					Details:   map[string]any{"reason": "billing"},
				})
				_ = protocol.WriteResponse(conn, protocol.StatusError, "ERROR: database instance is suspended (billing)", seBytes)
			}(c)
		}
	}()
	return ln, nil
}

func TestWave1_HTTPAPI_SecurityMetricsInvalidationAndRootBlock(t *testing.T) {
	// 1. Fail-closed /internal/invalidate: StartGateway must reject AdminAddr when Resolver.Token is empty!
	if gwFail, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Resolver: httpapi.ResolverConfig{
			URL:       "http://127.0.0.1:59999",
			Token:     "",
			AdminAddr: "127.0.0.1:0",
		},
	}); err == nil {
		_ = gwFail.Close()
		t.Fatalf("expected StartGateway to fail-closed when Resolver.AdminAddr is set without Resolver.Token")
	}

	srvPort, certPath, _, stopSrv := startTempLunaServer(t, nil)
	defer stopSrv()
	caPEM, _ := os.ReadFile(certPath)

	var resolveHits atomic.Int32
	const resolverToken = "wave1-resolver-secret"
	resolverSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.URL.Query().Get("host")
		if host == "ep-main" || host == "ep-main.db.lunadb.test" {
			resolveHits.Add(1)
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-id-main",
				Host:       "127.0.0.1",
				Port:       srvPort,
				ServerName: "127.0.0.1",
				CAPEM:      string(caPEM),
				Status:     "ready",
			})
			return
		}
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}))
	defer resolverSrv.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			PoolSize:       4,
			DialTimeout:    3 * time.Second,
			RequestTimeout: 5 * time.Second,
		},
		Resolver: httpapi.ResolverConfig{
			URL:                 resolverSrv.URL,
			Token:               resolverToken,
			AdminAddr:           "127.0.0.1:0",
			TrustEndpointHeader: true,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := &http.Client{Timeout: 5 * time.Second}
	gwURL := "http://" + gw.Addr()

	// 2. Flood 150 random unknown Host headers -> MetricsText() must contain "_unresolved" and ZERO attacker hostnames!
	for i := 0; i < 150; i++ {
		attackerHost := fmt.Sprintf("attacker-random-%d.evil.test", i)
		st, hdrs, _ := doGatewayReq(t, hc, gwURL+"/v1/health", attackerHost, "", nil)
		if st != http.StatusNotFound {
			t.Fatalf("expected 404 for unknown host, got %d", st)
		}
		if hdrs.Get("X-LunaDB-Resolved-Endpoint") != "" {
			t.Fatalf("X-LunaDB-Resolved-Endpoint must never be emitted on HTTP responses")
		}
	}
	metricsBefore := gw.MetricsText()
	if strings.Contains(metricsBefore, "attacker-random-") {
		t.Fatalf("P0-05 regression: untrusted Host leaked into Prometheus metrics:\n%s", metricsBefore)
	}
	if !strings.Contains(metricsBefore, `endpoint_id="_unresolved"`) {
		t.Fatalf("expected _unresolved metrics bucket, got:\n%s", metricsBefore)
	}

	// 3. Populate both slug ("ep-main") and FQDN ("ep-main.db.lunadb.test") routes, then Invalidate("", "ep-main") -> both must evict!
	basicAdmin := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:httpadminpass"))
	for _, hName := range []string{"ep-main", "ep-main.db.lunadb.test"} {
		st, hdrs, _ := doGatewayReq(t, hc, gwURL+"/v1/rpc", hName, basicAdmin, map[string]any{"op": "collection_list"})
		if st != http.StatusOK {
			t.Fatalf("expected 200 on %s, got %d", hName, st)
		}
		if hdrs.Get("X-LunaDB-Resolved-Endpoint") != "" {
			t.Fatalf("X-LunaDB-Resolved-Endpoint leaked on 200 response")
		}
	}
	hitsBeforeInv := resolveHits.Load()
	evicted := gw.InvalidateEndpoint("", "ep-main")
	if evicted < 2 {
		t.Fatalf("expected Invalidate('', 'ep-main') to evict both slug + FQDN routes and pool, got evicted=%d", evicted)
	}
	if strings.Contains(gw.MetricsText(), `endpoint_id="ep-id-main"`) {
		t.Fatalf("expected Invalidate to purge ep-id-main metrics entry")
	}
	// Requesting FQDN again must re-query resolver (proving sibling FQDN alias was evicted too!)
	stAfter, _, _ := doGatewayReq(t, hc, gwURL+"/v1/rpc", "ep-main.db.lunadb.test", basicAdmin, map[string]any{"op": "collection_list"})
	if stAfter != http.StatusOK || resolveHits.Load() <= hitsBeforeInv {
		t.Fatalf("expected FQDN route to re-resolve after slug invalidation")
	}

	// 4. Root login over HTTP/2 Edge API must be blocked with 403 (Basic & /v1/auth/token)!
	basicRoot := "Basic " + base64.StdEncoding.EncodeToString([]byte("root:httprootpass"))
	stRootBasic, _, bodyRootBasic := doGatewayReq(t, hc, gwURL+"/v1/rpc", "ep-main", basicRoot, map[string]any{"op": "collection_list"})
	if stRootBasic != http.StatusForbidden {
		t.Fatalf("expected 403 blocking root Basic auth on HTTP gateway, got %d %v", stRootBasic, bodyRootBasic)
	}
	stRootTok, _, bodyRootTok := doGatewayReq(t, hc, gwURL+"/v1/auth/token", "ep-main", "", map[string]any{
		"username": "root",
		"password": "httprootpass",
	})
	if stRootTok != http.StatusForbidden {
		t.Fatalf("expected 403 blocking root /v1/auth/token on HTTP gateway, got %d %v", stRootTok, bodyRootTok)
	}

	// 5. Per-client-IP auth rate limiter blocks attacker IP (429) without locking out legitimate client IP!
	badBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:wrong-password"))
	got429 := false
	for i := 0; i < 12; i++ {
		req, _ := http.NewRequest(http.MethodPost, gwURL+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
		req.Host = "ep-main"
		req.Header.Set("X-Forwarded-For", "203.0.113.99")
		req.Header.Set("Authorization", badBasic)
		req.Header.Set("Content-Type", "application/json")
		resp, rErr := hc.Do(req)
		if rErr != nil {
			t.Fatalf("attacker req failed: %v", rErr)
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			got429 = true
			break
		}
	}
	if !got429 {
		t.Fatalf("expected attacker IP 203.0.113.99 to be rate-limited with 429 after repeated auth failures")
	}

	// Legitimate client from a different IP must still succeed with 200!
	legitReq, _ := http.NewRequest(http.MethodPost, gwURL+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
	legitReq.Host = "ep-main"
	legitReq.Header.Set("X-Forwarded-For", "198.51.100.7")
	legitReq.Header.Set("Authorization", basicAdmin)
	legitReq.Header.Set("Content-Type", "application/json")
	legitResp, err := hc.Do(legitReq)
	if err != nil {
		t.Fatalf("legit req failed: %v", err)
	}
	_ = legitResp.Body.Close()
	if legitResp.StatusCode != http.StatusOK {
		t.Fatalf("expected legitimate client IP to succeed with 200 during attacker IP lockout, got %d", legitResp.StatusCode)
	}
}

func TestWave1_HTTPAPI_P107_TenantSuspendedMapsTo503Not401(t *testing.T) {
	// Mock upstream TLS server that succeeds CmdHello and rejects CmdAuthenticate with ERR_TENANT_SUSPENDED
	dir := t.TempDir()
	certPath := dir + "/srv.crt"
	keyPath := dir + "/srv.key"
	cert := generateSelfSignedCert(t, certPath, keyPath)

	ln, err := newMockSuspendedTLSUpstream(t, cert)
	if err != nil {
		t.Fatalf("mock upstream: %v", err)
	}
	defer ln.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Addr:       ln.Addr().String(),
			CACertPath: certPath,
			ServerName: "127.0.0.1",
			PoolSize:   2,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := &http.Client{Timeout: 5 * time.Second}
	gwURL := "http://" + gw.Addr()
	basicAdmin := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:anypass"))

	stRPC, _, bodyRPC := doGatewayReq(t, hc, gwURL+"/v1/rpc", "", basicAdmin, map[string]any{"op": "collection_list"})
	if stRPC != http.StatusServiceUnavailable || bodyRPC["code"] != protocol.ErrCodeTenantSuspended {
		t.Fatalf("expected 503 ERR_TENANT_SUSPENDED on suspended upstream auth, got %d %+v", stRPC, bodyRPC)
	}

	stTok, _, bodyTok := doGatewayReq(t, hc, gwURL+"/v1/auth/token", "", "", map[string]any{
		"username": "admin",
		"password": "anypass",
	})
	if stTok != http.StatusServiceUnavailable || bodyTok["code"] != protocol.ErrCodeTenantSuspended {
		t.Fatalf("expected 503 ERR_TENANT_SUSPENDED on /v1/auth/token, got %d %+v", stTok, bodyTok)
	}
}

