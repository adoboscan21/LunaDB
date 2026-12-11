package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

func doGatewayReq(t *testing.T, hc *http.Client, urlStr, hostHeader string, authHdr string, body any) (int, http.Header, map[string]any) {
	t.Helper()
	var rdr io.Reader
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
		raw, _ := json.Marshal(body)
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, urlStr, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if hostHeader != "" {
		req.Host = hostHeader
	}
	if authHdr != "" {
		req.Header.Set("Authorization", authHdr)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s failed: %v", method, urlStr, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, resp.Header, out
}

func TestMultiTenantDynamicResolverSingleflightWakeInvalidateMetricsAndV21Errors(t *testing.T) {
	// Launch 2 completely isolated upstream lunadb-server tenants (Tenant A with admin socket on Unix, Tenant B with LeaseRequired=true)
	var sockA string
	var extraA []string
	if runtime.GOOS != "windows" {
		sockA = filepath.Join(t.TempDir(), "tenant_a.sock")
		extraA = append(extraA, "LUNADB_ADMIN_SOCKET="+sockA)
	}
	portA, certA, _, stopA := startTempLunaServer(t, extraA)
	defer stopA()
	caPEMA, _ := os.ReadFile(certA)

	portB, certB, _, stopB := startTempLunaServer(t, []string{"LUNADB_LEASE_REQUIRED=true"})
	defer stopB()
	caPEMB, _ := os.ReadFile(certB)

	var resolveCallsWaking atomic.Int32
	var wakingAttempts atomic.Int32

	const resolverToken = "secret-resolver-token-v21"
	resolverSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+resolverToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		host := r.URL.Query().Get("host")
		switch host {
		case "ep-a.lunadb.test":
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-a",
				Host:       "127.0.0.1",
				Port:       portA,
				ServerName: "localhost",
				CAPEM:      string(caPEMA),
				PoolSize:   8,
				Status:     "ready",
			})
		case "ep-b-fenced.lunadb.test":
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-b",
				Host:       "127.0.0.1",
				Port:       portB,
				ServerName: "localhost",
				CAPEM:      string(caPEMB),
				PoolSize:   4,
				Status:     "ready",
			})
		case "ep-waking.lunadb.test":
			resolveCallsWaking.Add(1)
			// Return 202 waking twice, then 200 ready on 3rd poll!
			if wakingAttempts.Add(1) <= 2 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
					EndpointID:   "ep-waking",
					Status:       "waking",
					RetryAfterMs: 60,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-waking",
				Host:       "127.0.0.1",
				Port:       portA,
				ServerName: "localhost",
				CAPEM:      string(caPEMA),
				PoolSize:   4,
				Status:     "ready",
			})
		case "ep-stuck-waking.lunadb.test":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID:   "ep-stuck",
				Status:       "waking",
				RetryAfterMs: 120,
			})
		case "ep-suspended.lunadb.test":
			w.WriteHeader(http.StatusLocked)
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-susp",
				Status:     "suspended",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer resolverSrv.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Resolver: httpapi.ResolverConfig{
			URL:            resolverSrv.URL,
			Token:          resolverToken,
			CacheTTL:       30 * time.Second,
			WakeTimeout:    400 * time.Millisecond,
			MaxTenantPools: 8,
			TenantIdleTTL:  2 * time.Minute,
			AdminAddr:      "127.0.0.1:0",
		},
	})
	if err != nil {
		t.Fatalf("StartGateway multi-tenant failed: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := &http.Client{Timeout: 5 * time.Second}
	baseURL := "http://" + gw.Addr()

	// 1. Loopback healthcheck without tenant Host succeeds directly
	st, _, hRes := doGatewayReq(t, hc, baseURL+"/v1/health", "127.0.0.1", "", nil)
	if st != http.StatusOK || hRes["mode"] != "multi_tenant" {
		t.Fatalf("expected loopback multi_tenant health 200, got %d %v", st, hRes)
	}

	// 2. Authenticate and write isolated data into Tenant A
	st, _, tokRes := doGatewayReq(t, hc, baseURL+"/v1/auth/token", "ep-a.lunadb.test", "", map[string]any{
		"username": "admin",
		"password": "httpadminpass",
	})
	if st != http.StatusOK {
		t.Fatalf("IssueToken ep-a failed: %d %v", st, tokRes)
	}
	bearerA := "Bearer " + tokRes["token"].(string)

	st, _, setRes := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-a.lunadb.test", bearerA, map[string]any{
		"op":         "set",
		"collection": "tenants",
		"key":        "t1",
		"doc":        map[string]any{"name": "Tenant-A"},
	})
	if st != http.StatusOK {
		t.Fatalf("RPC set ep-a failed: %d %v", st, setRes)
	}

	// 3. Singleflight Scale-to-Zero wake-up coalescing: 10 concurrent requests hit ep-waking.lunadb.test
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _, body := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-waking.lunadb.test", bearerA, map[string]any{
				"op":         "get",
				"collection": "tenants",
				"key":        "t1",
			})
			if code != http.StatusOK || body["found"] != true {
				errs <- fmt.Errorf("waking request failed: code=%d body=%v", code, body)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	// Because of singleflight coalescing, resolver was polled only ~3 times total (NOT 10*3 = 30 times!)
	if gotCalls := resolveCallsWaking.Load(); gotCalls > 4 {
		t.Fatalf("singleflight failed to coalesce wake-up polls: expected <=4 calls, got %d", gotCalls)
	}

	// 4. Wake timeout -> 503 ERR_ENDPOINT_WAKING + Retry-After: 1
	st, hdrs, wakeErr := doGatewayReq(t, hc, baseURL+"/v1/health", "ep-stuck-waking.lunadb.test", "", nil)
	if st != http.StatusServiceUnavailable || wakeErr["code"] != protocol.ErrCodeEndpointWaking || hdrs.Get("Retry-After") != "1" {
		t.Fatalf("expected 503 ERR_ENDPOINT_WAKING with Retry-After=1, got %d hdr=%v body=%v", st, hdrs, wakeErr)
	}

	// 5. Resolver 423 Locked -> 503 ERR_TENANT_SUSPENDED, and 404 -> 404 ERR_ENDPOINT_NOT_FOUND
	st, _, suspBody := doGatewayReq(t, hc, baseURL+"/v1/health", "ep-suspended.lunadb.test", "", nil)
	if st != http.StatusServiceUnavailable || suspBody["code"] != protocol.ErrCodeTenantSuspended {
		t.Fatalf("expected 503 ERR_TENANT_SUSPENDED, got %d %v", st, suspBody)
	}
	st, _, nfBody := doGatewayReq(t, hc, baseURL+"/v1/health", "ep-unknown.lunadb.test", "", nil)
	if st != http.StatusNotFound || nfBody["code"] != "ERR_ENDPOINT_NOT_FOUND" {
		t.Fatalf("expected 404 ERR_ENDPOINT_NOT_FOUND, got %d %v", st, nfBody)
	}

	// 6. Tenant B has LUNADB_LEASE_REQUIRED=true with no lease -> writes return 503 ERR_FENCED_PRIMARY + Retry-After: 1!
	st, _, tokResB := doGatewayReq(t, hc, baseURL+"/v1/auth/token", "ep-b-fenced.lunadb.test", "", map[string]any{
		"username": "admin",
		"password": "httpadminpass",
	})
	if st != http.StatusOK {
		t.Fatalf("IssueToken ep-b failed: %d %v", st, tokResB)
	}
	bearerB := "Bearer " + tokResB["token"].(string)
	st, hdrB, fencedBody := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-b-fenced.lunadb.test", bearerB, map[string]any{
		"op":         "set",
		"collection": "items",
		"key":        "f1",
		"doc":        map[string]any{"x": 1},
	})
	if st != http.StatusServiceUnavailable || fencedBody["code"] != protocol.ErrCodeFencedPrimary || hdrB.Get("Retry-After") != "1" {
		t.Fatalf("expected 503 ERR_FENCED_PRIMARY on fenced primary, got %d hdr=%v body=%v", st, hdrB, fencedBody)
	}

	// 7. On Unix, exercise live UDS /admin/quota & /admin/suspend against Tenant A to verify 507/402 ERR_QUOTA_EXCEEDED and 429 ERR_RATE_LIMITED!
	if sockA != "" {
		udsClient := &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					return d.DialContext(ctx, "unix", sockA)
				},
			},
		}
		postAdmin := func(path string, payload any) {
			b, _ := json.Marshal(payload)
			req, _ := http.NewRequest(http.MethodPost, "http://unix"+path, bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			resp, err := udsClient.Do(req)
			if err != nil {
				t.Fatalf("UDS %s failed: %v", path, err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}

		// Disk quota exceeded -> HTTP 507 Insufficient Storage + ERR_QUOTA_EXCEEDED
		postAdmin("/admin/quota", map[string]any{"max_disk_bytes": 1})
		st, _, qBody := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-a.lunadb.test", bearerA, map[string]any{
			"op":         "set",
			"collection": "tenants",
			"key":        "t_over_disk",
			"doc":        map[string]any{"name": "blocked"},
		})
		if st != http.StatusInsufficientStorage || qBody["code"] != protocol.ErrCodeQuotaExceeded {
			t.Fatalf("expected 507 ERR_QUOTA_EXCEEDED for disk quota, got %d %v", st, qBody)
		}

		// ReadOnly quota enforced -> HTTP 402 Payment Required + ERR_QUOTA_EXCEEDED
		postAdmin("/admin/quota", map[string]any{"max_disk_bytes": 0, "read_only": true})
		st, _, roBody := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-a.lunadb.test", bearerA, map[string]any{
			"op":         "set",
			"collection": "tenants",
			"key":        "t_over_ro",
			"doc":        map[string]any{"name": "blocked"},
		})
		if st != http.StatusPaymentRequired || roBody["code"] != protocol.ErrCodeQuotaExceeded {
			t.Fatalf("expected 402 ERR_QUOTA_EXCEEDED for read_only quota, got %d %v", st, roBody)
		}

		// Rate limit max_ops_per_sec=1 -> burst 1 consumed, immediate 2nd request returns 429 ERR_RATE_LIMITED!
		postAdmin("/admin/quota", map[string]any{"read_only": false, "max_ops_per_sec": 1})
		_, _, _ = doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-a.lunadb.test", bearerA, map[string]any{
			"op": "get", "collection": "tenants", "key": "t1",
		})
		st, rlHdr, rlBody := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-a.lunadb.test", bearerA, map[string]any{
			"op": "get", "collection": "tenants", "key": "t1",
		})
		if st != http.StatusTooManyRequests || rlBody["code"] != protocol.ErrCodeRateLimited || rlHdr.Get("Retry-After") != "1" {
			t.Fatalf("expected 429 ERR_RATE_LIMITED, got %d hdr=%v body=%v", st, rlHdr, rlBody)
		}
		postAdmin("/admin/quota", map[string]any{"max_ops_per_sec": 0})
	}

	// 8. Verify internal /metrics and POST /internal/invalidate on AdminAddr
	adminURL := "http://" + gw.ResolverAdminAddr()
	mResp, err := hc.Get(adminURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	mTextBytes, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	mText := string(mTextBytes)
	if !strings.Contains(mText, `lunadb_api_bytes_out_total{endpoint_id="ep-a"}`) || !strings.Contains(mText, "lunadb_api_active_tenant_pools") {
		t.Fatalf("expected per-endpoint egress metrics in /metrics, got:\n%s", mText)
	}

	// Unauthorized /internal/invalidate must fail with 401
	stUnauth, _, _ := doGatewayReq(t, hc, adminURL+"/internal/invalidate", "", "Bearer wrong", map[string]any{"endpoint_id": "ep-a"})
	if stUnauth != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthorized /internal/invalidate, got %d", stUnauth)
	}
	stInv, _, invBody := doGatewayReq(t, hc, adminURL+"/internal/invalidate", "", "Bearer "+resolverToken, map[string]any{"endpoint_id": "ep-a"})
	if stInv != http.StatusOK || invBody["evicted"].(float64) < 1 {
		t.Fatalf("expected /internal/invalidate to evict ep-a, got %d %v", stInv, invBody)
	}
}
