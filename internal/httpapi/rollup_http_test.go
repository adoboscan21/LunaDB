package httpapi_test

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"lunadb/internal/httpapi"
)

func TestPhase5_EdgeRollupsRESTLifecycle(t *testing.T) {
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
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           srvPort,
			CACertPath:     certPath,
			PoolSize:       4,
			DialTimeout:    5 * time.Second,
			RequestTimeout: 10 * time.Second,
			AcquireTimeout: 5 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := newHTTP2TestClient(certPath)
	baseURL := "https://" + gw.Addr()

	doJSON := func(method, path string, body any, auth string) (int, map[string]any) {
		t.Helper()
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, baseURL+path, r)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}

	st, tokBody := doJSON(http.MethodPost, "/v1/auth/token", map[string]any{"username": "admin", "password": "httpadminpass"}, "")
	if st != 200 {
		t.Fatalf("auth token failed: %d %v", st, tokBody)
	}
	authHdr := "Bearer " + tokBody["token"].(string)

	// Create collection + seed 2 docs via /v1/rpc
	st, body := doJSON(http.MethodPost, "/v1/rpc", map[string]any{"op": "collection_create", "collection": "sales_http"}, authHdr)
	if st != 200 {
		t.Fatalf("create_collection failed: %d %v", st, body)
	}
	_, _ = doJSON(http.MethodPost, "/v1/rpc", map[string]any{"op": "set", "collection": "sales_http", "key": "s1", "doc": map[string]any{"_id": "s1", "region": "us", "amt": 12.5}}, authHdr)
	_, _ = doJSON(http.MethodPost, "/v1/rpc", map[string]any{"op": "set", "collection": "sales_http", "key": "s2", "doc": map[string]any{"_id": "s2", "region": "us", "amt": 7.5}}, authHdr)

	// POST /v1/collections/sales_http/rollups
	st, created := doJSON(http.MethodPost, "/v1/collections/sales_http/rollups", map[string]any{
		"name":     "by_region",
		"group_by": []string{"region"},
		"metrics": []map[string]any{
			{"alias": "cnt", "func": "count", "field": "*"},
			{"alias": "sum_amt", "func": "sum", "field": "amt"},
		},
	}, authHdr)
	if st != 200 || created["ok"] != true {
		t.Fatalf("POST rollups failed: %d %v", st, created)
	}

	// GET /v1/collections/sales_http/rollups
	st, listed := doJSON(http.MethodGet, "/v1/collections/sales_http/rollups", nil, authHdr)
	if st != 200 || len(listed["rollups"].([]any)) != 1 {
		t.Fatalf("GET rollups failed: %d %v", st, listed)
	}

	// POST /v1/collections/sales_http/rollups/by_region/query
	st, qRes := doJSON(http.MethodPost, "/v1/collections/sales_http/rollups/by_region/query", map[string]any{
		"order_by": []map[string]any{{"field": "region", "direction": "asc"}},
	}, authHdr)
	if st != 200 {
		t.Fatalf("POST rollup query failed: %d %v", st, qRes)
	}
	rows := qRes["results"].([]any)
	if len(rows) != 1 || rows[0].(map[string]any)["sum_amt"] != float64(20) {
		t.Fatalf("unexpected rollup query rows: %v", rows)
	}

	// DELETE /v1/collections/sales_http/rollups/by_region
	st, delRes := doJSON(http.MethodDelete, "/v1/collections/sales_http/rollups/by_region", nil, authHdr)
	if st != 200 || delRes["ok"] != true {
		t.Fatalf("DELETE rollup failed: %d %v", st, delRes)
	}
	st, listed2 := doJSON(http.MethodGet, "/v1/collections/sales_http/rollups", nil, authHdr)
	if st != 200 || len(listed2["rollups"].([]any)) != 0 {
		t.Fatalf("expected 0 rollups after delete: %d %v", st, listed2)
	}
}
