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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lunadb/internal/httpapi"
)

// pausableTCPRelay forwards TCP bytes between Replica and Primary until paused=true,
// allowing deterministic testing of both fast replica RYOW hits (<=40ms) and lagged replica 40ms fallback to primary.
type pausableTCPRelay struct {
	ln     net.Listener
	target string
	paused atomic.Bool
	mu     sync.Mutex
	conns  []net.Conn
}

func startPausableTCPRelay(t *testing.T, targetAddr string) *pausableTCPRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("startPausableTCPRelay: %v", err)
	}
	r := &pausableTCPRelay{ln: ln, target: targetAddr}
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			if r.paused.Load() {
				_ = c.Close()
				continue
			}
			up, dErr := net.DialTimeout("tcp", r.target, 3*time.Second)
			if dErr != nil {
				_ = c.Close()
				continue
			}
			r.mu.Lock()
			r.conns = append(r.conns, c, up)
			r.mu.Unlock()
			go func() {
				_, _ = io.Copy(up, c)
				_ = up.Close()
				_ = c.Close()
			}()
			go func() {
				buf := make([]byte, 16*1024)
				for {
					n, rErr := up.Read(buf)
					if n > 0 {
						for r.paused.Load() {
							time.Sleep(15 * time.Millisecond)
						}
						if _, wErr := c.Write(buf[:n]); wErr != nil {
							break
						}
					}
					if rErr != nil {
						break
					}
				}
				_ = c.Close()
				_ = up.Close()
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		r.mu.Lock()
		for _, c := range r.conns {
			_ = c.Close()
		}
		r.mu.Unlock()
	})
	return r
}

func doCausalGatewayReq(
	t *testing.T,
	hc *http.Client,
	urlStr string,
	hostHeader string,
	authHdr string,
	extraHeaders map[string]string,
	body any,
) (int, http.Header, map[string]any) {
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
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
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

func TestPhaseH_CausalSecondaryPreferred_RYOW_LaggedPrimaryFallback_DefaultPrimaryCompat_And_AdminRepoint(t *testing.T) {
	portP1, certP1, _, stopP1 := startTempLunaServer(t, []string{
		"LUNADB_ROLE=primary",
		"LUNADB_REPL_ENABLED=true",
	})
	defer stopP1()
	caPEMP1, _ := os.ReadFile(certP1)

	relay := startPausableTCPRelay(t, fmt.Sprintf("127.0.0.1:%d", portP1))

	var repExtra []string
	var repSock string
	if runtime.GOOS != "windows" {
		repSock = filepath.Join(t.TempDir(), "replica.sock")
		repExtra = append(repExtra, "LUNADB_ADMIN_SOCKET="+repSock)
	}
	repExtra = append(repExtra,
		"LUNADB_ROLE=replica",
		"LUNADB_REPL_ENABLED=true",
		"LUNADB_PRIMARY_ADDR="+relay.ln.Addr().String(),
		"LUNADB_REPL_CERT_PATH="+certP1,
		"LUNADB_REPL_SERVER_NAME=localhost",
		"LUNADB_REPL_USER=root",
		"LUNADB_REPL_PASSWORD=httprootpass",
	)
	portRep, certRep, _, stopRep := startTempLunaServer(t, repExtra)
	defer stopRep()
	caPEMRep, _ := os.ReadFile(certRep)

	const resolverToken = "phase-h-resolver-tok"
	resolverSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+resolverToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
			EndpointID: "ep-prim-1",
			Host:       "127.0.0.1",
			Port:       portP1,
			ServerName: "localhost",
			CAPEM:      string(caPEMP1),
			PoolSize:   4,
			Status:     "ready",
			Replicas: []httpapi.ResolvedReplicaTarget{
				{
					EndpointID: "ep-rep-1",
					Host:       "127.0.0.1",
					Port:       portRep,
					ServerName: "localhost",
					CAPEM:      string(caPEMRep),
					LastLSN:    1,
				},
			},
		})
	}))
	defer resolverSrv.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Resolver: httpapi.ResolverConfig{
			URL:            resolverSrv.URL,
			Token:          resolverToken,
			CacheTTL:       30 * time.Second,
			MaxTenantPools: 8,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := &http.Client{Timeout: 10 * time.Second}
	baseURL := "http://" + gw.Addr()
	const tenantHost = "ep-causal.lunadb.test"

	st, _, tokRes := doCausalGatewayReq(t, hc, baseURL+"/v1/auth/token", tenantHost, "", nil, map[string]any{
		"username": "admin",
		"password": "httpadminpass",
	})
	if st != http.StatusOK {
		t.Fatalf("auth token failed: %d %v", st, tokRes)
	}
	bearer := "Bearer " + tokRes["token"].(string)

	// 1. Write doc1 on Primary -> capture X-LunaDB-LSN!
	st, hdr1, setRes1 := doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, nil, map[string]any{
		"op":         "set",
		"collection": "posts",
		"key":        "p1",
		"doc":        map[string]any{"title": "Hello Causal Replica"},
	})
	if st != http.StatusOK {
		t.Fatalf("RPC set p1 failed: %d %v", st, setRes1)
	}
	lsn1Str := hdr1.Get("X-LunaDB-LSN")
	lsn1, err := strconv.ParseUint(lsn1Str, 10, 64)
	if err != nil || lsn1 == 0 {
		t.Fatalf("expected non-zero X-LunaDB-LSN header on write, got %q (body=%v)", lsn1Str, setRes1)
	}

	// (a) Clients WITHOUT X-LunaDB-Read-Preference ALWAYS read from primary (Mandatory Refinement #3)!
	st, hdrDefault, defOut := doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, nil, map[string]any{
		"op":         "get",
		"collection": "posts",
		"key":        "p1",
	})
	if st != http.StatusOK || defOut["found"] != true || hdrDefault.Get("X-LunaDB-Read-Source") != "" {
		t.Fatalf("expected default read (no readPreference) to go directly to primary, got st=%d src=%q body=%v",
			st, hdrDefault.Get("X-LunaDB-Read-Source"), defOut)
	}

	// (b) Wait for replica initial bcrypt handshake + WAL stream under -race, then verify secondaryPreferred serves from REPLICA!
	var hdrRepGet http.Header
	var repGetOut map[string]any
	repReadyDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(repReadyDeadline) {
		st, hdrRepGet, repGetOut = doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, map[string]string{
			"X-LunaDB-Read-Preference": "secondaryPreferred",
			"X-LunaDB-Min-LSN":         lsn1Str,
		}, map[string]any{
			"op":         "get",
			"collection": "posts",
			"key":        "p1",
		})
		if st == http.StatusOK && repGetOut["found"] == true && hdrRepGet.Get("X-LunaDB-Read-Source") == "replica" {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if st != http.StatusOK || repGetOut["found"] != true || hdrRepGet.Get("X-LunaDB-Read-Source") != "replica" {
		t.Fatalf("expected secondaryPreferred get at caught-up LSN %s to serve from replica, got st=%d src=%q body=%v",
			lsn1Str, st, hdrRepGet.Get("X-LunaDB-Read-Source"), repGetOut)
	}

	st, hdrRepQ, repQOut := doCausalGatewayReq(t, hc, baseURL+"/v1/query", tenantHost, bearer, map[string]string{
		"X-LunaDB-Read-Preference": "secondaryPreferred",
		"X-LunaDB-Min-LSN":         lsn1Str,
	}, map[string]any{
		"collection": "posts",
		"query":      map[string]any{"filter": map[string]any{"field": "_id", "op": "=", "value": "p1"}},
	})
	if st != http.StatusOK || hdrRepQ.Get("X-LunaDB-Read-Source") != "replica" {
		t.Fatalf("expected secondaryPreferred /v1/query at caught-up LSN to serve from replica, got st=%d src=%q body=%v",
			st, hdrRepQ.Get("X-LunaDB-Read-Source"), repQOut)
	}

	// 2. Pause replication stream, write p2 (lsn2 > lsn1), and immediately read with secondaryPreferred + min_lsn=lsn2:
	// Replica waits 40ms -> ERR_REPLICA_LAG_EXCEEDED -> Gateway transparently falls back to PRIMARY with 100% RYOW!
	relay.paused.Store(true)
	st, hdr2, setRes2 := doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, nil, map[string]any{
		"op":         "set",
		"collection": "posts",
		"key":        "p2",
		"doc":        map[string]any{"title": "Written While Replica Lagged"},
	})
	if st != http.StatusOK {
		t.Fatalf("RPC set p2 failed: %d %v", st, setRes2)
	}
	lsn2Str := hdr2.Get("X-LunaDB-LSN")

	st, hdrFallbackGet, fbGetOut := doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, map[string]string{
		"X-LunaDB-Read-Preference": "secondaryPreferred",
		"X-LunaDB-Min-LSN":         lsn2Str,
	}, map[string]any{
		"op":         "get",
		"collection": "posts",
		"key":        "p2",
	})
	if st != http.StatusOK || fbGetOut["found"] != true || hdrFallbackGet.Get("X-LunaDB-Read-Source") != "primary" {
		t.Fatalf("expected lagged replica to fallback transparently to primary for RYOW get, got st=%d src=%q body=%v",
			st, hdrFallbackGet.Get("X-LunaDB-Read-Source"), fbGetOut)
	}

	st, hdrFallbackQ, fbQOut := doCausalGatewayReq(t, hc, baseURL+"/v1/query", tenantHost, bearer, map[string]string{
		"X-LunaDB-Read-Preference": "secondaryPreferred",
		"X-LunaDB-Min-LSN":         lsn2Str,
	}, map[string]any{
		"collection": "posts",
		"query":      map[string]any{"filter": map[string]any{"field": "_id", "op": "=", "value": "p2"}},
	})
	if st != http.StatusOK || hdrFallbackQ.Get("X-LunaDB-Read-Source") != "primary" || len(fbQOut["results"].([]any)) != 1 {
		t.Fatalf("expected lagged replica /v1/query to fallback transparently to primary for RYOW, got st=%d src=%q body=%v",
			st, hdrFallbackQ.Get("X-LunaDB-Read-Source"), fbQOut)
	}

	// Unpause relay -> replica catches up to lsn2 -> subsequent secondaryPreferred read serves from replica again!
	relay.paused.Store(false)
	deadline := time.Now().Add(3 * time.Second)
	servedFromReplica := false
	for time.Now().Before(deadline) {
		st, hdrCatch, catchOut := doCausalGatewayReq(t, hc, baseURL+"/v1/rpc", tenantHost, bearer, map[string]string{
			"X-LunaDB-Read-Preference": "secondaryPreferred",
			"X-LunaDB-Min-LSN":         lsn2Str,
		}, map[string]any{
			"op":         "get",
			"collection": "posts",
			"key":        "p2",
		})
		if st == http.StatusOK && catchOut["found"] == true && hdrCatch.Get("X-LunaDB-Read-Source") == "replica" {
			servedFromReplica = true
			break
		}
		time.Sleep(60 * time.Millisecond)
	}
	if !servedFromReplica {
		t.Fatal("expected replica to resume serving secondaryPreferred reads once replication caught up to lsn2")
	}

	// 3. On Unix, exercise POST /admin/repoint switching the live replica to a newly promoted Term 2 primary!
	if repSock != "" {
		p2Sock := filepath.Join(t.TempDir(), "p2.sock")
		portP2, certP2, _, stopP2 := startTempLunaServer(t, []string{
			"LUNADB_ROLE=replica",
			"LUNADB_REPL_ENABLED=true",
			"LUNADB_PRIMARY_ADDR=" + fmt.Sprintf("127.0.0.1:%d", portP1),
			"LUNADB_REPL_CERT_PATH=" + certP1,
			"LUNADB_REPL_SERVER_NAME=localhost",
			"LUNADB_REPL_USER=root",
			"LUNADB_REPL_PASSWORD=httprootpass",
			"LUNADB_ADMIN_SOCKET=" + p2Sock,
		})
		defer stopP2()
		caPEMP2, _ := os.ReadFile(certP2)

		udsCall := func(sock, path string, payload any) (int, map[string]any) {
			udsCli := &http.Client{
				Timeout: 5 * time.Second,
				Transport: &http.Transport{
					DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
						var d net.Dialer
						return d.DialContext(ctx, "unix", sock)
					},
				},
			}
			var body io.Reader
			method := http.MethodGet
			if payload != nil {
				method = http.MethodPost
				b, _ := json.Marshal(payload)
				body = bytes.NewReader(b)
			}
			req, _ := http.NewRequest(method, "http://unix"+path, body)
			resp, rErr := udsCli.Do(req)
			if rErr != nil {
				t.Fatalf("UDS %s %s failed: %v", sock, path, rErr)
			}
			defer resp.Body.Close()
			var m map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&m)
			return resp.StatusCode, m
		}

		// Wait for P2 to catch up to lsn2, then promote P2 to Term 2 primary and repoint Replica 1 to P2!
		caughtUpP2 := false
		for i := 0; i < 80; i++ {
			stCode, u := udsCall(p2Sock, "/admin/usage", nil)
			if stCode == http.StatusOK {
				if lsnF, ok := u["last_lsn"].(float64); ok && uint64(lsnF) >= lsn1+1 {
					caughtUpP2 = true
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !caughtUpP2 {
			t.Fatal("expected P2 replica to catch up to lsn2 before promotion")
		}
		code, promOut := udsCall(p2Sock, "/admin/promote", map[string]any{
			"new_term":     2,
			"lease_id":     "lse-term2",
			"lease_ttl_ms": 15000,
		})
		if code != http.StatusOK {
			t.Fatalf("/admin/promote on P2 failed: %d %v", code, promOut)
		}

		code, repointOut := udsCall(repSock, "/admin/repoint", map[string]any{
			"primary_addr":        fmt.Sprintf("127.0.0.1:%d", portP2),
			"primary_ca_pem":      string(caPEMP2),
			"primary_server_name": "localhost",
			"min_term":            2,
		})
		if code != http.StatusOK {
			t.Fatalf("/admin/repoint on sibling replica failed: %d %v", code, repointOut)
		}

		// Verify sibling replica converges onto Term 2!
		convergedTerm2 := false
		for i := 0; i < 80; i++ {
			stCode, u := udsCall(repSock, "/admin/usage", nil)
			if stCode == http.StatusOK {
				if termF, ok := u["term"].(float64); ok && uint64(termF) == 2 {
					convergedTerm2 = true
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !convergedTerm2 {
			t.Fatal("expected repointed sibling replica to resync onto Term 2 without process restart!")
		}
	}
}
