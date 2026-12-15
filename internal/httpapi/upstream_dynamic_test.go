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
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

// startCappedMockUpstream starts a real TLS 1.2+ mock lunadb-server that strictly enforces
// at most maxConns concurrent accepted connections (resetting excess sockets just like lunadb-server
// max_conns enforcement) and replies to CmdHello, CmdAuthenticate, and CmdCollectionList.
type cappedMockUpstream struct {
	ln           net.Listener
	host         string
	port         int
	certPath     string
	certPEM      string
	maxConns     int32
	activeConns  atomic.Int32
	peakConns    atomic.Int32
	acceptedOK   atomic.Int64
	rejectedCap  atomic.Int64
	requestsSeen atomic.Int64
	cmdDelayNs   atomic.Int64
	stopCh       chan struct{}
	stopOnce     sync.Once
	wg           sync.WaitGroup
}

func startCappedMockUpstream(t *testing.T, maxConns int, cmdDelay time.Duration) *cappedMockUpstream {
	t.Helper()
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	cert := generateSelfSignedCert(t, certPath, keyPath)
	pemBytes, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("read cert pem: %v", err)
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}

	host, portStr, _ := net.SplitHostPort(rawLn.Addr().String())
	var port int
	_, _ = fmt.Sscanf(portStr, "%d", &port)

	m := &cappedMockUpstream{
		ln:       rawLn,
		host:     host,
		port:     port,
		certPath: certPath,
		certPEM:  string(pemBytes),
		maxConns: int32(maxConns),
		stopCh:   make(chan struct{}),
	}
	m.cmdDelayNs.Store(int64(cmdDelay))

	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		for {
			rawConn, aErr := rawLn.Accept()
			if aErr != nil {
				return
			}
			cur := m.activeConns.Add(1)
			if cur > m.maxConns {
				m.activeConns.Add(-1)
				m.rejectedCap.Add(1)
				// Immediately close raw TCP socket (simulates lunadb-server max_conns gate -> TLS handshake EOF/reset)
				_ = rawConn.Close()
				continue
			}
			for {
				prev := m.peakConns.Load()
				if cur <= prev || m.peakConns.CompareAndSwap(prev, cur) {
					break
				}
			}
			m.acceptedOK.Add(1)

			m.wg.Add(1)
			go func(rc net.Conn) {
				defer m.wg.Done()
				defer func() {
					_ = rc.Close()
					m.activeConns.Add(-1)
				}()
				conn := tls.Server(rc, tlsCfg)
				if err := conn.Handshake(); err != nil {
					return
				}
				var cmd [1]byte
				for {
					if _, err := io.ReadFull(conn, cmd[:]); err != nil {
						return
					}
					switch protocol.CommandType(cmd[0]) {
					case protocol.CmdHello:
						if _, err := protocol.ReadHelloCommand(conn); err != nil {
							return
						}
						shBytes, _ := bson.Marshal(protocol.ServerHello{
							ProtocolVersion: 2,
							ServerVersion:   "3.0.0",
							Role:            "primary",
						})
						if err := protocol.WriteResponse(conn, protocol.StatusOk, "OK", shBytes); err != nil {
							return
						}
					case protocol.CmdAuthenticate:
						if _, _, err := protocol.ReadAuthenticateCommand(conn); err != nil {
							return
						}
						if err := protocol.WriteResponse(conn, protocol.StatusOk, "OK", nil); err != nil {
							return
						}
					case protocol.CmdCollectionList:
						m.requestsSeen.Add(1)
						if d := time.Duration(m.cmdDelayNs.Load()); d > 0 {
							select {
							case <-time.After(d):
							case <-m.stopCh:
								return
							}
						}
						payload, _ := bson.Marshal(bson.M{"collections": bson.A{"posts", "users"}})
						if err := protocol.WriteResponse(conn, protocol.StatusOk, "OK", payload); err != nil {
							return
						}
					default:
						_ = protocol.WriteResponse(conn, protocol.StatusBadCommand, "unsupported in mock", nil)
						return
					}
				}
			}(rawConn)
		}
	}()
	return m
}

func (m *cappedMockUpstream) Close() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		_ = m.ln.Close()
	})
	m.wg.Wait()
}

func TestDynamicEdgePoolMaxFormulaAndLiveResize(t *testing.T) {
	// 1. Verify exact per-plan pool cap formula and idle timeout mapping.
	cases := []struct {
		maxConns int
		wantCap  int
		wantIdle time.Duration
	}{
		{0, 16, 60 * time.Second},
		{-5, 16, 60 * time.Second},
		{25, 8, 20 * time.Second},
		{30, 8, 20 * time.Second},
		{31, 32, 60 * time.Second},
		{200, 32, 60 * time.Second},
		{250, 32, 60 * time.Second},
		{251, 64, 60 * time.Second},
		{1000, 64, 60 * time.Second},
	}
	for _, tc := range cases {
		gotCap := httpapi.ComputeEdgePoolMax(tc.maxConns)
		if gotCap != tc.wantCap {
			t.Fatalf("ComputeEdgePoolMax(%d) = %d, want %d", tc.maxConns, gotCap, tc.wantCap)
		}
		gotIdle := httpapi.ComputeEdgePoolIdleTimeout(gotCap)
		if gotIdle != tc.wantIdle {
			t.Fatalf("ComputeEdgePoolIdleTimeout(%d) = %v, want %v", gotCap, gotIdle, tc.wantIdle)
		}
	}

	// 2. Verify MultiTenantResolver dynamically resizes an existing tenant pool in-place
	//    when /v1/resolve returns an updated max_conns / edge_pool_max (Pro -> Free -> Business).
	mock := startCappedMockUpstream(t, 64, 2*time.Millisecond)
	defer mock.Close()

	var currentMaxConns atomic.Int32
	currentMaxConns.Store(200) // Start on Pro (32)

	resSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mc := int(currentMaxConns.Load())
		_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
			EndpointID:  "ep-resize-1",
			Host:        mock.host,
			Port:        mock.port,
			ServerName:  "127.0.0.1",
			CAPEM:       mock.certPEM,
			MaxConns:    mc,
			EdgePoolMax: httpapi.ComputeEdgePoolMax(mc),
			Status:      "ready",
		})
	}))
	defer resSrv.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			DialTimeout:    3 * time.Second,
			RequestTimeout: 5 * time.Second,
		},
		Resolver: httpapi.ResolverConfig{
			URL:                 resSrv.URL,
			CacheTTL:            30 * time.Millisecond,
			TrustEndpointHeader: true,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	doRPC := func() int {
		req, _ := http.NewRequest(http.MethodPost, "http://"+gw.Addr()+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:pass")))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-LunaDB-Endpoint", "ep-resize-1.lunadb.local")
		resp, rErr := http.DefaultClient.Do(req)
		if rErr != nil {
			t.Fatalf("doRPC error: %v", rErr)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Warm 12 concurrent sockets while on Pro (cap=32).
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st := doRPC(); st != http.StatusOK {
				t.Errorf("Pro RPC status=%d", st)
			}
		}()
	}
	wg.Wait()

	metricsPro := gw.MetricsText()
	if !strings.Contains(metricsPro, `lunadb_api_upstream_pool_conns{endpoint_id="ep-resize-1",state="max"} 32`) {
		t.Fatalf("expected Pro pool max=32 in metrics:\n%s", metricsPro)
	}

	// Downgrade to Free (max_conns=25 -> edge_pool_max=8); wait for resolver cache TTL refresh.
	currentMaxConns.Store(25)
	time.Sleep(50 * time.Millisecond)
	if st := doRPC(); st != http.StatusOK {
		t.Fatalf("Free RPC after downgrade failed: %d", st)
	}
	metricsFree := gw.MetricsText()
	if !strings.Contains(metricsFree, `lunadb_api_upstream_pool_conns{endpoint_id="ep-resize-1",state="max"} 8`) {
		t.Fatalf("expected Free pool max=8 after downgrade in metrics:\n%s", metricsFree)
	}

	// Verify excess idle sockets above 8 were trimmed on resize.
	time.Sleep(30 * time.Millisecond)
	if active := mock.activeConns.Load(); active > 8 {
		t.Fatalf("expected mock activeConns <= 8 after resize down to Free, got %d", active)
	}

	// Upgrade to Business (max_conns=1000 -> edge_pool_max=64).
	currentMaxConns.Store(1000)
	time.Sleep(50 * time.Millisecond)
	if st := doRPC(); st != http.StatusOK {
		t.Fatalf("Business RPC after upgrade failed: %d", st)
	}
	metricsBiz := gw.MetricsText()
	if !strings.Contains(metricsBiz, `lunadb_api_upstream_pool_conns{endpoint_id="ep-resize-1",state="max"} 64`) {
		t.Fatalf("expected Business pool max=64 after upgrade in metrics:\n%s", metricsBiz)
	}
}

func TestUpstreamPoolBoundedWaitDialBackoffAnd429No503(t *testing.T) {
	// Simulated server accepts at most 3 concurrent connections and rejects 4th+.
	mock := startCappedMockUpstream(t, 3, 12*time.Millisecond)
	defer mock.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:           mock.host,
			Port:           mock.port,
			CACertPath:     mock.certPath,
			ServerName:     "127.0.0.1",
			PoolSize:       8,
			DialTimeout:    2 * time.Second,
			RequestTimeout: 5 * time.Second,
			AcquireTimeout: 5 * time.Second,
			DialBackoff:    1500 * time.Millisecond,
			BoundedWaitMax: 500 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
		},
	}

	callRPC := func() (int, http.Header, map[string]any) {
		req, _ := http.NewRequest(http.MethodPost, "http://"+gw.Addr()+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:pass")))
		req.Header.Set("Content-Type", "application/json")
		resp, rErr := httpClient.Do(req)
		if rErr != nil {
			t.Fatalf("HTTP Do failed: %v", rErr)
		}
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header, body
	}

	// Subtest A: 20 concurrent HTTP requests against max_conns=3 -> 0 HTTP 503, all 20 succeed via bounded wait & socket reuse!
	var okCount, count503, countOther atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, _, _ := callRPC()
			switch st {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusServiceUnavailable:
				count503.Add(1)
			default:
				countOther.Add(1)
			}
		}()
	}
	wg.Wait()

	if count503.Load() != 0 {
		t.Fatalf("expected 0 HTTP 503 responses under max_conns=3 contention, got %d (ok=%d other=%d)",
			count503.Load(), okCount.Load(), countOther.Load())
	}
	if okCount.Load() != 20 {
		t.Fatalf("expected all 20 concurrent requests to return 200 OK reusing 3 sockets, got ok=%d other=%d",
			okCount.Load(), countOther.Load())
	}
	if peak := mock.peakConns.Load(); peak > 3 {
		t.Fatalf("mock peakConns exceeded cap 3: %d", peak)
	}

	// Subtest B: Hold all 3 sockets busy for 750ms (> BoundedWaitMax=500ms) -> excess request returns 429 + Retry-After: 1 (0 HTTP 503!).
	mock.cmdDelayNs.Store(int64(750 * time.Millisecond))
	var slow200, slow429, slow503 atomic.Int32
	var retryAfterOK atomic.Bool
	var codeOK atomic.Bool

	// Fire 6 concurrent requests: 3 occupy the 3 established sockets for 750ms; the other 3 hit dial rejection/backoff,
	// wait bounded 500ms, and must return 429 ERR_EDGE_POOL_BUSY with Retry-After: 1.
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, hdr, body := callRPC()
			switch st {
			case http.StatusOK:
				slow200.Add(1)
			case http.StatusTooManyRequests:
				slow429.Add(1)
				if hdr.Get("Retry-After") == "1" {
					retryAfterOK.Store(true)
				}
				if body["code"] == "ERR_EDGE_POOL_BUSY" {
					codeOK.Store(true)
				}
			case http.StatusServiceUnavailable:
				slow503.Add(1)
			}
		}()
	}
	wg.Wait()

	if slow503.Load() != 0 {
		t.Fatalf("expected 0 HTTP 503 when established sockets > 0, got %d (200=%d 429=%d)",
			slow503.Load(), slow200.Load(), slow429.Load())
	}
	if slow200.Load() != 3 || slow429.Load() < 1 {
		t.Fatalf("expected 3 HTTP 200 and >=1 HTTP 429 on bounded wait expiry, got 200=%d 429=%d",
			slow200.Load(), slow429.Load())
	}
	if !retryAfterOK.Load() || !codeOK.Load() {
		t.Fatalf("expected 429 response to include Retry-After: 1 and code ERR_EDGE_POOL_BUSY (retryAfterOK=%v codeOK=%v)",
			retryAfterOK.Load(), codeOK.Load())
	}
}

func TestUpstreamPoolReturns503WhenZeroActiveConnsAndUpstreamDown(t *testing.T) {
	// Obtain a guaranteed closed port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	var deadPort int
	_, _ = fmt.Sscanf(portStr, "%d", &deadPort)
	_ = ln.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:               host,
			Port:               deadPort,
			InsecureSkipVerify: true,
			PoolSize:           4,
			DialTimeout:        500 * time.Millisecond,
			DialBackoff:        1500 * time.Millisecond,
			BoundedWaitMax:     500 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	// Fire 5 concurrent requests when activeConns == 0 and upstream is unreachable -> ALL must fail fast with 503.
	start := time.Now()
	var wg sync.WaitGroup
	var got503 atomic.Int32
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, "http://"+gw.Addr()+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
			req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:pass")))
			req.Header.Set("Content-Type", "application/json")
			resp, rErr := http.DefaultClient.Do(req)
			if rErr != nil {
				t.Errorf("Do error: %v", rErr)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable && body["code"] == "ERR_UPSTREAM_UNAVAILABLE" {
				got503.Add(1)
			}
		}()
	}
	wg.Wait()
	if got503.Load() != 5 {
		t.Fatalf("expected all 5 requests to return 503 ERR_UPSTREAM_UNAVAILABLE when upstream down, got %d", got503.Load())
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("503 fast-fail took too long: %v", elapsed)
	}
}

func TestUpstreamPoolIdleTimeoutReapsToZeroWithNoGoroutineLeak(t *testing.T) {
	mock := startCappedMockUpstream(t, 16, 5*time.Millisecond)
	defer mock.Close()

	baseGoroutines := runtime.NumGoroutine()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host:           mock.host,
			Port:           mock.port,
			CACertPath:     mock.certPath,
			ServerName:     "127.0.0.1",
			PoolSize:       8,
			IdleTimeout:    90 * time.Millisecond,
			DialTimeout:    2 * time.Second,
			RequestTimeout: 5 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}

	// Open 4 concurrent sockets in the pool.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, "http://"+gw.Addr()+"/v1/rpc", strings.NewReader(`{"op":"collection_list"}`))
			req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:pass")))
			req.Header.Set("Content-Type", "application/json")
			resp, rErr := http.DefaultClient.Do(req)
			if rErr != nil {
				t.Errorf("Do error: %v", rErr)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
	}
	wg.Wait()

	estBefore, _, idleBefore := gw.UpstreamPool().ActiveStats()
	if estBefore == 0 || idleBefore == 0 {
		t.Fatalf("expected active idle sockets after burst, got est=%d idle=%d", estBefore, idleBefore)
	}

	// Wait for IdleTimeout (90ms) + reaper tick (~45ms) -> pool must drain completely to 0!
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		est, dialing, idle := gw.UpstreamPool().ActiveStats()
		if est == 0 && dialing == 0 && idle == 0 && mock.activeConns.Load() == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	estAfter, dialingAfter, idleAfter := gw.UpstreamPool().ActiveStats()
	if estAfter != 0 || dialingAfter != 0 || idleAfter != 0 {
		t.Fatalf("expected IdleTimeout reaper to close all idle connections to 0, got est=%d dialing=%d idle=%d",
			estAfter, dialingAfter, idleAfter)
	}
	if srvActive := mock.activeConns.Load(); srvActive != 0 {
		t.Fatalf("expected upstream server activeConns=0 after idle reap, got %d", srvActive)
	}

	// Close gateway & verify zero goroutine leaks from the idle reaper loop.
	if err := gw.Close(); err != nil {
		t.Fatalf("gw.Close: %v", err)
	}
	// Allow net/http idle transport goroutines to settle.
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	time.Sleep(100 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+6 {
		t.Fatalf("suspected goroutine leak after UpstreamPool.Close(): before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}
