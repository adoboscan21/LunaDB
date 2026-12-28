package httpapi

import (
	"container/list"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lunadb/internal/protocol"
)

var (
	// ErrEndpointNotFound indicates the dynamic resolver returned HTTP 404 for the requested host.
	ErrEndpointNotFound = errors.New("httpapi: tenant endpoint not found")
	// ErrEndpointWaking indicates the endpoint is waking from Scale-to-Zero and exceeded WakeTimeout.
	ErrEndpointWaking = errors.New("httpapi: endpoint is waking up, retry shortly")
	// ErrTenantSuspendedHTTP indicates the resolver reported the tenant as suspended/locked.
	ErrTenantSuspendedHTTP = errors.New("httpapi: tenant endpoint is suspended")
)

// ResolverConfig configures optional Open Core multi-tenant dynamic upstream resolution in cmd/api.
// When URL is empty (default), Gateway operates in static single-upstream self-hosted mode.
type ResolverConfig struct {
	URL                 string
	Token               string
	LocalHost           string // Optional co-located node_name / host_id for same-host :15877 bypass
	MeshCAPath          string
	MeshCertPath        string
	MeshKeyPath         string
	CacheTTL            time.Duration
	WakeTimeout         time.Duration
	MaxTenantPools      int
	TenantIdleTTL       time.Duration
	AdminAddr           string
	TrustEndpointHeader bool
	HTTPClient          *http.Client
}

func (rc *ResolverConfig) normalize() {
	rc.URL = strings.TrimRight(strings.TrimSpace(rc.URL), "/")
	if rc.CacheTTL <= 0 {
		rc.CacheTTL = 30 * time.Second
	}
	if rc.WakeTimeout <= 0 {
		rc.WakeTimeout = 5 * time.Second
	}
	if rc.MaxTenantPools <= 0 {
		rc.MaxTenantPools = 512
	}
	if rc.TenantIdleTTL <= 0 {
		rc.TenantIdleTTL = 5 * time.Minute
	}
	if rc.HTTPClient == nil {
		rc.HTTPClient = &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
}

// ResolvedReplicaTarget describes an eligible read replica returned inside ResolvedEndpoint for causal read splitting.
type ResolvedReplicaTarget struct {
	EndpointID string `json:"endpoint_id"`
	Host       string `json:"host"`
	Port       int    `json:"port"`
	ServerName string `json:"server_name,omitempty"`
	CAPEM      string `json:"ca_pem,omitempty"`
	LastLSN    uint64 `json:"last_lsn,omitempty"`
	MeshMTLS   bool   `json:"mesh_mtls,omitempty"`
	MeshSNI    string `json:"mesh_sni,omitempty"`
}

// ResolvedEndpoint matches the JSON payload returned by GET <RESOLVER_URL>/v1/resolve?host=<host>.
type ResolvedEndpoint struct {
	EndpointID   string                  `json:"endpoint_id"`
	Host         string                  `json:"host"`
	Port         int                     `json:"port"`
	ServerName   string                  `json:"server_name"`
	CAPEM        string                  `json:"ca_pem"`
	MaxConns     int                     `json:"max_conns,omitempty"`
	EdgePoolMax  int                     `json:"edge_pool_max,omitempty"`
	Status       string                  `json:"status"` // "ready" | "waking" | "suspended"
	RetryAfterMs int64                   `json:"retry_after_ms"`
	MeshMTLS     bool                    `json:"mesh_mtls,omitempty"`
	MeshSNI      string                  `json:"mesh_sni,omitempty"`
	Replicas     []ResolvedReplicaTarget `json:"replicas,omitempty"`
}

// --- Zero-Dependency Singleflight Group (coalesces concurrent Scale-to-Zero wake-up calls per host) ---

const unresolvedMetricsBucket = "_unresolved"

type sfCall struct {
	done chan struct{}
	val  ResolvedEndpoint
	err  error
}

type singleflightGroup struct {
	mu sync.Mutex
	m  map[string]*sfCall
}

func (g *singleflightGroup) Do(ctx context.Context, key string, fn func() (ResolvedEndpoint, error)) (ResolvedEndpoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*sfCall)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err
		case <-ctx.Done():
			return ResolvedEndpoint{}, ctx.Err()
		}
	}
	c := &sfCall{done: make(chan struct{})}
	g.m[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				c.err = fmt.Errorf("httpapi: resolver panic: %v", rec)
			}
			g.mu.Lock()
			delete(g.m, key)
			g.mu.Unlock()
			close(c.done)
		}()
		c.val, c.err = fn()
	}()

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		return ResolvedEndpoint{}, ctx.Err()
	}
}

// --- Bounded LRU Route Cache & TenantPoolRegistry ---

type routeCacheEntry struct {
	hostKey   string
	resolved  ResolvedEndpoint
	expiresAt time.Time
}

type tenantPoolEntry struct {
	endpointID    string
	configKey     string
	pool          *UpstreamPool
	lastUsedNS    atomic.Int64
	activeStreams atomic.Int64
}

type endpointTrafficCounters struct {
	requestsOK  atomic.Uint64
	requestsErr atomic.Uint64
	bytesIn     atomic.Uint64
	bytesOut    atomic.Uint64
}

// MultiTenantResolver manages dynamic route caching, singleflight Scale-to-Zero wake-up,
// bounded TenantPoolRegistry LRU eviction, cache invalidation, and per-endpoint traffic metering.
type MultiTenantResolver struct {
	cfg          ResolverConfig
	baseUpstream UpstreamConfig
	sf           singleflightGroup

	routeMu    sync.Mutex
	routeLRU   *list.List
	routeItems map[string]*list.Element
	routeCap   int

	poolMu    sync.Mutex
	poolLRU   *list.List
	poolItems map[string]*list.Element

	metricsMu sync.RWMutex
	metrics   map[string]*endpointTrafficCounters

	meshMu       sync.Mutex
	meshTLS      *tls.Config
	meshCertPair *tls.Certificate
	meshExpires  time.Time
	replicaRR    atomic.Uint64

	adminSrv *http.Server
	adminLn  net.Listener
	quitCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newMultiTenantResolver(cfg ResolverConfig, baseUpstream UpstreamConfig) (*MultiTenantResolver, error) {
	cfg.normalize()
	if strings.TrimSpace(cfg.URL) != "" && strings.TrimSpace(cfg.AdminAddr) != "" && strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("httpapi: Resolver.Token is required when Resolver.AdminAddr is enabled (fail-closed /internal/invalidate)")
	}
	r := &MultiTenantResolver{
		cfg:          cfg,
		baseUpstream: baseUpstream,
		routeLRU:     list.New(),
		routeItems:   make(map[string]*list.Element, cfg.MaxTenantPools*2),
		routeCap:     cfg.MaxTenantPools * 4,
		poolLRU:      list.New(),
		poolItems:    make(map[string]*list.Element, cfg.MaxTenantPools),
		metrics:      make(map[string]*endpointTrafficCounters),
		quitCh:       make(chan struct{}),
	}

	if strings.TrimSpace(cfg.AdminAddr) != "" {
		ln, err := net.Listen("tcp", cfg.AdminAddr)
		if err != nil {
			return nil, fmt.Errorf("httpapi: failed to bind internal admin listener on %s: %w", cfg.AdminAddr, err)
		}
		r.adminLn = ln
		mux := http.NewServeMux()
		mux.HandleFunc("/internal/invalidate", r.handleInvalidateHTTP)
		mux.HandleFunc("/metrics", r.handleMetricsHTTP)
		r.adminSrv = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      10 * time.Second,
		}
		go func() {
			if sErr := r.adminSrv.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
				slog.Error("lunadb-api internal admin server exited with error", "error", sErr)
			}
		}()
		slog.Info("lunadb-api internal resolver admin/metrics server listening", "addr", ln.Addr().String())
	}

	r.wg.Add(1)
	go r.idleEvictionLoop()
	return r, nil
}

func (r *MultiTenantResolver) AdminAddr() string {
	if r == nil || r.adminLn == nil {
		return ""
	}
	return r.adminLn.Addr().String()
}

func (r *MultiTenantResolver) Close() error {
	if r == nil {
		return nil
	}
	var adminErr error
	r.stopOnce.Do(func() {
		close(r.quitCh)
		if r.adminSrv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			adminErr = r.adminSrv.Shutdown(ctx)
			cancel()
		}
	})
	r.wg.Wait()

	r.poolMu.Lock()
	pools := make([]*UpstreamPool, 0, len(r.poolItems))
	for _, el := range r.poolItems {
		pools = append(pools, el.Value.(*tenantPoolEntry).pool)
	}
	r.poolLRU.Init()
	clear(r.poolItems)
	r.poolMu.Unlock()

	for _, p := range pools {
		_ = p.Close()
	}
	return adminErr
}

func (r *MultiTenantResolver) idleEvictionLoop() {
	defer r.wg.Done()
	interval := r.cfg.TenantIdleTTL / 2
	if interval > 15*time.Second {
		interval = 15 * time.Second
	}
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.evictIdlePools(time.Now())
		case <-r.quitCh:
			return
		}
	}
}

func (r *MultiTenantResolver) evictIdlePools(now time.Time) {
	cutoffNS := now.Add(-r.cfg.TenantIdleTTL).UnixNano()
	var toClose []*UpstreamPool

	r.poolMu.Lock()
	for el := r.poolLRU.Back(); el != nil; {
		prev := el.Prev()
		ent := el.Value.(*tenantPoolEntry)
		if ent.activeStreams.Load() == 0 && ent.lastUsedNS.Load() < cutoffNS {
			r.poolLRU.Remove(el)
			delete(r.poolItems, ent.endpointID)
			toClose = append(toClose, ent.pool)
		}
		el = prev
	}
	r.poolMu.Unlock()

	for _, p := range toClose {
		_ = p.Close()
	}
}

// ActivePoolCount returns the number of active tenant UpstreamPools currently cached.
func (r *MultiTenantResolver) ActivePoolCount() int {
	if r == nil {
		return 0
	}
	r.poolMu.Lock()
	n := len(r.poolItems)
	r.poolMu.Unlock()
	return n
}

func extractRoutingHostKey(req *http.Request, trustHeader bool) string {
	if trustHeader {
		if hdr := strings.TrimSpace(req.Header.Get("X-LunaDB-Endpoint")); hdr != "" {
			return strings.ToLower(hdr)
		}
	}
	rawHost := strings.TrimSpace(req.Host)
	if rawHost == "" && req.URL != nil {
		rawHost = strings.TrimSpace(req.URL.Host)
	}
	if h, _, err := net.SplitHostPort(rawHost); err == nil && h != "" {
		rawHost = h
	}
	return strings.ToLower(strings.Trim(rawHost, "[]"))
}

func isLoopbackHealthHost(hostKey string) bool {
	return hostKey == "" || hostKey == "127.0.0.1" || hostKey == "::1" || hostKey == "localhost"
}

func (r *MultiTenantResolver) getCachedRoute(hostKey string, now time.Time) (ResolvedEndpoint, bool) {
	r.routeMu.Lock()
	defer r.routeMu.Unlock()
	el, ok := r.routeItems[hostKey]
	if !ok {
		return ResolvedEndpoint{}, false
	}
	ent := el.Value.(*routeCacheEntry)
	if now.After(ent.expiresAt) {
		r.routeLRU.Remove(el)
		delete(r.routeItems, hostKey)
		return ResolvedEndpoint{}, false
	}
	r.routeLRU.MoveToFront(el)
	return ent.resolved, true
}

func (r *MultiTenantResolver) putCachedRoute(hostKey string, resolved ResolvedEndpoint, now time.Time) {
	r.routeMu.Lock()
	defer r.routeMu.Unlock()
	if el, ok := r.routeItems[hostKey]; ok {
		ent := el.Value.(*routeCacheEntry)
		ent.resolved = resolved
		ent.expiresAt = now.Add(r.cfg.CacheTTL)
		r.routeLRU.MoveToFront(el)
		return
	}
	if r.routeLRU.Len() >= r.routeCap {
		if back := r.routeLRU.Back(); back != nil {
			r.routeLRU.Remove(back)
			delete(r.routeItems, back.Value.(*routeCacheEntry).hostKey)
		}
	}
	ent := &routeCacheEntry{
		hostKey:   hostKey,
		resolved:  resolved,
		expiresAt: now.Add(r.cfg.CacheTTL),
	}
	r.routeItems[hostKey] = r.routeLRU.PushFront(ent)
}

func (r *MultiTenantResolver) fetchRouteOnce(ctx context.Context, hostKey string) (ResolvedEndpoint, int, error) {
	u := fmt.Sprintf("%s/v1/resolve?host=%s", r.cfg.URL, url.QueryEscape(hostKey))
	if lh := strings.TrimSpace(r.cfg.LocalHost); lh != "" {
		u += "&caller_host=" + url.QueryEscape(lh)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return ResolvedEndpoint{}, 0, err
	}
	req.Header.Set("Accept", "application/json")
	if r.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.Token)
	}
	resp, err := r.cfg.HTTPClient.Do(req)
	if err != nil {
		return ResolvedEndpoint{}, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if err != nil {
		return ResolvedEndpoint{}, resp.StatusCode, err
	}
	var out ResolvedEndpoint
	if len(strings.TrimSpace(string(raw))) > 0 {
		_ = json.Unmarshal(raw, &out)
	}
	return out, resp.StatusCode, nil
}

func (r *MultiTenantResolver) resolveEndpointWithWake(ctx context.Context, hostKey string) (ResolvedEndpoint, error) {
	now := time.Now()
	if cached, ok := r.getCachedRoute(hostKey, now); ok {
		return cached, nil
	}

	// Coalesce concurrent requests per hostKey during Scale-to-Zero wake-up!
	// Use a bounded wake context independent of any single caller canceling early so sibling callers aren't aborted,
	// while still letting individual canceled callers stop waiting promptly.
	return r.sf.Do(ctx, hostKey, func() (ResolvedEndpoint, error) {
		if cached, ok := r.getCachedRoute(hostKey, time.Now()); ok {
			return cached, nil
		}
		wakeCtx, cancel := context.WithTimeout(context.Background(), r.cfg.WakeTimeout)
		defer cancel()
		deadline := time.Now().Add(r.cfg.WakeTimeout)

		for {
			res, code, err := r.fetchRouteOnce(wakeCtx, hostKey)
			if err != nil {
				if errors.Is(wakeCtx.Err(), context.DeadlineExceeded) {
					return ResolvedEndpoint{}, ErrEndpointWaking
				}
				return ResolvedEndpoint{}, fmt.Errorf("%w: resolver request failed: %v", ErrUpstreamUnavailable, err)
			}

			statusLower := strings.ToLower(strings.TrimSpace(res.Status))
			switch {
			case code == http.StatusNotFound:
				return ResolvedEndpoint{}, ErrEndpointNotFound

			case code == http.StatusLocked || code == http.StatusForbidden || statusLower == "suspended":
				return ResolvedEndpoint{}, ErrTenantSuspendedHTTP

			case code == http.StatusAccepted || (code == http.StatusServiceUnavailable && statusLower == "waking") || statusLower == "waking":
				waitDur := time.Duration(res.RetryAfterMs) * time.Millisecond
				if waitDur < 40*time.Millisecond {
					waitDur = 100 * time.Millisecond
				}
				if waitDur > 500*time.Millisecond {
					waitDur = 500 * time.Millisecond
				}
				if time.Now().Add(waitDur).After(deadline) {
					return ResolvedEndpoint{}, ErrEndpointWaking
				}
				timer := time.NewTimer(waitDur)
				select {
				case <-timer.C:
					continue
				case <-r.quitCh:
					timer.Stop()
					return ResolvedEndpoint{}, ErrPoolClosed
				}

			case code >= 200 && code < 300:
				if strings.TrimSpace(res.Host) == "" {
					return ResolvedEndpoint{}, fmt.Errorf("%w: resolver returned empty upstream host", ErrUpstreamUnavailable)
				}
				if res.Port <= 0 {
					res.Port = 5876
				}
				if strings.TrimSpace(res.EndpointID) == "" {
					res.EndpointID = hostKey
				}
				r.putCachedRoute(hostKey, res, time.Now())
				return res, nil

			default:
				return ResolvedEndpoint{}, fmt.Errorf("%w: resolver returned HTTP %d", ErrUpstreamUnavailable, code)
			}
		}
	})
}

func buildGatewayMeshClientTLS(caPEM, certPEM, keyPEM, serverName string) (*tls.Config, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(strings.TrimSpace(caPEM))) {
		return nil, errors.New("httpapi: invalid Mesh Root CA PEM")
	}
	pair, err := tls.X509KeyPair([]byte(strings.TrimSpace(certPEM)), []byte(strings.TrimSpace(keyPEM)))
	if err != nil {
		return nil, fmt.Errorf("httpapi: invalid Mesh client X509 keypair: %w", err)
	}
	if strings.TrimSpace(serverName) == "" {
		serverName = "mesh.internal"
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      pool,
		Certificates: []tls.Certificate{pair},
		ServerName:   serverName,
	}, nil
}

func (r *MultiTenantResolver) getOrFetchMeshClientTLS(ctx context.Context, serverName string) (*tls.Config, error) {
	if strings.TrimSpace(serverName) == "" {
		serverName = "mesh.internal"
	}
	hasCA := strings.TrimSpace(r.cfg.MeshCAPath) != ""
	hasCert := strings.TrimSpace(r.cfg.MeshCertPath) != ""
	hasKey := strings.TrimSpace(r.cfg.MeshKeyPath) != ""
	if hasCA || hasCert || hasKey {
		if !hasCA || !hasCert || !hasKey {
			return nil, errors.New("httpapi: partial static Mesh mTLS config (MeshCAPath, MeshCertPath, and MeshKeyPath must all be provided)")
		}
		caB, err := os.ReadFile(r.cfg.MeshCAPath)
		if err != nil {
			return nil, err
		}
		certB, err := os.ReadFile(r.cfg.MeshCertPath)
		if err != nil {
			return nil, err
		}
		keyB, err := os.ReadFile(r.cfg.MeshKeyPath)
		if err != nil {
			return nil, err
		}
		return buildGatewayMeshClientTLS(string(caB), string(certB), string(keyB), serverName)
	}

	if err := r.refreshDynamicMeshIdentity(ctx); err != nil {
		return nil, err
	}
	r.meshMu.Lock()
	baseRootCAs := r.meshTLS.RootCAs
	r.meshMu.Unlock()

	return &tls.Config{
		MinVersion:           tls.VersionTLS12,
		RootCAs:              baseRootCAs,
		ServerName:           serverName,
		GetClientCertificate: r.getDynamicMeshClientCertificate,
	}, nil
}

func (r *MultiTenantResolver) getDynamicMeshClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := r.refreshDynamicMeshIdentity(ctx); err != nil {
		r.meshMu.Lock()
		fallback := r.meshCertPair
		exp := r.meshExpires
		r.meshMu.Unlock()
		if fallback != nil && time.Now().UTC().Before(exp) {
			return fallback, nil
		}
		return nil, err
	}
	r.meshMu.Lock()
	pair := r.meshCertPair
	r.meshMu.Unlock()
	if pair == nil {
		return nil, errors.New("httpapi: dynamic mesh client certificate unavailable")
	}
	return pair, nil
}

func (r *MultiTenantResolver) refreshDynamicMeshIdentity(ctx context.Context) error {
	r.meshMu.Lock()
	defer r.meshMu.Unlock()

	if r.meshTLS != nil && r.meshCertPair != nil && time.Now().UTC().Add(2*time.Hour).Before(r.meshExpires) {
		return nil
	}
	if strings.TrimSpace(r.cfg.URL) == "" {
		return errors.New("httpapi: Resolver.URL is required to bootstrap Mesh mTLS identity")
	}
	fCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(fCtx, http.MethodGet, r.cfg.URL+"/internal/mesh/identity?role=api", nil)
	if err != nil {
		return err
	}
	if r.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.Token)
	}
	resp, err := r.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: mesh identity fetch failed: %v", ErrUpstreamUnavailable, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: mesh identity HTTP %d", ErrUpstreamUnavailable, resp.StatusCode)
	}
	var ident struct {
		CACertPEM string    `json:"ca_pem"`
		CertPEM   string    `json:"cert_pem"`
		KeyPEM    string    `json:"key_pem"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &ident); err != nil {
		return err
	}
	baseCfg, err := buildGatewayMeshClientTLS(ident.CACertPEM, ident.CertPEM, ident.KeyPEM, "mesh.internal")
	if err != nil {
		return err
	}
	pair := baseCfg.Certificates[0]
	r.meshTLS = baseCfg
	r.meshCertPair = &pair
	r.meshExpires = ident.ExpiresAt
	return nil
}

func resolvedEdgePoolSize(res ResolvedEndpoint, fallback int) int {
	if res.EdgePoolMax > 0 {
		return res.EdgePoolMax
	}
	if res.MaxConns > 0 {
		return ComputeEdgePoolMax(res.MaxConns)
	}
	if fallback > 0 {
		return fallback
	}
	return ComputeEdgePoolMax(0)
}

func resolvedEdgePoolIdleTimeout(res ResolvedEndpoint, poolSize int, baseIdleTimeout time.Duration) time.Duration {
	if baseIdleTimeout > 0 && res.EdgePoolMax <= 0 && res.MaxConns <= 0 {
		return baseIdleTimeout
	}
	return ComputeEdgePoolIdleTimeout(poolSize)
}

func (r *MultiTenantResolver) getOrCreatePool(res ResolvedEndpoint) (*UpstreamPool, error) {
	caDigest := sha256.Sum256([]byte(res.CAPEM))
	// Exclude dynamic pool sizing (PoolSize / MaxConns / EdgePoolMax) from cfgKey so plan upgrades/downgrades
	// resize the existing UpstreamPool in-place without dropping in-flight connections.
	cfgKey := fmt.Sprintf("%s:%d|%s|%t|%s|%x", res.Host, res.Port, res.ServerName, res.MeshMTLS, res.MeshSNI, caDigest[:])
	targetPoolSize := resolvedEdgePoolSize(res, r.baseUpstream.PoolSize)
	targetIdleTimeout := resolvedEdgePoolIdleTimeout(res, targetPoolSize, r.baseUpstream.IdleTimeout)
	nowNS := time.Now().UnixNano()

	r.poolMu.Lock()
	if el, ok := r.poolItems[res.EndpointID]; ok {
		ent := el.Value.(*tenantPoolEntry)
		if ent.configKey == cfgKey {
			ent.lastUsedNS.Store(nowNS)
			r.poolLRU.MoveToFront(el)
			pool := ent.pool
			r.poolMu.Unlock()
			pool.Resize(targetPoolSize, targetIdleTimeout)
			return pool, nil
		}
		// Upstream target changed (e.g., failover to new IP) -> replace pool cleanly!
		oldPool := ent.pool
		r.poolLRU.Remove(el)
		delete(r.poolItems, res.EndpointID)
		r.poolMu.Unlock()
		_ = oldPool.Close()
	} else {
		r.poolMu.Unlock()
	}

	upCfg := r.baseUpstream
	upCfg.Addr = ""
	upCfg.Host = res.Host
	upCfg.Port = res.Port
	if strings.TrimSpace(res.ServerName) != "" {
		upCfg.ServerName = res.ServerName
	}
	if strings.TrimSpace(res.CAPEM) != "" {
		upCfg.CACertPEM = []byte(res.CAPEM)
		upCfg.CACertPath = ""
	}
	upCfg.PoolSize = targetPoolSize
	upCfg.IdleTimeout = targetIdleTimeout
	if res.MeshMTLS {
		meshSNI := strings.TrimSpace(res.MeshSNI)
		if meshSNI == "" {
			meshSNI = res.EndpointID + ".mesh.internal"
		}
		meshCfg, mErr := r.getOrFetchMeshClientTLS(context.Background(), meshSNI)
		if mErr != nil {
			return nil, mErr
		}
		upCfg.MeshSNI = meshSNI
		upCfg.MeshTLSConfig = meshCfg
	}
	newPool, err := NewUpstreamPool(upCfg)
	if err != nil {
		return nil, err
	}

	var evictedPool *UpstreamPool
	r.poolMu.Lock()
	// Double-check race if another goroutine initialized the exact same endpoint concurrently
	if el, ok := r.poolItems[res.EndpointID]; ok {
		ent := el.Value.(*tenantPoolEntry)
		if ent.configKey == cfgKey {
			ent.lastUsedNS.Store(nowNS)
			r.poolLRU.MoveToFront(el)
			existingPool := ent.pool
			r.poolMu.Unlock()
			_ = newPool.Close()
			existingPool.Resize(targetPoolSize, targetIdleTimeout)
			return existingPool, nil
		}
		evictedPool = ent.pool
		r.poolLRU.Remove(el)
		delete(r.poolItems, res.EndpointID)
	} else if r.poolLRU.Len() >= r.cfg.MaxTenantPools {
		var victim *list.Element
		for el := r.poolLRU.Back(); el != nil; el = el.Prev() {
			if el.Value.(*tenantPoolEntry).activeStreams.Load() == 0 {
				victim = el
				break
			}
		}
		if victim == nil {
			victim = r.poolLRU.Back()
		}
		if victim != nil {
			evictedEnt := victim.Value.(*tenantPoolEntry)
			evictedPool = evictedEnt.pool
			r.poolLRU.Remove(victim)
			delete(r.poolItems, evictedEnt.endpointID)
		}
	}
	newEnt := &tenantPoolEntry{
		endpointID: res.EndpointID,
		configKey:  cfgKey,
		pool:       newPool,
	}
	newEnt.lastUsedNS.Store(nowNS)
	r.poolItems[res.EndpointID] = r.poolLRU.PushFront(newEnt)
	r.poolMu.Unlock()

	if evictedPool != nil {
		_ = evictedPool.Close()
	}
	return newPool, nil
}

// ResolvePool resolves req's host/endpoint header into an active (*UpstreamPool, endpointID).
// Unresolved/404 requests always map to the constant "_unresolved" bucket so untrusted Host headers never bloat metrics.
func (r *MultiTenantResolver) ResolvePool(req *http.Request) (*UpstreamPool, string, error) {
	hostKey := extractRoutingHostKey(req, r.cfg.TrustEndpointHeader)
	if hostKey == "" {
		return nil, unresolvedMetricsBucket, ErrEndpointNotFound
	}
	res, err := r.resolveEndpointWithWake(req.Context(), hostKey)
	if err != nil {
		return nil, unresolvedMetricsBucket, err
	}
	pool, err := r.getOrCreatePool(res)
	if err != nil {
		return nil, res.EndpointID, err
	}
	return pool, res.EndpointID, nil
}

// ResolveReadTargets resolves an upstream target for read operations.
// When preferReplica is false (default "primary"), it strictly returns (nil, "", primaryPool, primaryEpID, err)
// preserving 100% v2.1 backward compatibility.
// When preferReplica is true ("secondaryPreferred") and ready replicas are advertised by /v1/resolve,
// it selects an eligible replica (preferring LastLSN >= minLSN via round-robin, else highest LastLSN)
// alongside primaryPool for instant transparent fallback.
func (r *MultiTenantResolver) ResolveReadTargets(req *http.Request, preferReplica bool, minLSN uint64) (*UpstreamPool, string, *UpstreamPool, string, error) {
	if !preferReplica {
		pPool, pID, err := r.ResolvePool(req)
		return nil, "", pPool, pID, err
	}
	hostKey := extractRoutingHostKey(req, r.cfg.TrustEndpointHeader)
	if hostKey == "" {
		return nil, "", nil, unresolvedMetricsBucket, ErrEndpointNotFound
	}
	res, err := r.resolveEndpointWithWake(req.Context(), hostKey)
	if err != nil {
		return nil, "", nil, unresolvedMetricsBucket, err
	}
	primaryPool, err := r.getOrCreatePool(res)
	if err != nil {
		return nil, "", nil, res.EndpointID, err
	}
	if len(res.Replicas) == 0 {
		return nil, "", primaryPool, res.EndpointID, nil
	}

	var caughtUp []ResolvedReplicaTarget
	bestIdx := -1
	for i, rep := range res.Replicas {
		if strings.TrimSpace(rep.EndpointID) == "" || strings.TrimSpace(rep.Host) == "" {
			continue
		}
		if minLSN == 0 || rep.LastLSN >= minLSN {
			caughtUp = append(caughtUp, rep)
		}
		if bestIdx == -1 || rep.LastLSN > res.Replicas[bestIdx].LastLSN {
			bestIdx = i
		}
	}

	var chosen ResolvedReplicaTarget
	if len(caughtUp) > 0 {
		idx := int((r.replicaRR.Add(1) - 1) % uint64(len(caughtUp)))
		chosen = caughtUp[idx]
	} else if bestIdx >= 0 {
		chosen = res.Replicas[bestIdx]
	} else {
		return nil, "", primaryPool, res.EndpointID, nil
	}
	if strings.TrimSpace(chosen.EndpointID) == "" || strings.TrimSpace(chosen.Host) == "" {
		return nil, "", primaryPool, res.EndpointID, nil
	}
	repPort := chosen.Port
	if repPort <= 0 {
		repPort = 5876
	}
	repCA := chosen.CAPEM
	if strings.TrimSpace(repCA) == "" {
		repCA = res.CAPEM
	}
	repSNI := chosen.ServerName
	if strings.TrimSpace(repSNI) == "" {
		repSNI = res.ServerName
	}
	repPool, repErr := r.getOrCreatePool(ResolvedEndpoint{
		EndpointID:  chosen.EndpointID,
		Host:        chosen.Host,
		Port:        repPort,
		ServerName:  repSNI,
		CAPEM:       repCA,
		MaxConns:    res.MaxConns,
		EdgePoolMax: res.EdgePoolMax,
		Status:      "ready",
		MeshMTLS:    chosen.MeshMTLS,
		MeshSNI:     chosen.MeshSNI,
	})
	if repErr != nil {
		return nil, "", primaryPool, res.EndpointID, nil
	}
	return repPool, chosen.EndpointID, primaryPool, res.EndpointID, nil
}

// ResolvePoolForWatch resolves req's host/endpoint header and pins activeStreams on the tenantPoolEntry
// so evictIdlePools never closes the pool while an HTTP/2 Change Stream is open.
func (r *MultiTenantResolver) ResolvePoolForWatch(req *http.Request) (*UpstreamPool, string, func(), error) {
	pool, epID, err := r.ResolvePool(req)
	if err != nil {
		return nil, epID, nil, err
	}
	var pinned *tenantPoolEntry
	r.poolMu.Lock()
	if el, ok := r.poolItems[epID]; ok {
		pinned = el.Value.(*tenantPoolEntry)
		pinned.activeStreams.Add(1)
		pinned.lastUsedNS.Store(time.Now().UnixNano())
	}
	r.poolMu.Unlock()

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			if pinned != nil {
				pinned.lastUsedNS.Store(time.Now().UnixNano())
				if pinned.activeStreams.Add(-1) < 0 {
					pinned.activeStreams.Store(0)
				}
			}
		})
	}
	return pool, epID, release, nil
}

func routeMatchesInvalidationHost(cachedHost, normHost string) bool {
	if normHost == "" {
		return false
	}
	if cachedHost == normHost {
		return true
	}
	if strings.HasPrefix(cachedHost, normHost+".") {
		return true
	}
	return false
}

func routeContainsEndpoint(res ResolvedEndpoint, normEP string) bool {
	if normEP == "" {
		return false
	}
	if res.EndpointID == normEP {
		return true
	}
	for _, rep := range res.Replicas {
		if rep.EndpointID == normEP {
			return true
		}
	}
	return false
}

// Invalidate evicts cached routes (including FQDN/slug sibling aliases and primary routes
// referencing an invalidated replica endpoint), purges stale metrics,
// and closes pooled upstream connections matching endpointID and/or host.
func (r *MultiTenantResolver) Invalidate(endpointID, host string) int {
	if r == nil {
		return 0
	}
	evicted := 0
	normHost := strings.ToLower(strings.TrimSpace(host))
	if h, _, err := net.SplitHostPort(normHost); err == nil && h != "" {
		normHost = h
	}
	normHost = strings.Trim(normHost, "[]")
	normEP := strings.TrimSpace(endpointID)

	r.routeMu.Lock()
	if normEP == "" && normHost != "" {
		for k, el := range r.routeItems {
			if routeMatchesInvalidationHost(k, normHost) {
				ent := el.Value.(*routeCacheEntry)
				if ent.resolved.EndpointID != "" {
					normEP = ent.resolved.EndpointID
					break
				}
			}
		}
	}
	for k, el := range r.routeItems {
		ent := el.Value.(*routeCacheEntry)
		if routeMatchesInvalidationHost(k, normHost) || routeContainsEndpoint(ent.resolved, normEP) {
			if normEP == "" && ent.resolved.EndpointID != "" {
				normEP = ent.resolved.EndpointID
			}
			r.routeLRU.Remove(el)
			delete(r.routeItems, k)
			evicted++
		}
	}
	r.routeMu.Unlock()

	var poolToClose *UpstreamPool
	if normEP != "" {
		r.poolMu.Lock()
		if el, ok := r.poolItems[normEP]; ok {
			poolToClose = el.Value.(*tenantPoolEntry).pool
			r.poolLRU.Remove(el)
			delete(r.poolItems, normEP)
			evicted++
		}
		r.poolMu.Unlock()

		r.metricsMu.Lock()
		delete(r.metrics, normEP)
		r.metricsMu.Unlock()
	}
	if poolToClose != nil {
		_ = poolToClose.Close()
	}
	return evicted
}

func (r *MultiTenantResolver) recordTraffic(endpointID string, status int, bytesIn, bytesOut int64) {
	if r == nil {
		return
	}
	if endpointID == "" {
		endpointID = unresolvedMetricsBucket
	}
	maxMetrics := r.routeCap
	if maxMetrics < 64 {
		maxMetrics = 64
	}

	r.metricsMu.RLock()
	ctr, ok := r.metrics[endpointID]
	r.metricsMu.RUnlock()
	if !ok {
		// Snapshot active pool IDs before taking metricsMu so we never nest poolMu inside metricsMu.
		var activePools map[string]struct{}
		r.poolMu.Lock()
		if len(r.poolItems) > 0 {
			activePools = make(map[string]struct{}, len(r.poolItems))
			for ep := range r.poolItems {
				activePools[ep] = struct{}{}
			}
		}
		r.poolMu.Unlock()

		r.metricsMu.Lock()
		if ctr, ok = r.metrics[endpointID]; !ok {
			if len(r.metrics) >= maxMetrics && endpointID != unresolvedMetricsBucket {
				evictedOne := false
				for ep := range r.metrics {
					if ep == unresolvedMetricsBucket {
						continue
					}
					if _, isActive := activePools[ep]; !isActive {
						delete(r.metrics, ep)
						evictedOne = true
						break
					}
				}
				if !evictedOne {
					endpointID = unresolvedMetricsBucket
					ctr, ok = r.metrics[endpointID]
				}
			}
			if !ok {
				ctr = &endpointTrafficCounters{}
				r.metrics[endpointID] = ctr
			}
		}
		r.metricsMu.Unlock()
	}
	if status >= 200 && status < 400 {
		ctr.requestsOK.Add(1)
	} else {
		ctr.requestsErr.Add(1)
	}
	if bytesIn > 0 {
		ctr.bytesIn.Add(uint64(bytesIn))
	}
	if bytesOut > 0 {
		ctr.bytesOut.Add(uint64(bytesOut))
	}
}

func (r *MultiTenantResolver) handleInvalidateHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
		return
	}
	expectedToken := strings.TrimSpace(r.cfg.Token)
	if expectedToken == "" {
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, "resolver admin token is not configured", false)
		return
	}
	expected := "Bearer " + expectedToken
	got := strings.TrimSpace(req.Header.Get("Authorization"))
	if subtle.ConstantTimeCompare([]byte(got), []byte(expected)) != 1 {
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, "invalid resolver admin token", false)
		return
	}
	var body struct {
		EndpointID string `json:"endpoint_id"`
		Host       string `json:"host"`
	}
	raw, _ := io.ReadAll(io.LimitReader(req.Body, 64*1024))
	_ = req.Body.Close()
	if len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid JSON body", false)
			return
		}
	}
	if strings.TrimSpace(body.EndpointID) == "" && strings.TrimSpace(body.Host) == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "endpoint_id or host is required", false)
		return
	}
	n := r.Invalidate(body.EndpointID, body.Host)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"evicted": n,
	})
}

// RenderMetrics formats Prometheus text exposition metrics for active tenant pools and per-endpoint egress/ingress.
func (r *MultiTenantResolver) RenderMetrics() string {
	type poolSnap struct {
		epID string
		pool *UpstreamPool
	}
	r.poolMu.Lock()
	snaps := make([]poolSnap, 0, len(r.poolItems))
	for epID, el := range r.poolItems {
		snaps = append(snaps, poolSnap{epID: epID, pool: el.Value.(*tenantPoolEntry).pool})
	}
	r.poolMu.Unlock()
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].epID < snaps[j].epID })

	var sb strings.Builder
	sb.WriteString("# HELP lunadb_api_active_tenant_pools Current active upstream pools in TenantPoolRegistry.\n")
	sb.WriteString("# TYPE lunadb_api_active_tenant_pools gauge\n")
	fmt.Fprintf(&sb, "lunadb_api_active_tenant_pools %d\n", len(snaps))

	if len(snaps) > 0 {
		sb.WriteString("# HELP lunadb_api_upstream_pool_conns Current upstream pool socket counts and dynamic cap per endpoint.\n")
		sb.WriteString("# TYPE lunadb_api_upstream_pool_conns gauge\n")
		for _, s := range snaps {
			est, dialing, idle := s.pool.ActiveStats()
			fmt.Fprintf(&sb, "lunadb_api_upstream_pool_conns{endpoint_id=%q,state=\"established\"} %d\n", s.epID, est)
			fmt.Fprintf(&sb, "lunadb_api_upstream_pool_conns{endpoint_id=%q,state=\"dialing\"} %d\n", s.epID, dialing)
			fmt.Fprintf(&sb, "lunadb_api_upstream_pool_conns{endpoint_id=%q,state=\"idle\"} %d\n", s.epID, idle)
			fmt.Fprintf(&sb, "lunadb_api_upstream_pool_conns{endpoint_id=%q,state=\"max\"} %d\n", s.epID, s.pool.MaxPoolSize())
		}
	}

	r.metricsMu.RLock()
	eps := make([]string, 0, len(r.metrics))
	for ep := range r.metrics {
		eps = append(eps, ep)
	}
	sort.Strings(eps)
	sb.WriteString("# HELP lunadb_api_requests_total Total HTTP requests routed per endpoint.\n")
	sb.WriteString("# TYPE lunadb_api_requests_total counter\n")
	for _, ep := range eps {
		c := r.metrics[ep]
		fmt.Fprintf(&sb, "lunadb_api_requests_total{endpoint_id=%q,outcome=\"ok\"} %d\n", ep, c.requestsOK.Load())
		fmt.Fprintf(&sb, "lunadb_api_requests_total{endpoint_id=%q,outcome=\"error\"} %d\n", ep, c.requestsErr.Load())
	}
	sb.WriteString("# HELP lunadb_api_bytes_in_total Total HTTP request body bytes received per endpoint.\n")
	sb.WriteString("# TYPE lunadb_api_bytes_in_total counter\n")
	for _, ep := range eps {
		c := r.metrics[ep]
		fmt.Fprintf(&sb, "lunadb_api_bytes_in_total{endpoint_id=%q} %d\n", ep, c.bytesIn.Load())
	}
	sb.WriteString("# HELP lunadb_api_bytes_out_total Total HTTP response payload bytes sent per endpoint (egress).\n")
	sb.WriteString("# TYPE lunadb_api_bytes_out_total counter\n")
	for _, ep := range eps {
		c := r.metrics[ep]
		fmt.Fprintf(&sb, "lunadb_api_bytes_out_total{endpoint_id=%q} %d\n", ep, c.bytesOut.Load())
	}
	r.metricsMu.RUnlock()
	return sb.String()
}

func (r *MultiTenantResolver) handleMetricsHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(r.RenderMetrics()))
}

// --- Per-Request Ingress/Egress Byte Counters ---

type countingReadCloser struct {
	io.ReadCloser
	n int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	if c.ReadCloser == nil {
		return 0, io.EOF
	}
	n, err := c.ReadCloser.Read(p)
	c.n += int64(n)
	return n, err
}

type meteringResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	bytesOut    int64
	endpointID  string
}

func setMeteredEndpointID(w http.ResponseWriter, endpointID string) {
	if mrw, ok := w.(*meteringResponseWriter); ok {
		mrw.endpointID = endpointID
	}
}

func (m *meteringResponseWriter) WriteHeader(code int) {
	if !m.wroteHeader {
		m.status = code
		m.wroteHeader = true
	}
	m.ResponseWriter.WriteHeader(code)
}

func (m *meteringResponseWriter) Write(p []byte) (int, error) {
	if !m.wroteHeader {
		m.status = http.StatusOK
		m.wroteHeader = true
	}
	n, err := m.ResponseWriter.Write(p)
	m.bytesOut += int64(n)
	return n, err
}

func (m *meteringResponseWriter) Flush() {
	if f, ok := m.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (m *meteringResponseWriter) Unwrap() http.ResponseWriter {
	return m.ResponseWriter
}
