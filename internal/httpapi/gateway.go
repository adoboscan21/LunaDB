package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
)

const (
	defaultMaxHTTPBodyBytes   int64 = 32 << 20 // 32 MiB request body cap
	httpAuthRateWindow              = 30 * time.Second
	httpAuthBlockDuration           = 5 * time.Second
	httpAuthMaxFailuresPerIP        = 8
	httpAuthMaxTrackedClients       = 8192
)

var errRootForbiddenHTTP = errors.New("root authentication is disabled over HTTP/2 Edge API")

type httpClientAuthBucket struct {
	failures    int
	windowStart time.Time
	blockedTill time.Time
	seq         uint64
}

// GatewayConfig configures the decoupled HTTP/2 Edge gateway server in either static single-upstream mode
// (default self-hosted) or dynamic Open Core multi-tenant resolver mode (when Resolver.URL is configured).
type GatewayConfig struct {
	ListenAddr        string
	TLSConfig         *tls.Config // Optional; nil serves plain HTTP/1.1 (for external TLS terminators or local tests)
	Upstream          UpstreamConfig
	Resolver          ResolverConfig
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	MaxBodyBytes      int64
	CORSOrigins       []string
}

// Gateway is a stateless HTTP/2 + HTTP/1.1 Edge/Serverless RPC & Query server backed
// exclusively by persistent TLS 1.2+ TCP connection pool(s) to lunadb-server.
type Gateway struct {
	cfg      GatewayConfig
	pool     *UpstreamPool        // Non-nil in static single-upstream mode
	resolver *MultiTenantResolver // Non-nil in dynamic Open Core resolver mode
	srv         *http.Server
	listener    net.Listener
	corsAll     bool
	corsSet     map[string]struct{}
	watchCtx    context.Context
	cancelWatch context.CancelFunc

	staticBytesIn  atomic.Uint64
	staticBytesOut atomic.Uint64

	authRateMu  sync.Mutex
	authRateSeq uint64
	authByIP    map[string]*httpClientAuthBucket
}

// StartGateway binds the HTTP/2 listener and starts serving Edge API requests against cfg.Upstream.
func StartGateway(cfg GatewayConfig) (*Gateway, error) {
	if strings.TrimSpace(cfg.ListenAddr) == "" {
		return nil, errors.New("httpapi: ListenAddr is required")
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = 10 * time.Second
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 60 * time.Second
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 120 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxHTTPBodyBytes
	}

	var pool *UpstreamPool
	var resolver *MultiTenantResolver
	var err error
	if strings.TrimSpace(cfg.Resolver.URL) != "" {
		if err := cfg.Upstream.normalize(); err != nil {
			return nil, err
		}
		resolver, err = newMultiTenantResolver(cfg.Resolver, cfg.Upstream)
		if err != nil {
			return nil, err
		}
	} else {
		pool, err = NewUpstreamPool(cfg.Upstream)
		if err != nil {
			return nil, err
		}
	}

	var ln net.Listener
	if cfg.TLSConfig != nil {
		tlsClone := cfg.TLSConfig.Clone()
		if tlsClone.MinVersion < tls.VersionTLS12 {
			tlsClone.MinVersion = tls.VersionTLS12
		}
		tlsClone.NextProtos = []string{"h2", "http/1.1"}
		ln, err = tls.Listen("tcp", cfg.ListenAddr, tlsClone)
	} else {
		ln, err = net.Listen("tcp", cfg.ListenAddr)
	}
	if err != nil {
		if pool != nil {
			_ = pool.Close()
		}
		if resolver != nil {
			_ = resolver.Close()
		}
		return nil, fmt.Errorf("failed to bind HTTP/2 Edge gateway on %s: %w", cfg.ListenAddr, err)
	}

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	g := &Gateway{
		cfg:         cfg,
		pool:        pool,
		resolver:    resolver,
		listener:    ln,
		corsSet:     make(map[string]struct{}, len(cfg.CORSOrigins)),
		authByIP:    make(map[string]*httpClientAuthBucket),
		watchCtx:    watchCtx,
		cancelWatch: cancelWatch,
	}
	for _, o := range cfg.CORSOrigins {
		o = strings.TrimSpace(o)
		if o == "" {
			continue
		}
		if o == "*" {
			g.corsAll = true
		} else {
			g.corsSet[o] = struct{}{}
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", g.handleHealth)
	mux.HandleFunc("/v1/auth/token", g.handleIssueToken)
	mux.HandleFunc("/v1/query", g.handleQuery)
	mux.HandleFunc("/v1/rpc", g.handleRPC)
	mux.HandleFunc("/v1/watch", g.handleWatch)
	mux.HandleFunc("/v1/collections/", g.handleCollectionsREST)

	g.srv = &http.Server{
		Handler:           g.withCORS(mux),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}

	go func() {
		if sErr := g.srv.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			slog.Error("HTTP/2 Edge gateway exited with error", "error", sErr)
		}
	}()
	upstreamLabel := cfg.Resolver.URL
	poolSizeLabel := cfg.Upstream.PoolSize
	if pool != nil {
		upstreamLabel = pool.cfg.Addr
		poolSizeLabel = pool.cfg.PoolSize
	}
	slog.Info("LunaDB HTTP/2 Edge gateway listening",
		"listen_addr", ln.Addr().String(),
		"upstream", upstreamLabel,
		"multi_tenant", resolver != nil,
		"tls", cfg.TLSConfig != nil,
		"pool_size", poolSizeLabel,
	)
	return g, nil
}

// Addr returns the bound listener address.
func (g *Gateway) Addr() string {
	if g == nil || g.listener == nil {
		return ""
	}
	return g.listener.Addr().String()
}

// ResolverAdminAddr returns the bound internal resolver admin/metrics listener address (empty if disabled).
func (g *Gateway) ResolverAdminAddr() string {
	if g == nil || g.resolver == nil {
		return ""
	}
	return g.resolver.AdminAddr()
}

// InvalidateEndpoint evicts cached routes and closes pooled sockets for endpointID / host in multi-tenant mode.
func (g *Gateway) InvalidateEndpoint(endpointID, host string) int {
	if g == nil || g.resolver == nil {
		return 0
	}
	return g.resolver.Invalidate(endpointID, host)
}

// MetricsText returns Prometheus text metrics for multi-tenant pools and per-endpoint traffic.
func (g *Gateway) MetricsText() string {
	if g == nil {
		return ""
	}
	if g.resolver != nil {
		return g.resolver.RenderMetrics()
	}
	return fmt.Sprintf("lunadb_api_bytes_in_total{endpoint_id=\"default\"} %d\nlunadb_api_bytes_out_total{endpoint_id=\"default\"} %d\n",
		g.staticBytesIn.Load(), g.staticBytesOut.Load())
}

// UpstreamPool returns the underlying TCP/TLS upstream pool for diagnostics and testing (static mode).
func (g *Gateway) UpstreamPool() *UpstreamPool {
	if g == nil {
		return nil
	}
	return g.pool
}

// Close gracefully drains active HTTP requests and closes all upstream pooled connections.
func (g *Gateway) Close() error {
	if g == nil {
		return nil
	}
	if g.cancelWatch != nil {
		g.cancelWatch()
	}
	var srvErr error
	if g.srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), g.cfg.ShutdownTimeout)
		defer cancel()
		srvErr = g.srv.Shutdown(ctx)
	}
	if g.pool != nil {
		_ = g.pool.Close()
	}
	if g.resolver != nil {
		_ = g.resolver.Close()
	}
	return srvErr
}

func (g *Gateway) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && (g.corsAll || g.originAllowed(origin)) {
			if g.corsAll {
				w.Header().Set("Access-Control-Allow-Origin", "*")
			} else {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, Last-Event-ID, Cache-Control, X-LunaDB-Endpoint, X-LunaDB-Read-Preference, X-LunaDB-Min-LSN")
			w.Header().Set("Access-Control-Expose-Headers", "X-LunaDB-LSN, X-LunaDB-Resume-Token, X-LunaDB-Read-Source")
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		crc := &countingReadCloser{ReadCloser: r.Body}
		r.Body = crc
		mrw := &meteringResponseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(mrw, r)
		if g.resolver != nil {
			if mrw.endpointID != "" {
				g.resolver.recordTraffic(mrw.endpointID, mrw.status, crc.n, mrw.bytesOut)
			}
		} else {
			if crc.n > 0 {
				g.staticBytesIn.Add(uint64(crc.n))
			}
			if mrw.bytesOut > 0 {
				g.staticBytesOut.Add(uint64(mrw.bytesOut))
			}
		}
	})
}

func (g *Gateway) acquireUpstreamPool(w http.ResponseWriter, r *http.Request) (*UpstreamPool, bool) {
	if g.resolver == nil {
		return g.pool, true
	}
	pool, epID, err := g.resolver.ResolvePool(r)
	if epID != "" {
		setMeteredEndpointID(w, epID)
	}
	if err != nil {
		writeTransportErrHTTP(w, err)
		return nil, false
	}
	return pool, true
}

func parseUint64Any(v any) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case int:
		if n > 0 {
			return uint64(n)
		}
	case float64:
		if n > 0 {
			return uint64(n)
		}
	case json.Number:
		if parsed, err := strconv.ParseUint(strings.TrimSpace(n.String()), 10, 64); err == nil {
			return parsed
		}
	case string:
		if parsed, err := strconv.ParseUint(strings.TrimSpace(n), 10, 64); err == nil {
			return parsed
		}
	}
	return 0
}

func isSecondaryPreferred(pref string) bool {
	norm := strings.ToLower(strings.TrimSpace(pref))
	return norm == "secondarypreferred" || norm == "secondary_preferred"
}

func extractCausalReadOptions(r *http.Request, queryMap map[string]any, bodyPref string, bodyMinLSN uint64) (preferReplica bool, minLSN uint64) {
	hdrPref := strings.TrimSpace(r.Header.Get("X-LunaDB-Read-Preference"))
	if hdrPref != "" {
		preferReplica = isSecondaryPreferred(hdrPref)
	} else if strings.TrimSpace(bodyPref) != "" {
		preferReplica = isSecondaryPreferred(bodyPref)
	} else if queryMap != nil {
		if qp, ok := queryMap["read_preference"].(string); ok {
			preferReplica = isSecondaryPreferred(qp)
		}
	}

	if hdrMin := strings.TrimSpace(r.Header.Get("X-LunaDB-Min-LSN")); hdrMin != "" {
		if parsed, err := strconv.ParseUint(hdrMin, 10, 64); err == nil && parsed > minLSN {
			minLSN = parsed
		}
	}
	if bodyMinLSN > minLSN {
		minLSN = bodyMinLSN
	}
	if queryMap != nil {
		if qm := parseUint64Any(queryMap["min_lsn"]); qm > minLSN {
			minLSN = qm
		}
	}
	return preferReplica, minLSN
}

func shouldFallbackReplicaReadToPrimary(resp UpstreamResponse, err error) bool {
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			return false
		}
		// Note: Even ErrUpstreamAuthFailed on a replica can occur transiently 5ms after user creation,
		// token rotation, or initial replica bootstrap; falling back lets primaryPool act as the authoritative auth arbiter!
		return true
	}
	if resp.Status == protocol.StatusOk || resp.Status == protocol.StatusNotFound {
		return false
	}
	if resp.Status == protocol.StatusUnauthorized || resp.Status == protocol.StatusBadRequest || resp.Status == protocol.StatusBadCommand {
		return false
	}
	if resp.Structured != nil {
		switch resp.Structured.Code {
		case protocol.ErrCodeReplicaLagExceeded,
			protocol.ErrCodeFencedPrimary,
			protocol.ErrCodeTenantSuspended,
			protocol.ErrCodeEndpointWaking,
			protocol.ErrCodeTimeout,
			protocol.ErrCodeRateLimited:
			return true
		case protocol.ErrCodeAuthInvalid,
			protocol.ErrCodeSchemaViolation:
			return false
		}
	}
	return true
}

func (g *Gateway) acquireReadPools(w http.ResponseWriter, r *http.Request, preferReplica bool, minLSN uint64) (repPool *UpstreamPool, repEpID string, primPool *UpstreamPool, primEpID string, ok bool) {
	if g.resolver == nil {
		return nil, "", g.pool, "", true
	}
	repP, repID, primP, primID, err := g.resolver.ResolveReadTargets(r, preferReplica, minLSN)
	if repP != nil && repID != "" {
		setMeteredEndpointID(w, repID)
	} else if primID != "" {
		setMeteredEndpointID(w, primID)
	}
	if err != nil {
		writeTransportErrHTTP(w, err)
		return nil, "", nil, "", false
	}
	return repP, repID, primP, primID, true
}

func extractHTTPClientIP(r *http.Request, trustForwarded bool) string {
	if trustForwarded {
		if vals := r.Header.Values("X-Forwarded-For"); len(vals) > 0 {
			parts := strings.Split(strings.Join(vals, ","), ",")
			for i := len(parts) - 1; i >= 0; i-- {
				cand := strings.TrimSpace(parts[i])
				if cand == "" {
					continue
				}
				if ip := net.ParseIP(cand); ip != nil {
					return ip.String()
				}
				if host, _, err := net.SplitHostPort(cand); err == nil {
					if ip := net.ParseIP(host); ip != nil {
						return ip.String()
					}
				}
			}
		}
	}
	if host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr)); err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "unknown"
}

func (g *Gateway) isClientAuthRateLimited(r *http.Request) bool {
	clientIP := extractHTTPClientIP(r, g.cfg.Resolver.TrustEndpointHeader)
	now := time.Now()

	g.authRateMu.Lock()
	defer g.authRateMu.Unlock()
	st, ok := g.authByIP[clientIP]
	if !ok {
		return false
	}
	if !st.blockedTill.IsZero() && now.Before(st.blockedTill) {
		return true
	}
	if now.Sub(st.windowStart) > httpAuthRateWindow && (st.blockedTill.IsZero() || !now.Before(st.blockedTill)) {
		delete(g.authByIP, clientIP)
	}
	return false
}

func (g *Gateway) recordClientAuthOutcome(r *http.Request, authFailed bool) {
	clientIP := extractHTTPClientIP(r, g.cfg.Resolver.TrustEndpointHeader)
	now := time.Now()

	g.authRateMu.Lock()
	defer g.authRateMu.Unlock()
	if !authFailed {
		delete(g.authByIP, clientIP)
		return
	}

	st, exists := g.authByIP[clientIP]
	if !exists || now.Sub(st.windowStart) > httpAuthRateWindow {
		if len(g.authByIP) >= httpAuthMaxTrackedClients {
			for k, v := range g.authByIP {
				if now.Sub(v.windowStart) > httpAuthRateWindow && (v.blockedTill.IsZero() || !now.Before(v.blockedTill)) {
					delete(g.authByIP, k)
				}
			}
			if len(g.authByIP) >= httpAuthMaxTrackedClients {
				var oldestKey string
				var oldestSeq uint64 = ^uint64(0)
				for k, v := range g.authByIP {
					if v.seq < oldestSeq {
						oldestSeq = v.seq
						oldestKey = k
					}
				}
				if oldestKey != "" {
					delete(g.authByIP, oldestKey)
				}
			}
		}
		g.authRateSeq++
		g.authByIP[clientIP] = &httpClientAuthBucket{
			failures:    1,
			windowStart: now,
			seq:         g.authRateSeq,
		}
		return
	}
	st.failures++
	g.authRateSeq++
	st.seq = g.authRateSeq
	if st.failures >= httpAuthMaxFailuresPerIP {
		st.blockedTill = now.Add(httpAuthBlockDuration)
	}
}

const maxRootTokenCacheEntries = 4096

var (
	rootTokenCacheMu sync.RWMutex
	rootTokenCache   = make(map[[32]byte]bool, 256)
)

func isRootBearerToken(tok string) bool {
	sum := sha256.Sum256([]byte(tok))
	rootTokenCacheMu.RLock()
	cached, ok := rootTokenCache[sum]
	rootTokenCacheMu.RUnlock()
	if ok {
		return cached
	}

	isRoot := false
	parts := strings.Split(tok, ".")
	if len(parts) == 3 && parts[0] == "v2" {
		if payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var payload struct {
				Username string `bson:"u"`
			}
			if err := bson.Unmarshal(payloadBytes, &payload); err == nil {
				isRoot = strings.TrimSpace(payload.Username) == "root"
			}
		}
	}

	rootTokenCacheMu.Lock()
	if len(rootTokenCache) >= maxRootTokenCacheEntries {
		clear(rootTokenCache)
	}
	rootTokenCache[sum] = isRoot
	rootTokenCacheMu.Unlock()
	return isRoot
}

func acceptsBSON(r *http.Request) bool {
	return strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/bson")
}

func (g *Gateway) originAllowed(origin string) bool {
	_, ok := g.corsSet[origin]
	return ok
}

func parseAuthHeader(r *http.Request) (AuthCreds, error) {
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if authHdr == "" {
		return AuthCreds{}, errors.New("missing Authorization header")
	}
	if strings.HasPrefix(authHdr, "Bearer ") {
		tok := strings.TrimSpace(strings.TrimPrefix(authHdr, "Bearer "))
		if tok == "" {
			return AuthCreds{}, errors.New("empty Bearer token")
		}
		if isRootBearerToken(tok) {
			return AuthCreds{}, errRootForbiddenHTTP
		}
		return newBearerCreds(tok), nil
	}
	if strings.HasPrefix(authHdr, "Basic ") {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(strings.TrimPrefix(authHdr, "Basic ")))
		if err != nil {
			return AuthCreds{}, errors.New("invalid Basic auth encoding")
		}
		parts := strings.SplitN(string(raw), ":", 2)
		if len(parts) != 2 || parts[0] == "" {
			return AuthCreds{}, errors.New("malformed Basic auth credentials")
		}
		if strings.TrimSpace(parts[0]) == "root" {
			return AuthCreds{}, errRootForbiddenHTTP
		}
		return newBasicCreds(parts[0], parts[1]), nil
	}
	return AuthCreds{}, errors.New("unsupported Authorization scheme (use Bearer or Basic)")
}

var errBodyTooLarge = errors.New("request body exceeds maximum allowed size")

func (g *Gateway) decodeBody(r *http.Request, dst any) error {
	limit := g.cfg.MaxBodyBytes
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(body)) > limit {
		return errBodyTooLarge
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return io.EOF
	}
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/bson") {
		return bson.Unmarshal(body, dst)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	return dec.Decode(dst)
}

// normalizeJSONNumbers recursively converts json.Number into exact int64 (preserving int64 > 2^53) or float64
// so bson.Marshal encodes numeric fields with full BSON fidelity.
func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return s
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeJSONNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeJSONNumbers(val)
		}
		return out
	default:
		return v
	}
}

func normalizeMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	return normalizeJSONNumbers(m).(map[string]any)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErrorJSON(w http.ResponseWriter, status int, code, msg string, retryable bool) {
	writeJSON(w, status, map[string]any{
		"ok":        false,
		"code":      code,
		"error":     msg,
		"retryable": retryable,
	})
}

func writeResponseEncoded(w http.ResponseWriter, r *http.Request, status int, payload any) {
	if strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/bson") {
		if b, err := bson.Marshal(payload); err == nil {
			w.Header().Set("Content-Type", "application/bson")
			w.WriteHeader(status)
			_, _ = w.Write(b)
			return
		}
	}
	writeJSON(w, status, payload)
}

func writeDecodeError(w http.ResponseWriter, err error, fallbackMsg string) {
	if errors.Is(err, errBodyTooLarge) {
		writeErrorJSON(w, http.StatusRequestEntityTooLarge, "ERR_PAYLOAD_TOO_LARGE", err.Error(), false)
		return
	}
	writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", fallbackMsg, false)
}

func writeTransportErrHTTP(w http.ResponseWriter, err error) {
	var upProtoErr *UpstreamProtocolError
	if errors.As(err, &upProtoErr) {
		writeUpstreamStatusHTTP(w, upProtoErr.Response)
		return
	}
	switch {
	case errors.Is(err, errRootForbiddenHTTP):
		writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
	case errors.Is(err, ErrEndpointNotFound):
		writeErrorJSON(w, http.StatusNotFound, "ERR_ENDPOINT_NOT_FOUND", err.Error(), false)
	case errors.Is(err, ErrEndpointWaking):
		w.Header().Set("Retry-After", "1")
		writeErrorJSON(w, http.StatusServiceUnavailable, protocol.ErrCodeEndpointWaking, err.Error(), true)
	case errors.Is(err, ErrTenantSuspendedHTTP):
		writeErrorJSON(w, http.StatusServiceUnavailable, protocol.ErrCodeTenantSuspended, err.Error(), false)
	case errors.Is(err, ErrUpstreamAuthFailed):
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
	case errors.Is(err, ErrEdgePoolBusy):
		w.Header().Set("Retry-After", "1")
		writeErrorJSON(w, http.StatusTooManyRequests, "ERR_EDGE_POOL_BUSY", err.Error(), true)
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, ErrPoolAcquireTimeout):
		writeErrorJSON(w, http.StatusGatewayTimeout, protocol.ErrCodeTimeout, err.Error(), true)
	case errors.Is(err, ErrUpstreamUnavailable) || errors.Is(err, ErrPoolClosed):
		writeErrorJSON(w, http.StatusServiceUnavailable, "ERR_UPSTREAM_UNAVAILABLE", err.Error(), true)
	default:
		writeErrorJSON(w, http.StatusBadGateway, "ERR_UPSTREAM_ERROR", err.Error(), true)
	}
}

func writeUpstreamStatusHTTP(w http.ResponseWriter, resp UpstreamResponse) {
	msg := resp.Message
	if resp.Structured != nil && resp.Structured.Message != "" {
		msg = resp.Structured.Message
	}
	if resp.Structured != nil && resp.Structured.Code != "" {
		code := resp.Structured.Code
		retryable := resp.Structured.Retryable
		switch code {
		case protocol.ErrCodeMVCCConflict:
			writeErrorJSON(w, http.StatusConflict, code, msg, true)
		case protocol.ErrCodeUniqueViolation, protocol.ErrCodeKeyExists:
			writeErrorJSON(w, http.StatusConflict, code, msg, retryable)
		case protocol.ErrCodeSchemaViolation,
			protocol.ErrCodeReadOnlyTx,
			protocol.ErrCodeInvalidUpdateOp,
			protocol.ErrCodeInvalidUpdatePath,
			protocol.ErrCodeTypeMismatch,
			protocol.ErrCodeNumericOverflow,
			protocol.ErrCodeImmutableField:
			writeErrorJSON(w, http.StatusBadRequest, code, msg, retryable)
		case protocol.ErrCodeReadOnlyReplica:
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, retryable)
		case protocol.ErrCodeDiskFull:
			writeErrorJSON(w, http.StatusInsufficientStorage, code, msg, retryable)
		case protocol.ErrCodeQuotaExceeded:
			httpCode := http.StatusPaymentRequired
			if resp.Structured.Details != nil {
				if resKind, ok := resp.Structured.Details["resource"].(string); ok {
					switch resKind {
					case "disk":
						httpCode = http.StatusInsufficientStorage
					case "watch_streams":
						httpCode = http.StatusTooManyRequests
					}
				}
			}
			writeJSON(w, httpCode, map[string]any{
				"ok":        false,
				"code":      code,
				"error":     msg,
				"retryable": false,
				"details":   resp.Structured.Details,
			})
		case protocol.ErrCodeResumeTokenExpired:
			writeJSON(w, http.StatusGone, map[string]any{
				"ok":        false,
				"code":      code,
				"error":     msg,
				"retryable": false,
				"details":   resp.Structured.Details,
			})
		case protocol.ErrCodeRateLimited:
			w.Header().Set("Retry-After", "1")
			writeErrorJSON(w, http.StatusTooManyRequests, code, msg, true)
		case protocol.ErrCodeTenantSuspended:
			if retryable {
				w.Header().Set("Retry-After", "1")
			}
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, retryable)
		case protocol.ErrCodeEndpointWaking:
			w.Header().Set("Retry-After", "1")
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, true)
		case protocol.ErrCodeFencedPrimary:
			w.Header().Set("Retry-After", "1")
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, true)
		case protocol.ErrCodeReplicaLagExceeded:
			w.Header().Set("Retry-After", "1")
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, true)
		case protocol.ErrCodeSyncQuorumUnavailable:
			w.Header().Set("Retry-After", "1")
			writeErrorJSON(w, http.StatusServiceUnavailable, code, msg, true)
		case protocol.ErrCodeResourceExhausted:
			writeErrorJSON(w, http.StatusUnprocessableEntity, code, msg, retryable)
		case protocol.ErrCodeTimeout:
			writeErrorJSON(w, http.StatusGatewayTimeout, code, msg, true)
		case protocol.ErrCodeAuthInvalid:
			writeErrorJSON(w, http.StatusUnauthorized, code, msg, false)
		default:
			writeErrorJSON(w, http.StatusInternalServerError, code, msg, retryable)
		}
		return
	}

	switch resp.Status {
	case protocol.StatusNotFound:
		writeErrorJSON(w, http.StatusNotFound, "ERR_NOT_FOUND", msg, false)
	case protocol.StatusUnauthorized:
		low := strings.ToLower(msg)
		if strings.Contains(low, "session invalidated") || strings.Contains(low, "authentication failed") {
			writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, msg, false)
			return
		}
		writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", msg, false)
	case protocol.StatusBadRequest, protocol.StatusBadCommand:
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", msg, false)
	default:
		writeErrorJSON(w, http.StatusInternalServerError, "ERR_INTERNAL", msg, false)
	}
}

func (g *Gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "GET required", false)
		return
	}
	// In multi-tenant dynamic resolver mode, container loopback healthchecks (127.0.0.1 / localhost without tenant Host)
	// verify gateway readiness directly without failing route resolution.
	if g.resolver != nil {
		hostKey := extractRoutingHostKey(r, g.cfg.Resolver.TrustEndpointHeader)
		if isLoopbackHealthHost(hostKey) {
			writeJSON(w, http.StatusOK, map[string]any{
				"status":  "ok",
				"version": "3.3.0",
				"mode":    "multi_tenant",
			})
			return
		}
	}
	pool, ok := g.acquireUpstreamPool(w, r)
	if !ok {
		return
	}
	sh, err := pool.HealthHello(r.Context())
	if err != nil {
		writeErrorJSON(w, http.StatusServiceUnavailable, "ERR_UPSTREAM_UNAVAILABLE", err.Error(), true)
		return
	}
	version := sh.ServerVersion
	if version == "" {
		version = "3.3.0"
	}
	role := sh.Role
	if role == "" {
		role = "primary"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":     "ok",
		"version":    version,
		"role":       role,
		"cluster_id": sh.ClusterID,
		"term":       sh.Term,
	})
}

func (g *Gateway) handleIssueToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
		return
	}
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	var req struct {
		Username   string `json:"username" bson:"username"`
		Password   string `json:"password" bson:"password"`
		TTLSeconds uint32 `json:"ttl_seconds" bson:"ttl_seconds"`
	}
	decodeErr := g.decodeBody(r, &req)
	if decodeErr != nil && !errors.Is(decodeErr, io.EOF) {
		writeDecodeError(w, decodeErr, "invalid request body")
		return
	}

	// Allow Basic Auth header fallback when username/password are omitted from body.
	if req.Username == "" && req.Password == "" {
		creds, aErr := parseAuthHeader(r)
		if errors.Is(aErr, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", aErr.Error(), false)
			return
		}
		if aErr == nil && creds.kind == authBasic {
			req.Username = creds.username
			req.Password = creds.password
		}
	}
	if strings.TrimSpace(req.Username) == "root" {
		writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", errRootForbiddenHTTP.Error(), false)
		return
	}
	if req.Username == "" || req.Password == "" {
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, "username and password are required", false)
		return
	}
	pool, ok := g.acquireUpstreamPool(w, r)
	if !ok {
		return
	}

	tok, user, exp, err := pool.IssueToken(r.Context(), req.Username, req.Password, req.TTLSeconds)
	if err != nil {
		if errors.Is(err, ErrUpstreamAuthFailed) {
			g.recordClientAuthOutcome(r, true)
		}
		writeTransportErrHTTP(w, err)
		return
	}
	g.recordClientAuthOutcome(r, false)
	writeResponseEncoded(w, r, http.StatusOK, map[string]any{
		"ok":         true,
		"token":      tok,
		"username":   user,
		"expires_at": exp.UTC().Format(time.RFC3339),
	})
}

func (g *Gateway) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
		return
	}
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	creds, err := parseAuthHeader(r)
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
		return
	}

	var req struct {
		Collection     string         `json:"collection" bson:"collection"`
		Query          map[string]any `json:"query" bson:"query"`
		ReadPreference string         `json:"read_preference" bson:"read_preference"`
		MinLSN         uint64         `json:"min_lsn" bson:"min_lsn"`
	}
	if err := g.decodeBody(r, &req); err != nil {
		writeDecodeError(w, err, "invalid query payload")
		return
	}
	preferRep, minLSN := extractCausalReadOptions(r, req.Query, req.ReadPreference, req.MinLSN)
	repPool, _, primPool, primEpID, ok := g.acquireReadPools(w, r, preferRep, minLSN)
	if !ok {
		return
	}
	g.executeQueryOverUpstreamCausal(w, r, repPool, primPool, primEpID, preferRep, minLSN, creds, req.Collection, req.Query)
}

func (g *Gateway) executeQueryOverUpstreamCausal(
	w http.ResponseWriter,
	r *http.Request,
	repPool *UpstreamPool,
	primPool *UpstreamPool,
	primEpID string,
	preferReplica bool,
	minLSN uint64,
	creds AuthCreds,
	collection string,
	queryMap map[string]any,
) {
	if strings.TrimSpace(collection) == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "collection is required", false)
		return
	}
	normQuery := normalizeMap(queryMap)
	if normQuery == nil {
		normQuery = map[string]any{}
	}
	if minLSN > 0 {
		normQuery["min_lsn"] = minLSN
	}
	qBytes, err := bson.Marshal(normQuery)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "failed to encode query BSON", false)
		return
	}

	targetPool := primPool
	readSource := "primary"
	if preferReplica && repPool != nil {
		targetPool = repPool
		readSource = "replica"
	}

	resp, err := targetPool.Exec(r.Context(), creds, func(wr io.Writer) error {
		return protocol.WriteCollectionQueryCommand(wr, collection, qBytes)
	})
	if targetPool == repPool && shouldFallbackReplicaReadToPrimary(resp, err) && primPool != nil {
		if primEpID != "" {
			setMeteredEndpointID(w, primEpID)
		}
		readSource = "primary"
		resp, err = primPool.Exec(r.Context(), creds, func(wr io.Writer) error {
			return protocol.WriteCollectionQueryCommand(wr, collection, qBytes)
		})
	}
	if err != nil {
		if errors.Is(err, ErrUpstreamAuthFailed) {
			g.recordClientAuthOutcome(r, true)
		}
		writeTransportErrHTTP(w, err)
		return
	}
	g.recordClientAuthOutcome(r, false)
	if resp.Status != protocol.StatusOk {
		writeUpstreamStatusHTTP(w, resp)
		return
	}
	if preferReplica {
		w.Header().Set("X-LunaDB-Read-Source", readSource)
	}

	var env bson.M
	if len(resp.Data) > 0 {
		if uErr := bson.Unmarshal(resp.Data, &env); uErr != nil {
			writeErrorJSON(w, http.StatusBadGateway, "ERR_UPSTREAM_DECODE", "failed to decode upstream query results", false)
			return
		}
	}
	results := env["results"]
	if results == nil {
		results = []any{}
	}
	out := map[string]any{
		"ok":      true,
		"results": results,
	}
	if nc, ok := env["next_cursor"].(string); ok && nc != "" {
		out["next_cursor"] = nc
	}
	writeResponseEncoded(w, r, http.StatusOK, out)
}

func (g *Gateway) execUpstream(r *http.Request, pool *UpstreamPool, creds AuthCreds, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	resp, err := pool.Exec(r.Context(), creds, writeFn)
	if err != nil {
		if errors.Is(err, ErrUpstreamAuthFailed) {
			g.recordClientAuthOutcome(r, true)
		}
		return UpstreamResponse{}, err
	}
	g.recordClientAuthOutcome(r, false)
	return resp, nil
}

func (g *Gateway) execUpstreamRead(r *http.Request, pool *UpstreamPool, creds AuthCreds, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	resp, err := pool.ExecRead(r.Context(), creds, writeFn)
	if err != nil {
		if errors.Is(err, ErrUpstreamAuthFailed) {
			g.recordClientAuthOutcome(r, true)
		}
		return UpstreamResponse{}, err
	}
	g.recordClientAuthOutcome(r, false)
	return resp, nil
}

func (g *Gateway) handleRPC(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
		return
	}
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	creds, err := parseAuthHeader(r)
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
		return
	}

	var req struct {
		Op             string           `json:"op" bson:"op"`
		Collection     string           `json:"collection" bson:"collection"`
		Key            string           `json:"key" bson:"key"`
		Keys           []string         `json:"keys" bson:"keys"`
		Doc            map[string]any   `json:"doc" bson:"doc"`
		Docs           []map[string]any `json:"docs" bson:"docs"`
		Items          []map[string]any `json:"items" bson:"items"`
		Patch          map[string]any   `json:"patch" bson:"patch"`
		Update         map[string]any   `json:"update" bson:"update"`
		Condition      map[string]any   `json:"condition" bson:"condition"`
		Upsert         bool             `json:"upsert" bson:"upsert"`
		ReturnDocument string           `json:"return_document" bson:"return_document"`
		Field          string           `json:"field" bson:"field"`
		IndexSpec      map[string]any   `json:"index_spec" bson:"index_spec"`
		Schema         map[string]any   `json:"schema" bson:"schema"`
		Query          map[string]any   `json:"query" bson:"query"`
		ReadPreference string           `json:"read_preference" bson:"read_preference"`
		MinLSN         uint64           `json:"min_lsn" bson:"min_lsn"`
	}
	if err := g.decodeBody(r, &req); err != nil {
		writeDecodeError(w, err, "invalid rpc payload")
		return
	}
	preferRep, minLSN := extractCausalReadOptions(r, req.Query, req.ReadPreference, req.MinLSN)
	isReadOp := req.Op == "get" || req.Op == "mget" || req.Op == "query"
	var repPool *UpstreamPool
	var pool *UpstreamPool
	var primEpID string
	var ok bool
	if isReadOp && preferRep {
		repPool, _, pool, primEpID, ok = g.acquireReadPools(w, r, true, minLSN)
	} else {
		pool, ok = g.acquireUpstreamPool(w, r)
	}
	if !ok {
		return
	}

	switch req.Op {
	case "collection_list":
		resp, err := g.execUpstreamRead(r, pool, creds, protocol.WriteCollectionListCommand)
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var wrapper struct {
			List []string `bson:"list"`
		}
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &wrapper)
		}
		if wrapper.List == nil {
			wrapper.List = []string{}
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "collections": wrapper.List})

	case "collection_create":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionCreateCommand(wr, req.Collection)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true})

	case "collection_delete":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionDeleteCommand(wr, req.Collection)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true})

	case "get":
		execCausalGet := func(targetPool *UpstreamPool) (UpstreamResponse, error) {
			one := 1
			qBytes, mErr := bson.Marshal(bson.M{
				"filter":  bson.M{"field": globalconst.ID, "op": "=", "value": req.Key},
				"limit":   one,
				"min_lsn": minLSN,
			})
			if mErr != nil {
				return UpstreamResponse{}, mErr
			}
			return g.execUpstreamRead(r, targetPool, creds, func(wr io.Writer) error {
				return protocol.WriteCollectionQueryCommand(wr, req.Collection, qBytes)
			})
		}
		writeCausalGetResp := func(qResp UpstreamResponse, readSource string) {
			if qResp.Status == protocol.StatusNotFound {
				if readSource != "" {
					w.Header().Set("X-LunaDB-Read-Source", readSource)
				}
				writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": false})
				return
			}
			if qResp.Status != protocol.StatusOk {
				writeUpstreamStatusHTTP(w, qResp)
				return
			}
			var env struct {
				Results []bson.M `bson:"results"`
			}
			if len(qResp.Data) > 0 {
				_ = bson.Unmarshal(qResp.Data, &env)
			}
			if readSource != "" {
				w.Header().Set("X-LunaDB-Read-Source", readSource)
			}
			if len(env.Results) == 0 {
				writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": false})
				return
			}
			writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": true, "value": env.Results[0]})
		}
		if preferRep && repPool != nil {
			if minLSN > 0 {
				qResp, qErr := execCausalGet(repPool)
				if !shouldFallbackReplicaReadToPrimary(qResp, qErr) {
					if qErr != nil {
						writeTransportErrHTTP(w, qErr)
						return
					}
					writeCausalGetResp(qResp, "replica")
					return
				}
			} else {
				repResp, repErr := g.execUpstreamRead(r, repPool, creds, func(wr io.Writer) error {
					return protocol.WriteCollectionItemGetCommand(wr, req.Collection, req.Key)
				})
				if !shouldFallbackReplicaReadToPrimary(repResp, repErr) {
					if repErr != nil {
						writeTransportErrHTTP(w, repErr)
						return
					}
					if repResp.Status == protocol.StatusNotFound {
						w.Header().Set("X-LunaDB-Read-Source", "replica")
						writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": false})
						return
					}
					if repResp.Status != protocol.StatusOk {
						writeUpstreamStatusHTTP(w, repResp)
						return
					}
					if acceptsBSON(r) && len(repResp.Data) > 0 {
						w.Header().Set("X-LunaDB-Read-Source", "replica")
						writeResponseEncoded(w, r, http.StatusOK, bson.D{
							{Key: "ok", Value: true},
							{Key: "found", Value: true},
							{Key: "value", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: repResp.Data}},
						})
						return
					}
					var doc bson.M
					if len(repResp.Data) > 0 {
						_ = bson.Unmarshal(repResp.Data, &doc)
					}
					w.Header().Set("X-LunaDB-Read-Source", "replica")
					writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": true, "value": doc})
					return
				}
			}
			if primEpID != "" {
				setMeteredEndpointID(w, primEpID)
			}
		}
		if minLSN > 0 {
			resp, err := execCausalGet(pool)
			if err != nil {
				writeTransportErrHTTP(w, err)
				return
			}
			src := ""
			if preferRep {
				src = "primary"
			}
			writeCausalGetResp(resp, src)
			return
		}
		resp, err := g.execUpstreamRead(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemGetCommand(wr, req.Collection, req.Key)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if preferRep {
			w.Header().Set("X-LunaDB-Read-Source", "primary")
		}
		if resp.Status == protocol.StatusNotFound {
			writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": false})
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		if acceptsBSON(r) && len(resp.Data) > 0 {
			writeResponseEncoded(w, r, http.StatusOK, bson.D{
				{Key: "ok", Value: true},
				{Key: "found", Value: true},
				{Key: "value", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: resp.Data}},
			})
			return
		}
		var doc bson.M
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &doc)
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "found": true, "value": doc})

	case "mget":
		g.executeMGetOverUpstream(w, r, repPool, pool, primEpID, creds, req.Collection, req.Keys, preferRep, minLSN)

	case "set":
		if req.Doc == nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "doc is required", false)
			return
		}
		normDoc := normalizeMap(req.Doc)
		key := req.Key
		if key == "" {
			if id, ok := normDoc[globalconst.ID].(string); ok && id != "" {
				key = id
			}
		}
		rawDoc, err := bson.Marshal(normDoc)
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemSetCommand(wr, req.Collection, key, rawDoc)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var setEnv struct {
			Document bson.Raw `bson:"document"`
		}
		var savedDoc bson.M
		if len(resp.Data) > 0 {
			if err := bson.Unmarshal(resp.Data, &setEnv); err == nil && len(setEnv.Document) > 0 {
				_ = bson.Unmarshal(setEnv.Document, &savedDoc)
			}
		}
		if key == "" && savedDoc != nil {
			if id, ok := savedDoc[globalconst.ID].(string); ok {
				key = id
			}
		}
		out := map[string]any{"ok": true, "key": key, "value": savedDoc}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "set_many":
		rawDocs := req.Docs
		arr := make([]any, len(rawDocs))
		for i, d := range rawDocs {
			arr[i] = normalizeMap(d)
		}
		payload, err := bson.Marshal(bson.M{"array": arr})
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemSetManyCommand(wr, req.Collection, payload)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true, "message": resp.Message}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "mutate":
		g.executeMutateOverUpstream(w, r, pool, creds, req.Collection, req.Key, req.Update, req.Condition, req.Upsert, req.ReturnDocument)

	case "update_many":
		arr := make([]any, len(req.Items))
		for i, item := range req.Items {
			arr[i] = normalizeMap(item)
		}
		payload, err := bson.Marshal(bson.M{"array": arr})
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemUpdateManyCommand(wr, req.Collection, payload)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true, "message": resp.Message}
		if len(resp.Data) > 0 {
			var fk struct {
				FailedKeys []string `bson:"failed_keys"`
			}
			if bson.Unmarshal(resp.Data, &fk) == nil && len(fk.FailedKeys) > 0 {
				out["failed_keys"] = fk.FailedKeys
			}
		}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "delete":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemDeleteCommand(wr, req.Collection, req.Key)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "delete_many":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemDeleteManyCommand(wr, req.Collection, req.Keys)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true, "message": resp.Message}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "update_where":
		qBytes, err := bson.Marshal(normalizeMap(req.Query))
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		pBytes, err := bson.Marshal(normalizeMap(req.Patch))
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionUpdateWhereCommand(wr, req.Collection, qBytes, pBytes)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true, "message": resp.Message}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "delete_where":
		qBytes, err := bson.Marshal(normalizeMap(req.Query))
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionDeleteWhereCommand(wr, req.Collection, qBytes)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		out := map[string]any{"ok": true, "message": resp.Message}
		attachCommitLSNHTTP(w, out, extractCommitLSN(resp))
		writeResponseEncoded(w, r, http.StatusOK, out)

	case "query":
		g.executeQueryOverUpstreamCausal(w, r, repPool, pool, primEpID, preferRep, minLSN, creds, req.Collection, req.Query)

	case "index_create_ex":
		if req.IndexSpec == nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "collection and index_spec required", false)
			return
		}
		specBytes, err := bson.Marshal(normalizeMap(req.IndexSpec))
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
			return
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteIndexCreateExCommand(wr, req.Collection, specBytes)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var created bson.M
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &created)
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "index": created})

	case "index_list":
		resp, err := g.execUpstreamRead(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionIndexListCommand(wr, req.Collection)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var wrapper struct {
			List  []string `bson:"list"`
			Specs []bson.M `bson:"specs"`
		}
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &wrapper)
		}
		if wrapper.List == nil {
			wrapper.List = []string{}
		}
		if wrapper.Specs == nil {
			wrapper.Specs = []bson.M{}
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{
			"ok":          true,
			"indexes":     wrapper.List,
			"index_specs": wrapper.Specs,
		})

	case "index_delete":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionIndexDeleteCommand(wr, req.Collection, req.Field)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true})

	case "schema_set":
		var schemaBytes []byte
		if req.Schema != nil {
			var err error
			schemaBytes, err = bson.Marshal(normalizeMap(req.Schema))
			if err != nil {
				writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
				return
			}
		}
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionSchemaSetCommand(wr, req.Collection, schemaBytes)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true})

	case "schema_get":
		resp, err := g.execUpstreamRead(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionSchemaGetCommand(wr, req.Collection)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var schema bson.M
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &schema)
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "schema": schema})

	case "analyze":
		resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteAnalyzeCommand(wr, req.Collection)
		})
		if err != nil {
			writeTransportErrHTTP(w, err)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		var out bson.M
		if len(resp.Data) > 0 {
			_ = bson.Unmarshal(resp.Data, &out)
		}
		if out == nil {
			out = bson.M{}
		}
		out["ok"] = true
		writeResponseEncoded(w, r, http.StatusOK, out)

	default:
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_OP", fmt.Sprintf("unsupported rpc op '%s'", req.Op), false)
	}
}

func extractCommitLSN(resp UpstreamResponse) uint64 {
	if len(resp.Data) >= 5 {
		if rv, err := bson.Raw(resp.Data).LookupErr("commit_lsn"); err == nil {
			switch rv.Type {
			case bson.TypeInt64:
				if v := rv.Int64(); v > 0 {
					return uint64(v)
				}
			case bson.TypeInt32:
				if v := rv.Int32(); v > 0 {
					return uint64(v)
				}
			}
		}
	}
	return 0
}

func attachCommitLSNHTTP(w http.ResponseWriter, out map[string]any, lsn uint64) {
	if lsn > 0 {
		w.Header().Set("X-LunaDB-LSN", strconv.FormatUint(lsn, 10))
		if out != nil {
			out["commit_lsn"] = lsn
		}
	}
}

func (g *Gateway) executeMutateOverUpstream(
	w http.ResponseWriter,
	r *http.Request,
	pool *UpstreamPool,
	creds AuthCreds,
	collection string,
	key string,
	updateMap map[string]any,
	conditionMap map[string]any,
	upsert bool,
	returnDoc string,
) {
	if strings.TrimSpace(collection) == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "collection is required", false)
		return
	}
	if updateMap == nil {
		writeErrorJSON(w, http.StatusBadRequest, protocol.ErrCodeInvalidUpdateOp, "update is required", false)
		return
	}
	if key == "" && !upsert {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "key is required unless upsert is true", false)
		return
	}
	reqObj := bson.M{
		"update": normalizeMap(updateMap),
		"upsert": upsert,
	}
	if len(conditionMap) > 0 {
		reqObj["condition"] = normalizeMap(conditionMap)
	}
	if strings.TrimSpace(returnDoc) != "" {
		reqObj["return_document"] = strings.TrimSpace(returnDoc)
	}
	reqBytes, err := bson.Marshal(reqObj)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", err.Error(), false)
		return
	}
	resp, err := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
		return protocol.WriteCollectionItemMutateCommand(wr, collection, key, reqBytes)
	})
	if err != nil {
		writeTransportErrHTTP(w, err)
		return
	}
	if resp.Status != protocol.StatusOk {
		writeUpstreamStatusHTTP(w, resp)
		return
	}

	var mutWire struct {
		Matched   bool   `bson:"matched"`
		Modified  bool   `bson:"modified"`
		Upserted  bool   `bson:"upserted"`
		Exists    bool   `bson:"exists"`
		Key       string `bson:"key"`
		CommitLSN int64  `bson:"commit_lsn"`
		Document  bson.M `bson:"document"`
	}
	if len(resp.Data) > 0 {
		if uErr := bson.Unmarshal(resp.Data, &mutWire); uErr != nil {
			writeErrorJSON(w, http.StatusBadGateway, "ERR_UPSTREAM_DECODE", "failed to decode mutate response", false)
			return
		}
	}
	lsn := extractCommitLSN(resp)
	if lsn == 0 && mutWire.CommitLSN > 0 {
		lsn = uint64(mutWire.CommitLSN)
	}
	out := map[string]any{
		"ok":       true,
		"matched":  mutWire.Matched,
		"modified": mutWire.Modified,
		"upserted": mutWire.Upserted,
		"exists":   mutWire.Exists,
		"key":      mutWire.Key,
		"value":    mutWire.Document,
	}
	attachCommitLSNHTTP(w, out, lsn)
	writeResponseEncoded(w, r, http.StatusOK, out)
}

// executeMGetOverUpstream executes CmdCollectionItemGetMany (40) with causal secondaryPreferred fallback
// and zero-unmarshal application/bson passthrough.
func (g *Gateway) executeMGetOverUpstream(
	w http.ResponseWriter,
	r *http.Request,
	repPool *UpstreamPool,
	primPool *UpstreamPool,
	primEpID string,
	creds AuthCreds,
	collection string,
	keys []string,
	preferRep bool,
	minLSN uint64,
) {
	if strings.TrimSpace(collection) == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "collection is required", false)
		return
	}
	if uint32(len(keys)) > protocol.MaxMGetKeys {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", fmt.Sprintf("keys count %d exceeds maximum %d", len(keys), protocol.MaxMGetKeys), false)
		return
	}

	writeMGetResp := func(resp UpstreamResponse) {
		if acceptsBSON(r) && len(resp.Data) >= 5 {
			raw := bson.Raw(resp.Data)
			resVal, _ := raw.LookupErr("results")
			missVal, _ := raw.LookupErr("missing")
			out := bson.D{{Key: "ok", Value: true}}
			if resVal.Type == bsontype.Array {
				out = append(out, bson.E{Key: "results", Value: resVal})
			} else {
				out = append(out, bson.E{Key: "results", Value: bson.A{}})
			}
			if missVal.Type == bsontype.Array {
				out = append(out, bson.E{Key: "missing", Value: missVal})
			} else {
				out = append(out, bson.E{Key: "missing", Value: bson.A{}})
			}
			writeResponseEncoded(w, r, http.StatusOK, out)
			return
		}
		var wire struct {
			Results []struct {
				ID  string `bson:"_id"`
				Doc bson.M `bson:"doc"`
			} `bson:"results"`
			Missing []string `bson:"missing"`
		}
		if len(resp.Data) > 0 {
			if uErr := bson.Unmarshal(resp.Data, &wire); uErr != nil {
				writeErrorJSON(w, http.StatusBadGateway, "ERR_UPSTREAM_DECODE", fmt.Sprintf("failed to decode upstream mget response: %v", uErr), true)
				return
			}
		}
		docsMap := make(map[string]any, len(wire.Results))
		resultsList := make([]map[string]any, 0, len(wire.Results))
		for _, item := range wire.Results {
			docsMap[item.ID] = item.Doc
			resultsList = append(resultsList, map[string]any{"_id": item.ID, "doc": item.Doc})
		}
		missing := wire.Missing
		if missing == nil {
			missing = []string{}
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{
			"ok":        true,
			"documents": docsMap,
			"results":   resultsList,
			"missing":   missing,
		})
	}

	// Build causal MGET payload via CmdCollectionQuery (_id IN uniqueKeys + min_lsn) so X-LunaDB-Min-LSN
	// is enforced identically on replicas and static single-upstream mode with transparent primary fallback.
	execCausalMGet := func(targetPool *UpstreamPool) (UpstreamResponse, error) {
		uniqueKeys := make([]string, 0, len(keys))
		seen := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			if k == "" || len(k) > 32768 {
				return UpstreamResponse{Status: protocol.StatusBadRequest, Message: "keys must be non-empty and <= 32768 bytes"}, nil
			}
			if _, dup := seen[k]; !dup {
				seen[k] = struct{}{}
				uniqueKeys = append(uniqueKeys, k)
			}
		}
		if len(uniqueKeys) == 0 {
			emptyRaw, _ := bson.Marshal(bson.D{{Key: "results", Value: bson.A{}}, {Key: "missing", Value: bson.A{}}})
			return UpstreamResponse{Status: protocol.StatusOk, Message: "OK", Data: emptyRaw}, nil
		}
		lim := len(uniqueKeys)
		qBytes, mErr := bson.Marshal(bson.M{
			"filter":  bson.M{"field": globalconst.ID, "op": "in", "value": uniqueKeys},
			"limit":   lim,
			"min_lsn": minLSN,
		})
		if mErr != nil {
			return UpstreamResponse{}, mErr
		}
		qResp, qErr := g.execUpstreamRead(r, targetPool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionQueryCommand(wr, collection, qBytes)
		})
		if qErr != nil || qResp.Status != protocol.StatusOk {
			return qResp, qErr
		}
		var qr struct {
			Results []bson.Raw `bson:"results"`
		}
		if len(qResp.Data) > 0 {
			if uErr := bson.Unmarshal(qResp.Data, &qr); uErr != nil {
				return UpstreamResponse{}, fmt.Errorf("decode causal mget query response: %w", uErr)
			}
		}
		byID := make(map[string]bson.Raw, len(qr.Results))
		for _, doc := range qr.Results {
			if rv, lErr := doc.LookupErr(globalconst.ID); lErr == nil && rv.Type == bsontype.String {
				byID[rv.StringValue()] = doc
			}
		}
		results := make(bson.A, 0, len(byID))
		missing := make(bson.A, 0)
		for _, k := range uniqueKeys {
			if doc, found := byID[k]; found {
				results = append(results, bson.D{
					{Key: globalconst.ID, Value: k},
					{Key: "doc", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: doc}},
				})
			} else {
				missing = append(missing, k)
			}
		}
		outBytes, mErr := bson.Marshal(bson.D{{Key: "results", Value: results}, {Key: "missing", Value: missing}})
		if mErr != nil {
			return UpstreamResponse{}, mErr
		}
		return UpstreamResponse{Status: protocol.StatusOk, Message: "OK", Data: outBytes}, nil
	}

	if preferRep && repPool != nil {
		var repResp UpstreamResponse
		var repErr error
		if minLSN > 0 {
			repResp, repErr = execCausalMGet(repPool)
		} else {
			repResp, repErr = g.execUpstreamRead(r, repPool, creds, func(wr io.Writer) error {
				return protocol.WriteCollectionItemGetManyCommand(wr, collection, keys)
			})
		}
		if !shouldFallbackReplicaReadToPrimary(repResp, repErr) {
			if repErr != nil {
				writeTransportErrHTTP(w, repErr)
				return
			}
			if repResp.Status != protocol.StatusOk {
				writeUpstreamStatusHTTP(w, repResp)
				return
			}
			w.Header().Set("X-LunaDB-Read-Source", "replica")
			writeMGetResp(repResp)
			return
		}
		if primEpID != "" {
			setMeteredEndpointID(w, primEpID)
		}
	}

	var resp UpstreamResponse
	var err error
	if minLSN > 0 {
		resp, err = execCausalMGet(primPool)
	} else {
		resp, err = g.execUpstreamRead(r, primPool, creds, func(wr io.Writer) error {
			return protocol.WriteCollectionItemGetManyCommand(wr, collection, keys)
		})
	}
	if err != nil {
		writeTransportErrHTTP(w, err)
		return
	}
	if preferRep {
		w.Header().Set("X-LunaDB-Read-Source", "primary")
	}
	if resp.Status != protocol.StatusOk {
		writeUpstreamStatusHTTP(w, resp)
		return
	}
	writeMGetResp(resp)
}

func (g *Gateway) handleCollectionMGet(w http.ResponseWriter, r *http.Request, colName string) {
	if r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
		return
	}
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	creds, err := parseAuthHeader(r)
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
		return
	}
	var body struct {
		Keys           []string `json:"keys" bson:"keys"`
		ReadPreference string   `json:"read_preference" bson:"read_preference"`
		MinLSN         uint64   `json:"min_lsn" bson:"min_lsn"`
	}
	if err := g.decodeBody(r, &body); err != nil {
		writeDecodeError(w, err, "invalid mget payload")
		return
	}
	preferRep, minLSN := extractCausalReadOptions(r, nil, body.ReadPreference, body.MinLSN)
	var repPool, primPool *UpstreamPool
	var primEpID string
	var ok bool
	if preferRep {
		repPool, _, primPool, primEpID, ok = g.acquireReadPools(w, r, true, minLSN)
	} else {
		primPool, ok = g.acquireUpstreamPool(w, r)
	}
	if !ok {
		return
	}
	g.executeMGetOverUpstream(w, r, repPool, primPool, primEpID, creds, colName, body.Keys, preferRep, minLSN)
}

// handleCollectionsREST handles:
//   - POST   /v1/collections/{collection}/mget
//   - POST   /v1/collections/{collection}/rollups
//   - GET    /v1/collections/{collection}/rollups
//   - DELETE /v1/collections/{collection}/rollups/{name}
//   - POST   /v1/collections/{collection}/rollups/{name}/query
//   - PATCH  /v1/collections/{collection}/documents/{key} (and .../documents when upsert=true)
func (g *Gateway) handleCollectionsREST(w http.ResponseWriter, r *http.Request) {
	escapedPath := r.URL.EscapedPath()
	if !strings.HasPrefix(escapedPath, "/v1/collections/") {
		writeErrorJSON(w, http.StatusNotFound, "ERR_NOT_FOUND", "expected PATCH /v1/collections/{collection}/documents/{key} or POST /v1/collections/{collection}/mget", false)
		return
	}
	rel := strings.TrimPrefix(escapedPath, "/v1/collections/")
	parts := strings.SplitN(rel, "/", 4)
	if len(parts) == 2 && parts[0] != "" && parts[1] == "mget" {
		colName, cErr := url.PathUnescape(parts[0])
		if cErr != nil || colName == "" {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid collection name in URL path", false)
			return
		}
		g.handleCollectionMGet(w, r, colName)
		return
	}
	if len(parts) >= 2 && parts[0] != "" && parts[1] == "rollups" {
		colName, cErr := url.PathUnescape(parts[0])
		if cErr != nil || colName == "" {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid collection name in URL path", false)
			return
		}
		g.handleCollectionRollupsREST(w, r, colName, parts[2:])
		return
	}
	if r.Method != http.MethodPatch {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "PATCH required", false)
		return
	}
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	creds, err := parseAuthHeader(r)
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
		return
	}

	// Expected path: /v1/collections/{collection}/documents/{key} or /v1/collections/{collection}/documents
	if len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] != "documents" {
		writeErrorJSON(w, http.StatusNotFound, "ERR_NOT_FOUND", "expected PATCH /v1/collections/{collection}/documents/{key} or POST /v1/collections/{collection}/mget", false)
		return
	}
	colName, cErr := url.PathUnescape(parts[0])
	if cErr != nil || colName == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid collection name in URL path", false)
		return
	}
	var docKey string
	if len(parts) == 3 && parts[2] != "" {
		var kErr error
		docKey, kErr = url.PathUnescape(parts[2])
		if kErr != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid document key in URL path", false)
			return
		}
	}

	var bodyMap map[string]any
	if err := g.decodeBody(r, &bodyMap); err != nil {
		writeDecodeError(w, err, "invalid PATCH payload")
		return
	}
	bodyMap = normalizeMap(bodyMap)

	var updateMap map[string]any
	var condMap map[string]any
	var upsert bool
	var returnDoc string

	if u, ok := bodyMap["update"].(map[string]any); ok {
		updateMap = u
		condMap, _ = bodyMap["condition"].(map[string]any)
		upsert, _ = bodyMap["upsert"].(bool)
		returnDoc, _ = bodyMap["return_document"].(string)
	} else {
		// Also accept direct operator document (e.g. {"$inc": {"likes": 1}}) as the body for ergonomic REST calls.
		updateMap = bodyMap
	}

	pool, ok := g.acquireUpstreamPool(w, r)
	if !ok {
		return
	}
	g.executeMutateOverUpstream(w, r, pool, creds, colName, docKey, updateMap, condMap, upsert, returnDoc)
}

func (g *Gateway) handleCollectionRollupsREST(w http.ResponseWriter, r *http.Request, colName string, tail []string) {
	if g.isClientAuthRateLimited(r) {
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, http.StatusTooManyRequests, protocol.ErrCodeRateLimited, "too many failed authentication attempts from client IP", true)
		return
	}
	creds, err := parseAuthHeader(r)
	if err != nil {
		if errors.Is(err, errRootForbiddenHTTP) {
			writeErrorJSON(w, http.StatusForbidden, "ERR_UNAUTHORIZED", err.Error(), false)
			return
		}
		writeErrorJSON(w, http.StatusUnauthorized, protocol.ErrCodeAuthInvalid, err.Error(), false)
		return
	}

	// POST /v1/collections/{col}/rollups | GET /v1/collections/{col}/rollups
	if len(tail) == 0 || (len(tail) == 1 && tail[0] == "") {
		pool, ok := g.acquireUpstreamPool(w, r)
		if !ok {
			return
		}
		switch r.Method {
		case http.MethodGet:
			resp, execErr := g.execUpstreamRead(r, pool, creds, func(wr io.Writer) error {
				return protocol.WriteRollupListCommand(wr, colName)
			})
			if execErr != nil {
				writeTransportErrHTTP(w, execErr)
				return
			}
			if resp.Status != protocol.StatusOk {
				writeUpstreamStatusHTTP(w, resp)
				return
			}
			var wire struct {
				Rollups []bson.M `bson:"rollups"`
			}
			if len(resp.Data) > 0 {
				_ = bson.Unmarshal(resp.Data, &wire)
			}
			if wire.Rollups == nil {
				wire.Rollups = []bson.M{}
			}
			writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "rollups": wire.Rollups})
		case http.MethodPost:
			var specMap map[string]any
			if dErr := g.decodeBody(r, &specMap); dErr != nil {
				writeDecodeError(w, dErr, "invalid rollup spec payload")
				return
			}
			specBytes, mErr := bson.Marshal(normalizeMap(specMap))
			if mErr != nil {
				writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", mErr.Error(), false)
				return
			}
			resp, execErr := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
				return protocol.WriteRollupCreateCommand(wr, colName, specBytes)
			})
			if execErr != nil {
				writeTransportErrHTTP(w, execErr)
				return
			}
			if resp.Status != protocol.StatusOk {
				writeUpstreamStatusHTTP(w, resp)
				return
			}
			var created bson.M
			if len(resp.Data) > 0 {
				_ = bson.Unmarshal(resp.Data, &created)
			}
			writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "rollup": created})
		default:
			writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "GET or POST required", false)
		}
		return
	}

	rollupName, nErr := url.PathUnescape(tail[0])
	if nErr != nil || rollupName == "" {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "invalid rollup name in URL path", false)
		return
	}

	// DELETE /v1/collections/{col}/rollups/{name}
	if len(tail) == 1 {
		if r.Method != http.MethodDelete {
			writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "DELETE required", false)
			return
		}
		pool, ok := g.acquireUpstreamPool(w, r)
		if !ok {
			return
		}
		resp, execErr := g.execUpstream(r, pool, creds, func(wr io.Writer) error {
			return protocol.WriteRollupDeleteCommand(wr, colName, rollupName)
		})
		if execErr != nil {
			writeTransportErrHTTP(w, execErr)
			return
		}
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true})
		return
	}

	// POST /v1/collections/{col}/rollups/{name}/query
	if len(tail) == 2 && tail[1] == "query" {
		if r.Method != http.MethodPost {
			writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "POST required", false)
			return
		}
		var qMap map[string]any
		if r.Body != nil && r.ContentLength != 0 {
			if dErr := g.decodeBody(r, &qMap); dErr != nil && !errors.Is(dErr, io.EOF) {
				writeDecodeError(w, dErr, "invalid rollup query payload")
				return
			}
		}
		qMap = normalizeMap(qMap)
		if qMap == nil {
			qMap = map[string]any{}
		}
		rpStr, _ := qMap["read_preference"].(string)
		preferRep, minLSN := extractCausalReadOptions(r, nil, rpStr, parseUint64Any(qMap["min_lsn"]))
		if minLSN > 0 {
			qMap["min_lsn"] = minLSN
		}
		qBytes, mErr := bson.Marshal(qMap)
		if mErr != nil {
			writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", mErr.Error(), false)
			return
		}
		repPool, _, primPool, primEpID, ok := g.acquireReadPools(w, r, preferRep, minLSN)
		if !ok {
			return
		}
		targetPool := primPool
		readSource := "primary"
		if preferRep && repPool != nil {
			targetPool = repPool
			readSource = "replica"
		}
		resp, execErr := targetPool.Exec(r.Context(), creds, func(wr io.Writer) error {
			return protocol.WriteRollupQueryCommand(wr, colName, rollupName, qBytes)
		})
		if targetPool == repPool && shouldFallbackReplicaReadToPrimary(resp, execErr) && primPool != nil {
			if primEpID != "" {
				setMeteredEndpointID(w, primEpID)
			}
			readSource = "primary"
			resp, execErr = primPool.Exec(r.Context(), creds, func(wr io.Writer) error {
				return protocol.WriteRollupQueryCommand(wr, colName, rollupName, qBytes)
			})
		}
		if execErr != nil {
			if errors.Is(execErr, ErrUpstreamAuthFailed) {
				g.recordClientAuthOutcome(r, true)
			}
			writeTransportErrHTTP(w, execErr)
			return
		}
		g.recordClientAuthOutcome(r, false)
		if resp.Status != protocol.StatusOk {
			writeUpstreamStatusHTTP(w, resp)
			return
		}
		if preferRep {
			w.Header().Set("X-LunaDB-Read-Source", readSource)
		}
		var env bson.M
		if len(resp.Data) > 0 {
			if uErr := bson.Unmarshal(resp.Data, &env); uErr != nil {
				writeErrorJSON(w, http.StatusBadGateway, "ERR_UPSTREAM_DECODE", "failed to decode rollup query response", false)
				return
			}
		}
		results := env["results"]
		if results == nil {
			results = []any{}
		}
		writeResponseEncoded(w, r, http.StatusOK, map[string]any{"ok": true, "results": results})
		return
	}

	writeErrorJSON(w, http.StatusNotFound, "ERR_NOT_FOUND", "unknown rollup route", false)
}
