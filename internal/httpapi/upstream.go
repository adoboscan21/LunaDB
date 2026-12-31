package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

var (
	// ErrPoolClosed is returned when an operation is attempted after UpstreamPool.Close().
	ErrPoolClosed = errors.New("httpapi: upstream pool is closed")
	// ErrUpstreamUnavailable indicates the upstream lunadb-server could not be reached.
	ErrUpstreamUnavailable = errors.New("httpapi: upstream server unavailable")
	// ErrUpstreamAuthFailed indicates upstream authentication was rejected.
	ErrUpstreamAuthFailed = errors.New("httpapi: upstream authentication failed")
	// ErrPoolAcquireTimeout indicates all upstream pool slots were busy until AcquireTimeout.
	ErrPoolAcquireTimeout = errors.New("httpapi: timed out waiting for upstream connection")
	// ErrEdgePoolBusy indicates all established upstream sockets are busy during dial backoff / bounded wait
	// and maps to HTTP 429 Too Many Requests with Retry-After: 1.
	ErrEdgePoolBusy = errors.New("httpapi: upstream edge pool busy, retry shortly")
)

const (
	defaultDialBackoff      = 1500 * time.Millisecond
	defaultBoundedWaitMax   = 500 * time.Millisecond
	healthHelloCacheTTL     = 1500 * time.Millisecond
	defaultWatchReadTimeout = 45 * time.Second
)

type poolWaiter struct {
	ch      chan struct{}
	authKey string
}

type healthHelloCall struct {
	done chan struct{}
	sh   *protocol.ServerHello
	err  error
}

// ComputeEdgePoolMax computes the per-tenant lunadb-api UpstreamPool cap from a plan's max_conns quota:
//   - maxConns <= 0   (fallback/standalone): 16
//   - maxConns <= 30  (Free, 25 conns):       8  (reserves 17 slots for L4, CDC, and agent)
//   - maxConns <= 250 (Pro, 200 conns):      32
//   - maxConns > 250  (Business, 1000 conns): 64
func ComputeEdgePoolMax(maxConns int) int {
	switch {
	case maxConns <= 0:
		return 16
	case maxConns <= 30:
		return 8
	case maxConns <= 250:
		return 32
	default:
		return 64
	}
}

// ComputeEdgePoolIdleTimeout returns the idle connection expiration for a tenant pool:
// 20s for small/Free pools (edgePoolMax <= 10) to release slots quickly for L4 & Scale-to-Zero,
// and 60s for Pro/Business pools.
func ComputeEdgePoolIdleTimeout(edgePoolMax int) time.Duration {
	if edgePoolMax > 0 && edgePoolMax <= 10 {
		return 20 * time.Second
	}
	return 60 * time.Second
}

// UpstreamConfig configures the persistent TLS 1.2+ TCP connection pool to lunadb-server.
type UpstreamConfig struct {
	Host               string
	Port               int
	Addr               string // Optional full "host:port" override; if empty, JoinHostPort(Host, Port) is used.
	CACertPath         string
	CACertPEM          []byte
	ServerName         string
	InsecureSkipVerify bool
	TLSConfig          *tls.Config
	MeshSNI            string      // Optional outer :15877 Mesh mTLS SNI ("ep_<id>.mesh.internal")
	MeshTLSConfig      *tls.Config // Optional outer :15877 Mesh mTLS client config
	PoolSize           int
	DialTimeout        time.Duration
	RequestTimeout     time.Duration
	AcquireTimeout     time.Duration
	IdleTimeout        time.Duration
	DialBackoff        time.Duration
	BoundedWaitMax     time.Duration
}

func (c *UpstreamConfig) normalize() error {
	if strings.TrimSpace(c.Addr) == "" {
		host := strings.TrimSpace(c.Host)
		if host == "" {
			host = "127.0.0.1"
		}
		port := c.Port
		if port <= 0 {
			port = 5876
		}
		c.Addr = net.JoinHostPort(host, strconv.Itoa(port))
	}
	if c.PoolSize <= 0 {
		c.PoolSize = ComputeEdgePoolMax(0)
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 10 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 30 * time.Second
	}
	if c.AcquireTimeout <= 0 {
		c.AcquireTimeout = 10 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = ComputeEdgePoolIdleTimeout(c.PoolSize)
	}
	if c.DialBackoff <= 0 {
		c.DialBackoff = defaultDialBackoff
	}
	if c.BoundedWaitMax <= 0 {
		c.BoundedWaitMax = defaultBoundedWaitMax
	}
	return nil
}

type authKind uint8

const (
	authBearer authKind = iota + 1
	authBasic
)

// AuthCreds identifies a caller's authentication credentials forwarded to lunadb-server.
type AuthCreds struct {
	kind     authKind
	token    string
	username string
	password string
	key      string
}

func newBearerCreds(token string) AuthCreds {
	h := sha256.Sum256([]byte("bearer:" + token))
	return AuthCreds{
		kind:  authBearer,
		token: token,
		key:   hex.EncodeToString(h[:]),
	}
}

func newBasicCreds(username, password string) AuthCreds {
	h := sha256.Sum256([]byte("basic:" + username + "\x00" + password))
	return AuthCreds{
		kind:     authBasic,
		username: username,
		password: password,
		key:      hex.EncodeToString(h[:]),
	}
}

// UpstreamResponse carries a decoded binary protocol response from lunadb-server.
type UpstreamResponse struct {
	Status     protocol.ResponseStatus
	Message    string
	Data       []byte
	Structured *protocol.StructuredError
}

// UpstreamProtocolError preserves structured v2/v2.1 upstream rejections (e.g. ERR_TENANT_SUSPENDED,
// ERR_RATE_LIMITED, ERR_FENCED_PRIMARY) encountered during connection auth or token issuance.
type UpstreamProtocolError struct {
	Response UpstreamResponse
}

func (e *UpstreamProtocolError) Error() string {
	if e == nil {
		return ""
	}
	if e.Response.Structured != nil && e.Response.Structured.Message != "" {
		return e.Response.Structured.Message
	}
	if e.Response.Message != "" {
		return e.Response.Message
	}
	return fmt.Sprintf("upstream protocol error (%v)", e.Response.Status)
}

type upstreamConn struct {
	conn     net.Conn
	authKey  string
	hello    *protocol.ServerHello
	lastUsed time.Time
	closed   bool
}

func (uc *upstreamConn) close() {
	if uc == nil || uc.closed {
		return
	}
	uc.closed = true
	if uc.conn != nil {
		_ = uc.conn.Close()
	}
}

// UpstreamPool manages persistent, authenticated TLS 1.2+ TCP connections to lunadb-server
// keyed by hashed caller credentials with dynamic per-plan sizing, bounded dial-backoff wait,
// active idle connection reaping, LRU eviction, and strict context cancellation.
type UpstreamPool struct {
	cfg           UpstreamConfig
	tlsConfig     *tls.Config
	meshTLSConfig *tls.Config
	baseCtx       context.Context
	baseCancel    context.CancelFunc
	reapResetCh   chan struct{}
	wg            sync.WaitGroup

	mu               sync.Mutex
	closed           bool
	maxPoolSize      int
	idleTimeout      time.Duration
	establishedConns int
	dialingConns     int
	activeWatchConns int
	dialBackoffUntil time.Time
	lastDialErr      error
	idle             []*upstreamConn
	waiters          []poolWaiter

	healthMu       sync.Mutex
	healthCached   *protocol.ServerHello
	healthCachedAt time.Time
	healthInFlight *healthHelloCall
}

// NewUpstreamPool constructs a validated TLS 1.2+ connection pool to lunadb-server.
func NewUpstreamPool(cfg UpstreamConfig) (*UpstreamPool, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	tlsCfg, err := buildUpstreamTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	var meshTLSCfg *tls.Config
	if cfg.MeshTLSConfig != nil {
		meshTLSCfg = cfg.MeshTLSConfig.Clone()
		if meshTLSCfg.MinVersion < tls.VersionTLS12 {
			meshTLSCfg.MinVersion = tls.VersionTLS12
		}
		if strings.TrimSpace(cfg.MeshSNI) != "" {
			meshTLSCfg.ServerName = strings.TrimSpace(cfg.MeshSNI)
		}
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	p := &UpstreamPool{
		cfg:           cfg,
		tlsConfig:     tlsCfg,
		meshTLSConfig: meshTLSCfg,
		baseCtx:       baseCtx,
		baseCancel:    baseCancel,
		reapResetCh:   make(chan struct{}, 1),
		maxPoolSize:   cfg.PoolSize,
		idleTimeout:   cfg.IdleTimeout,
		idle:          make([]*upstreamConn, 0, cfg.PoolSize),
	}
	p.wg.Add(1)
	go p.reapIdleLoop()
	return p, nil
}

func buildUpstreamTLSConfig(cfg UpstreamConfig) (*tls.Config, error) {
	host, _, splitErr := net.SplitHostPort(cfg.Addr)
	if splitErr != nil {
		host = cfg.Host
	}
	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" {
		serverName = host
	}

	var tlsCfg *tls.Config
	if cfg.TLSConfig != nil {
		tlsCfg = cfg.TLSConfig.Clone()
	} else {
		tlsCfg = &tls.Config{}
	}
	if tlsCfg.MinVersion < tls.VersionTLS12 {
		tlsCfg.MinVersion = tls.VersionTLS12
	}
	if tlsCfg.ServerName == "" && serverName != "" {
		tlsCfg.ServerName = serverName
	}
	if cfg.InsecureSkipVerify {
		tlsCfg.InsecureSkipVerify = true
	}

	var pemBytes []byte
	if len(cfg.CACertPEM) > 0 {
		pemBytes = cfg.CACertPEM
	} else if strings.TrimSpace(cfg.CACertPath) != "" && !tlsCfg.InsecureSkipVerify {
		b, err := os.ReadFile(cfg.CACertPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read upstream CA certificate '%s': %w", cfg.CACertPath, err)
		}
		pemBytes = b
	}
	if len(pemBytes) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("failed to parse upstream CA PEM certificate")
		}
		tlsCfg.RootCAs = pool
	}
	return tlsCfg, nil
}

// PoolStats returns (totalOpenOrDialing, idleCount) for diagnostics and tests.
func (p *UpstreamPool) PoolStats() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.establishedConns + p.dialingConns, len(p.idle)
}

// ActiveStats returns (establishedConns, dialingConns, idleCount) for diagnostics and tests.
func (p *UpstreamPool) ActiveStats() (established, dialing, idle int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.establishedConns, p.dialingConns, len(p.idle)
}

// MaxPoolSize returns the currently active dynamic connection ceiling.
func (p *UpstreamPool) MaxPoolSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxPoolSize
}

// IdleTimeout returns the currently active idle connection timeout.
func (p *UpstreamPool) IdleTimeout() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idleTimeout
}

// Resize dynamically updates the pool's maximum connection cap and idle timeout without dropping in-flight requests.
// If maxSize decreases, excess idle sockets are closed immediately and in-flight excess sockets are closed on release.
func (p *UpstreamPool) Resize(maxSize int, idleTimeout time.Duration) {
	if p == nil {
		return
	}
	if maxSize <= 0 {
		maxSize = ComputeEdgePoolMax(0)
	}
	if idleTimeout <= 0 {
		idleTimeout = ComputeEdgePoolIdleTimeout(maxSize)
	}

	var toClose []*upstreamConn
	resetReaper := false

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	oldMax := p.maxPoolSize
	p.maxPoolSize = maxSize
	if p.idleTimeout != idleTimeout {
		p.idleTimeout = idleTimeout
		resetReaper = true
	}

	// Trim excess idle connections immediately (oldest first).
	for p.establishedConns > p.maxPoolSize && len(p.idle) > 0 {
		evicted := p.idle[0]
		copy(p.idle, p.idle[1:])
		p.idle[len(p.idle)-1] = nil
		p.idle = p.idle[:len(p.idle)-1]
		p.establishedConns--
		toClose = append(toClose, evicted)
	}
	if p.establishedConns == 0 && p.dialingConns == 0 {
		p.dialBackoffUntil = time.Time{}
	}
	if maxSize > oldMax {
		for i := 0; i < maxSize-oldMax; i++ {
			p.notifyOneWaiterLocked()
		}
	}
	p.mu.Unlock()

	for _, uc := range toClose {
		uc.close()
	}
	if resetReaper {
		select {
		case p.reapResetCh <- struct{}{}:
		default:
		}
	}
}

func computeReapInterval(idleTimeout time.Duration) time.Duration {
	interval := idleTimeout / 2
	if interval > 5*time.Second {
		interval = 5 * time.Second
	}
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	return interval
}

func (p *UpstreamPool) reapIdleLoop() {
	defer p.wg.Done()
	p.mu.Lock()
	interval := computeReapInterval(p.idleTimeout)
	p.mu.Unlock()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.baseCtx.Done():
			return
		case <-p.reapResetCh:
			p.mu.Lock()
			newInterval := computeReapInterval(p.idleTimeout)
			p.mu.Unlock()
			if newInterval != interval {
				interval = newInterval
				ticker.Reset(interval)
			}
			p.ReapIdle(time.Now())
		case now := <-ticker.C:
			p.ReapIdle(now)
		}
	}
}

// ReapIdle closes all idle connections that have been unused for at least IdleTimeout,
// allowing inactive tenant pools to shrink cleanly back to 0 active sockets.
func (p *UpstreamPool) ReapIdle(now time.Time) int {
	if p == nil {
		return 0
	}
	var staleToClose []*upstreamConn

	p.mu.Lock()
	if p.closed || len(p.idle) == 0 {
		p.mu.Unlock()
		return 0
	}
	writeIdx := 0
	for _, uc := range p.idle {
		if now.Sub(uc.lastUsed) >= p.idleTimeout {
			staleToClose = append(staleToClose, uc)
			p.establishedConns--
			continue
		}
		p.idle[writeIdx] = uc
		writeIdx++
	}
	for i := writeIdx; i < len(p.idle); i++ {
		p.idle[i] = nil
	}
	p.idle = p.idle[:writeIdx]
	if p.establishedConns == 0 && p.dialingConns == 0 {
		p.dialBackoffUntil = time.Time{}
	}
	if len(staleToClose) > 0 {
		for range staleToClose {
			p.notifyOneWaiterLocked()
		}
	}
	p.mu.Unlock()

	for _, uc := range staleToClose {
		uc.close()
	}
	return len(staleToClose)
}

// Close terminates all idle connections, interrupts in-flight dials, stops the idle reaper, and wakes any waiters.
func (p *UpstreamPool) Close() error {
	p.baseCancel()

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.wg.Wait()
		return nil
	}
	p.closed = true
	toClose := p.idle
	p.idle = nil
	p.establishedConns -= len(toClose)
	waiters := p.waiters
	p.waiters = nil
	p.mu.Unlock()

	for _, uc := range toClose {
		uc.close()
	}
	for _, w := range waiters {
		close(w.ch)
	}
	p.wg.Wait()
	return nil
}

func (p *UpstreamPool) notifyOneWaiterLocked() {
	if len(p.waiters) == 0 {
		return
	}
	ch := p.waiters[0].ch
	copy(p.waiters, p.waiters[1:])
	p.waiters[len(p.waiters)-1] = poolWaiter{}
	p.waiters = p.waiters[:len(p.waiters)-1]
	close(ch)
}

func (p *UpstreamPool) notifyWaiterForAuthLocked(authKey string) {
	if len(p.waiters) == 0 {
		return
	}
	idx := 0
	for i, w := range p.waiters {
		if w.authKey == authKey {
			idx = i
			break
		}
	}
	ch := p.waiters[idx].ch
	copy(p.waiters[idx:], p.waiters[idx+1:])
	p.waiters[len(p.waiters)-1] = poolWaiter{}
	p.waiters = p.waiters[:len(p.waiters)-1]
	close(ch)
}

func (p *UpstreamPool) broadcastWaitersLocked() {
	if len(p.waiters) == 0 {
		return
	}
	waiters := p.waiters
	p.waiters = nil
	for _, w := range waiters {
		close(w.ch)
	}
}

func (p *UpstreamPool) dialRawAndHello(ctx context.Context) (net.Conn, *protocol.ServerHello, error) {
	dialCtx, cancel := context.WithTimeout(ctx, p.cfg.DialTimeout)
	defer cancel()

	// Also abort immediately if pool is closed.
	stopBase := context.AfterFunc(p.baseCtx, cancel)
	defer stopBase()

	dialer := &net.Dialer{Timeout: p.cfg.DialTimeout}
	rawConn, err := dialer.DialContext(dialCtx, "tcp", p.cfg.Addr)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrUpstreamUnavailable, err)
	}
	if tcpConn, ok := rawConn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
	}

	var transportConn net.Conn = rawConn
	if p.meshTLSConfig != nil {
		meshConn := tls.Client(rawConn, p.meshTLSConfig.Clone())
		if err := meshConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			return nil, nil, fmt.Errorf("%w: mesh :15877 mTLS handshake failed: %v", ErrUpstreamUnavailable, err)
		}
		transportConn = meshConn
	}

	tlsConn := tls.Client(transportConn, p.tlsConfig.Clone())
	if err := tlsConn.HandshakeContext(dialCtx); err != nil {
		_ = transportConn.Close()
		return nil, nil, fmt.Errorf("%w: TLS handshake failed: %v", ErrUpstreamUnavailable, err)
	}

	// Negotiate mandatory Protocol v3 via CmdHello so structured_errors and server metadata are active.
	helloPayload, err := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 3,
		ClientName:      "lunadb-api",
		ClientVersion:   "3.3.0",
		Capabilities:    protocol.ServerCapabilitiesV3,
	})
	if err != nil {
		_ = tlsConn.Close()
		return nil, nil, err
	}

	resp, rtErr := p.roundTripRaw(dialCtx, tlsConn, func(w io.Writer) error {
		return protocol.WriteHelloCommand(w, helloPayload)
	})
	if rtErr != nil {
		_ = tlsConn.Close()
		return nil, nil, fmt.Errorf("%w: HELLO failed: %v", ErrUpstreamUnavailable, rtErr)
	}
	if resp.Status != protocol.StatusOk {
		_ = tlsConn.Close()
		if resp.Structured != nil && resp.Structured.Code != "" {
			return nil, nil, &UpstreamProtocolError{Response: resp}
		}
		return nil, nil, fmt.Errorf("%w: HELLO rejected (%v): %s", ErrUpstreamUnavailable, resp.Status, resp.Message)
	}
	var sh protocol.ServerHello
	if len(resp.Data) > 0 {
		_ = bson.Unmarshal(resp.Data, &sh)
	}
	return tlsConn, &sh, nil
}

func (p *UpstreamPool) dialAndAuth(ctx context.Context, cred AuthCreds) (*upstreamConn, error) {
	conn, sh, err := p.dialRawAndHello(ctx)
	if err != nil {
		return nil, err
	}

	authCtx, cancel := context.WithTimeout(ctx, p.cfg.DialTimeout)
	defer cancel()

	var resp UpstreamResponse
	var rtErr error
	switch cred.kind {
	case authBearer:
		resp, rtErr = p.roundTripRaw(authCtx, conn, func(w io.Writer) error {
			return protocol.WriteAuthTokenCommand(w, cred.token)
		})
	case authBasic:
		resp, rtErr = p.roundTripRaw(authCtx, conn, func(w io.Writer) error {
			return protocol.WriteAuthenticateCommand(w, cred.username, cred.password)
		})
	default:
		_ = conn.Close()
		return nil, fmt.Errorf("%w: unsupported credential type", ErrUpstreamAuthFailed)
	}

	if rtErr != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("%w: %v", ErrUpstreamUnavailable, rtErr)
	}
	if resp.Status != protocol.StatusOk {
		_ = conn.Close()
		if resp.Structured != nil && resp.Structured.Code != "" && resp.Structured.Code != protocol.ErrCodeAuthInvalid {
			return nil, &UpstreamProtocolError{Response: resp}
		}
		msg := resp.Message
		if msg == "" {
			msg = "authentication rejected by upstream server"
		}
		return nil, fmt.Errorf("%w: %s", ErrUpstreamAuthFailed, msg)
	}

	return &upstreamConn{
		conn:     conn,
		authKey:  cred.key,
		hello:    sh,
		lastUsed: time.Now(),
	}, nil
}

func isTransientDialError(err error) bool {
	if err == nil {
		return false
	}
	var protoErr *UpstreamProtocolError
	if errors.As(err, &protoErr) {
		return false
	}
	if errors.Is(err, ErrUpstreamAuthFailed) ||
		errors.Is(err, ErrPoolClosed) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, ErrUpstreamUnavailable)
}

func (p *UpstreamPool) acquire(ctx context.Context, cred AuthCreds) (*upstreamConn, bool, error) {
	acqDeadline := time.Now().Add(p.cfg.AcquireTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(acqDeadline) {
		acqDeadline = dl
	}

	var boundedDeadline time.Time
	var hadDialFailure bool
	var lastLocalDialErr error

	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, false, ErrPoolClosed
		}

		// 1. Prune stale idle connections (forward compaction -> safe in-place) and pop newest matching session (LIFO).
		now := time.Now()
		var staleToClose []*upstreamConn
		writeIdx := 0
		for _, uc := range p.idle {
			if now.Sub(uc.lastUsed) >= p.idleTimeout {
				staleToClose = append(staleToClose, uc)
				p.establishedConns--
				continue
			}
			p.idle[writeIdx] = uc
			writeIdx++
		}
		for i := writeIdx; i < len(p.idle); i++ {
			p.idle[i] = nil
		}
		p.idle = p.idle[:writeIdx]
		if p.establishedConns == 0 && p.dialingConns == 0 {
			p.dialBackoffUntil = time.Time{}
		}

		var matched *upstreamConn
		for i := len(p.idle) - 1; i >= 0; i-- {
			if p.idle[i].authKey == cred.key {
				matched = p.idle[i]
				copy(p.idle[i:], p.idle[i+1:])
				p.idle[len(p.idle)-1] = nil
				p.idle = p.idle[:len(p.idle)-1]
				break
			}
		}

		if matched != nil {
			p.mu.Unlock()
			for _, sc := range staleToClose {
				sc.close()
			}
			return matched, true, nil
		}

		// If our previous dial failed and ALL active/dialing sockets have now vanished, fail fast with 503.
		if hadDialFailure && p.establishedConns == 0 && p.dialingConns == 0 {
			errOut := lastLocalDialErr
			if errOut == nil {
				errOut = p.lastDialErr
			}
			if errOut == nil {
				errOut = ErrUpstreamUnavailable
			}
			p.mu.Unlock()
			for _, sc := range staleToClose {
				sc.close()
			}
			return nil, false, errOut
		}

		totalSlots := p.establishedConns + p.dialingConns
		backoffActive := now.Before(p.dialBackoffUntil) && (p.establishedConns > 0 || p.dialingConns > 0)

		// 2. Room for a new connection (and not in dial backoff) -> reserve a dialing slot and dial outside lock.
		if !backoffActive && !hadDialFailure && totalSlots < p.maxPoolSize {
			p.dialingConns++
			p.mu.Unlock()
			for _, sc := range staleToClose {
				sc.close()
			}
			uc, err := p.dialAndAuth(ctx, cred)
			if err != nil {
				p.mu.Lock()
				p.dialingConns--
				if p.closed {
					p.mu.Unlock()
					return nil, false, ErrPoolClosed
				}
				if !isTransientDialError(err) {
					if p.establishedConns == 0 && p.dialingConns == 0 {
						p.dialBackoffUntil = time.Time{}
					}
					p.notifyOneWaiterLocked()
					p.mu.Unlock()
					return nil, false, err
				}
				p.lastDialErr = err
				if p.establishedConns > 0 || p.dialingConns > 0 {
					// Upstream hit max_conns (or transient dial rejection) while usable sockets exist:
					// activate dial backoff and wait bounded for an open socket instead of returning 503.
					p.dialBackoffUntil = time.Now().Add(p.cfg.DialBackoff)
					p.mu.Unlock()
					hadDialFailure = true
					lastLocalDialErr = err
					if boundedDeadline.IsZero() {
						bd := time.Now().Add(p.cfg.BoundedWaitMax)
						if acqDeadline.Before(bd) {
							bd = acqDeadline
						}
						boundedDeadline = bd
					}
					continue
				}
				// Zero active and zero dialing sockets remain -> upstream is genuinely unreachable (503).
				p.dialBackoffUntil = time.Time{}
				p.broadcastWaitersLocked()
				p.mu.Unlock()
				return nil, false, err
			}
			p.mu.Lock()
			p.dialingConns--
			if p.closed {
				p.mu.Unlock()
				uc.close()
				return nil, false, ErrPoolClosed
			}
			p.establishedConns++
			p.dialBackoffUntil = time.Time{}
			p.lastDialErr = nil
			p.mu.Unlock()
			return uc, false, nil
		}

		// 3. Pool full (not in backoff), but another identity has an idle socket -> LRU evict oldest idle socket and dial.
		if !backoffActive && !hadDialFailure && len(p.idle) > 0 {
			evicted := p.idle[0]
			copy(p.idle, p.idle[1:])
			p.idle[len(p.idle)-1] = nil
			p.idle = p.idle[:len(p.idle)-1]
			p.establishedConns--
			p.dialingConns++
			p.mu.Unlock()

			evicted.close()
			for _, sc := range staleToClose {
				sc.close()
			}
			uc, err := p.dialAndAuth(ctx, cred)
			if err != nil {
				p.mu.Lock()
				p.dialingConns--
				if p.closed {
					p.mu.Unlock()
					return nil, false, ErrPoolClosed
				}
				if !isTransientDialError(err) {
					if p.establishedConns == 0 && p.dialingConns == 0 {
						p.dialBackoffUntil = time.Time{}
					}
					p.notifyOneWaiterLocked()
					p.mu.Unlock()
					return nil, false, err
				}
				p.lastDialErr = err
				if p.establishedConns > 0 || p.dialingConns > 0 {
					p.dialBackoffUntil = time.Now().Add(p.cfg.DialBackoff)
					p.mu.Unlock()
					hadDialFailure = true
					lastLocalDialErr = err
					if boundedDeadline.IsZero() {
						bd := time.Now().Add(p.cfg.BoundedWaitMax)
						if acqDeadline.Before(bd) {
							bd = acqDeadline
						}
						boundedDeadline = bd
					}
					continue
				}
				p.dialBackoffUntil = time.Time{}
				p.broadcastWaitersLocked()
				p.mu.Unlock()
				return nil, false, err
			}
			p.mu.Lock()
			p.dialingConns--
			if p.closed {
				p.mu.Unlock()
				uc.close()
				return nil, false, ErrPoolClosed
			}
			p.establishedConns++
			p.dialBackoffUntil = time.Time{}
			p.lastDialErr = nil
			p.mu.Unlock()
			return uc, false, nil
		}

		// 4. All usable slots are busy (either at maxPoolSize or during dial backoff) -> wait until release or deadline.
		useBoundedWait := backoffActive || hadDialFailure
		waitDeadline := acqDeadline
		if useBoundedWait {
			if boundedDeadline.IsZero() {
				bd := now.Add(p.cfg.BoundedWaitMax)
				if acqDeadline.Before(bd) {
					bd = acqDeadline
				}
				boundedDeadline = bd
			}
			waitDeadline = boundedDeadline
		}

		waitCh := make(chan struct{})
		p.waiters = append(p.waiters, poolWaiter{ch: waitCh, authKey: cred.key})
		p.mu.Unlock()

		for _, sc := range staleToClose {
			sc.close()
		}

		resolveWaitTimeout := func() error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !useBoundedWait {
				return ErrPoolAcquireTimeout
			}
			p.mu.Lock()
			est := p.establishedConns
			dialing := p.dialingConns
			prevErr := p.lastDialErr
			p.mu.Unlock()
			if est > 0 {
				return ErrEdgePoolBusy
			}
			if dialing == 0 {
				if lastLocalDialErr != nil {
					return lastLocalDialErr
				}
				if prevErr != nil {
					return prevErr
				}
				return ErrUpstreamUnavailable
			}
			return ErrEdgePoolBusy
		}

		remaining := time.Until(waitDeadline)
		if remaining <= 0 {
			p.removeWaiter(waitCh)
			return nil, false, resolveWaitTimeout()
		}

		timer := time.NewTimer(remaining)
		select {
		case <-waitCh:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			p.removeWaiter(waitCh)
			return nil, false, ctx.Err()
		case <-p.baseCtx.Done():
			timer.Stop()
			p.removeWaiter(waitCh)
			return nil, false, ErrPoolClosed
		case <-timer.C:
			p.removeWaiter(waitCh)
			return nil, false, resolveWaitTimeout()
		}
	}
}

func (p *UpstreamPool) removeWaiter(target chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, w := range p.waiters {
		if w.ch == target {
			copy(p.waiters[i:], p.waiters[i+1:])
			p.waiters[len(p.waiters)-1] = poolWaiter{}
			p.waiters = p.waiters[:len(p.waiters)-1]
			return
		}
	}
}

func (p *UpstreamPool) release(uc *upstreamConn, healthy bool) {
	if uc == nil {
		return
	}
	now := time.Now()
	p.mu.Lock()
	if p.closed || !healthy || uc.closed || p.establishedConns > p.maxPoolSize {
		p.establishedConns--
		if p.establishedConns == 0 && p.dialingConns == 0 {
			p.dialBackoffUntil = time.Time{}
			p.broadcastWaitersLocked()
		} else if now.Before(p.dialBackoffUntil) {
			p.broadcastWaitersLocked()
		} else if p.establishedConns+p.dialingConns < p.maxPoolSize {
			p.notifyOneWaiterLocked()
		}
		p.mu.Unlock()
		uc.close()
		return
	}
	uc.lastUsed = now
	p.idle = append(p.idle, uc)
	if now.Before(p.dialBackoffUntil) {
		p.broadcastWaitersLocked()
	} else {
		p.notifyWaiterForAuthLocked(uc.authKey)
	}
	p.mu.Unlock()
}

func (p *UpstreamPool) roundTripRaw(ctx context.Context, conn net.Conn, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return UpstreamResponse{}, err
	}

	reqDeadline := time.Now().Add(p.cfg.RequestTimeout)
	usedCtxDeadline := false
	if dl, ok := ctx.Deadline(); ok && dl.Before(reqDeadline) {
		reqDeadline = dl
		usedCtxDeadline = true
	}

	var dlMu sync.Mutex
	ctxCancelled := false
	afterDone := make(chan struct{})

	stopAfter := context.AfterFunc(ctx, func() {
		defer close(afterDone)
		dlMu.Lock()
		ctxCancelled = true
		_ = conn.SetDeadline(time.Unix(1, 0))
		dlMu.Unlock()
	})
	cleanupAfter := func() bool {
		if !stopAfter() {
			<-afterDone
		}
		dlMu.Lock()
		cancelled := ctxCancelled
		dlMu.Unlock()
		return cancelled
	}

	setDeadline := func(t time.Time) error {
		dlMu.Lock()
		defer dlMu.Unlock()
		if ctxCancelled {
			return ctx.Err()
		}
		return conn.SetDeadline(t)
	}

	if err := setDeadline(reqDeadline); err != nil {
		cleanupAfter()
		return UpstreamResponse{}, err
	}
	if err := writeFn(conn); err != nil {
		cleanupAfter()
		if ctx.Err() != nil {
			return UpstreamResponse{}, ctx.Err()
		}
		if usedCtxDeadline && errors.Is(err, os.ErrDeadlineExceeded) {
			return UpstreamResponse{}, context.DeadlineExceeded
		}
		return UpstreamResponse{}, err
	}

	status, msg, data, err := protocol.ReadResponse(conn)
	wasCancelled := cleanupAfter()
	if err != nil {
		if ctx.Err() != nil {
			return UpstreamResponse{}, ctx.Err()
		}
		if usedCtxDeadline && errors.Is(err, os.ErrDeadlineExceeded) {
			return UpstreamResponse{}, context.DeadlineExceeded
		}
		return UpstreamResponse{}, err
	}
	if wasCancelled {
		return UpstreamResponse{}, ctx.Err()
	}

	// Safe to clear deadline now because AfterFunc is fully stopped/drained.
	_ = conn.SetDeadline(time.Time{})

	resp := UpstreamResponse{
		Status:  status,
		Message: msg,
		Data:    data,
	}
	if status != protocol.StatusOk && len(data) > 0 {
		var se protocol.StructuredError
		if uErr := bson.Unmarshal(data, &se); uErr == nil && se.Code != "" {
			resp.Structured = &se
		}
	}
	return resp, nil
}

func serverWillCloseConn(resp UpstreamResponse) bool {
	if resp.Status == protocol.StatusBadCommand {
		return true
	}
	if resp.Structured != nil && resp.Structured.Code == protocol.ErrCodeTenantSuspended {
		return true
	}
	if resp.Status == protocol.StatusUnauthorized {
		low := strings.ToLower(resp.Message)
		if strings.Contains(low, "session invalidated") || strings.Contains(low, "must authenticate") || strings.Contains(low, "please authenticate") {
			return true
		}
	}
	return false
}

// HealthHello probes lunadb-server via pre-auth CmdHello and returns live server metadata.
// Concurrent calls are coalesced (singleflight) and successful responses are cached briefly (1.5s)
// so unauthenticated GET /v1/health floods cannot exhaust upstream TCP/TLS sockets.
func (p *UpstreamPool) HealthHello(ctx context.Context) (*protocol.ServerHello, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, ErrPoolClosed
	}

	p.healthMu.Lock()
	if p.healthCached != nil && time.Since(p.healthCachedAt) < healthHelloCacheTTL {
		cp := *p.healthCached
		p.healthMu.Unlock()
		return &cp, nil
	}
	if call := p.healthInFlight; call != nil {
		p.healthMu.Unlock()
		select {
		case <-call.done:
			if call.err != nil {
				return nil, call.err
			}
			cp := *call.sh
			return &cp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.baseCtx.Done():
			return nil, ErrPoolClosed
		}
	}
	call := &healthHelloCall{done: make(chan struct{})}
	p.healthInFlight = call
	p.healthMu.Unlock()

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.healthMu.Lock()
		call.err = ErrPoolClosed
		if p.healthInFlight == call {
			p.healthInFlight = nil
		}
		close(call.done)
		p.healthMu.Unlock()
		return nil, ErrPoolClosed
	}
	p.wg.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.wg.Done()
		probeCtx, cancel := context.WithTimeout(p.baseCtx, p.cfg.DialTimeout)
		defer cancel()
		conn, sh, err := p.dialRawAndHello(probeCtx)
		if err == nil && conn != nil {
			_ = conn.Close()
		}
		call.sh = sh
		call.err = err

		p.healthMu.Lock()
		if err == nil && sh != nil {
			cp := *sh
			p.healthCached = &cp
			p.healthCachedAt = time.Now()
		}
		if p.healthInFlight == call {
			p.healthInFlight = nil
		}
		close(call.done)
		p.healthMu.Unlock()
	}()

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		cp := *call.sh
		return &cp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.baseCtx.Done():
		return nil, ErrPoolClosed
	}
}

func isStaleConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset")
}

// Exec borrows an authenticated persistent connection matching cred, executes writeFn,
// and returns the decoded response. Connections are never retried after bytes are written.
func (p *UpstreamPool) Exec(ctx context.Context, cred AuthCreds, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	uc, _, err := p.acquire(ctx, cred)
	if err != nil {
		return UpstreamResponse{}, err
	}
	resp, rtErr := p.roundTripRaw(ctx, uc.conn, writeFn)
	if rtErr != nil {
		p.release(uc, false)
		return UpstreamResponse{}, rtErr
	}
	healthy := !serverWillCloseConn(resp)
	p.release(uc, healthy)
	return resp, nil
}

// ExecRead executes an idempotent read command and transparently retries ONCE on a fresh
// connection if a reused idle pooled socket was closed server-side (e.g. /admin/suspend -> /admin/resume).
func (p *UpstreamPool) ExecRead(ctx context.Context, cred AuthCreds, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	uc, reused, err := p.acquire(ctx, cred)
	if err != nil {
		return UpstreamResponse{}, err
	}
	resp, rtErr := p.roundTripRaw(ctx, uc.conn, writeFn)
	if rtErr != nil {
		p.release(uc, false)
		if reused && (ctx == nil || ctx.Err() == nil) && isStaleConnErr(rtErr) {
			uc2, _, err2 := p.acquire(ctx, cred)
			if err2 != nil {
				return UpstreamResponse{}, err2
			}
			resp2, rtErr2 := p.roundTripRaw(ctx, uc2.conn, writeFn)
			if rtErr2 != nil {
				p.release(uc2, false)
				return UpstreamResponse{}, rtErr2
			}
			p.release(uc2, !serverWillCloseConn(resp2))
			return resp2, nil
		}
		return UpstreamResponse{}, rtErr
	}
	p.release(uc, !serverWillCloseConn(resp))
	return resp, nil
}

// IssueToken authenticates with username/password against lunadb-server and invokes CmdTokenIssue.
func (p *UpstreamPool) IssueToken(ctx context.Context, username, password string, ttlSeconds uint32) (token string, user string, expiresAt time.Time, err error) {
	cred := newBasicCreds(username, password)
	resp, err := p.Exec(ctx, cred, func(w io.Writer) error {
		return protocol.WriteTokenIssueCommand(w, ttlSeconds)
	})
	if err != nil {
		return "", "", time.Time{}, err
	}
	if resp.Status != protocol.StatusOk {
		if resp.Structured != nil && resp.Structured.Code != "" && resp.Structured.Code != protocol.ErrCodeAuthInvalid {
			return "", "", time.Time{}, &UpstreamProtocolError{Response: resp}
		}
		if resp.Status == protocol.StatusUnauthorized {
			return "", "", time.Time{}, fmt.Errorf("%w: %s", ErrUpstreamAuthFailed, resp.Message)
		}
		return "", "", time.Time{}, &UpstreamProtocolError{Response: resp}
	}
	var out struct {
		Token     string    `bson:"token"`
		Username  string    `bson:"username"`
		ExpiresAt time.Time `bson:"expires_at"`
	}
	if uErr := bson.Unmarshal(resp.Data, &out); uErr != nil {
		return "", "", time.Time{}, fmt.Errorf("failed to decode token response: %w", uErr)
	}
	return out.Token, out.Username, out.ExpiresAt.UTC(), nil
}

const maxGatewayWatchStreamsPerPool = 256

// DedicatedWatchConn wraps a non-pooled TLS connection upgraded to CmdWatch (39) so long-lived
// SSE/NDJSON Change Streams never starve UpstreamPool's short-request PoolSize.
type DedicatedWatchConn struct {
	pool        *UpstreamPool
	conn        net.Conn
	Handshake   []byte
	readTimeout time.Duration
	stopReq     func() bool
	stopPool    func() bool
	closeOnce   sync.Once
}

// SetReadTimeout configures the sliding per-frame read deadline applied by ReadSubFrame.
func (w *DedicatedWatchConn) SetReadTimeout(d time.Duration) {
	if w == nil {
		return
	}
	if d <= 0 {
		d = defaultWatchReadTimeout
	}
	w.readTimeout = d
}

// ReadSubFrame reads the next [kind 1B][len 4B LE][payload] watch sub-frame from lunadb-server.
func (w *DedicatedWatchConn) ReadSubFrame() (byte, []byte, error) {
	if w == nil || w.conn == nil {
		return 0, nil, io.EOF
	}
	timeout := w.readTimeout
	if timeout <= 0 {
		timeout = defaultWatchReadTimeout
	}
	_ = w.conn.SetReadDeadline(time.Now().Add(timeout))
	return protocol.ReadWatchSubFrame(w.conn)
}

// Close tears down the dedicated watch socket and decrements the pool's activeWatchConns counter.
func (w *DedicatedWatchConn) Close() error {
	if w == nil {
		return nil
	}
	var err error
	w.closeOnce.Do(func() {
		if w.stopReq != nil {
			w.stopReq()
		}
		if w.stopPool != nil {
			w.stopPool()
		}
		if w.conn != nil {
			err = w.conn.Close()
		}
		if w.pool != nil {
			w.pool.mu.Lock()
			if w.pool.activeWatchConns > 0 {
				w.pool.activeWatchConns--
			}
			w.pool.mu.Unlock()
		}
	})
	return err
}

// DialDedicatedWatch opens a dedicated, non-pooled TLS connection to lunadb-server, authenticates cred,
// and initiates CmdWatch (39), enforcing UpstreamQuota / MaxWatchStreams cleanly.
func (p *UpstreamPool) DialDedicatedWatch(ctx context.Context, cred AuthCreds, optsBSON []byte) (*DedicatedWatchConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrPoolClosed
	}
	if p.activeWatchConns >= maxGatewayWatchStreamsPerPool {
		p.mu.Unlock()
		return nil, &UpstreamProtocolError{
			Response: UpstreamResponse{
				Status:  protocol.StatusError,
				Message: "gateway concurrent watch stream limit reached",
				Structured: &protocol.StructuredError{
					Code:      protocol.ErrCodeQuotaExceeded,
					Message:   "gateway concurrent watch stream limit reached",
					Retryable: false,
					Details:   map[string]any{"resource": "watch_streams"},
				},
			},
		}
	}
	p.activeWatchConns++
	p.mu.Unlock()

	releaseSlot := func() {
		p.mu.Lock()
		if p.activeWatchConns > 0 {
			p.activeWatchConns--
		}
		p.mu.Unlock()
	}

	uc, err := p.dialAndAuth(ctx, cred)
	if err != nil {
		releaseSlot()
		return nil, err
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		_ = uc.conn.Close()
		releaseSlot()
		return nil, ErrPoolClosed
	}

	resp, rtErr := p.roundTripRaw(ctx, uc.conn, func(w io.Writer) error {
		return protocol.WriteWatchCommand(w, optsBSON)
	})
	if rtErr != nil {
		_ = uc.conn.Close()
		releaseSlot()
		return nil, rtErr
	}
	if resp.Status != protocol.StatusOk {
		_ = uc.conn.Close()
		releaseSlot()
		if resp.Status == protocol.StatusUnauthorized {
			return nil, fmt.Errorf("%w: %s", ErrUpstreamAuthFailed, resp.Message)
		}
		return nil, &UpstreamProtocolError{Response: resp}
	}

	// Clear deadlines for continuous streaming and wire context + pool cancellation to close socket immediately.
	_ = uc.conn.SetDeadline(time.Time{})
	dw := &DedicatedWatchConn{
		pool:        p,
		conn:        uc.conn,
		Handshake:   resp.Data,
		readTimeout: defaultWatchReadTimeout,
	}
	dw.stopReq = context.AfterFunc(ctx, func() {
		_ = uc.conn.Close()
	})
	dw.stopPool = context.AfterFunc(p.baseCtx, func() {
		_ = uc.conn.Close()
	})
	return dw, nil
}
