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
)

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
		c.PoolSize = 32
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
		c.IdleTimeout = 4 * time.Minute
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
// keyed by hashed caller credentials with LRU eviction and strict context cancellation.
type UpstreamPool struct {
	cfg           UpstreamConfig
	tlsConfig     *tls.Config
	meshTLSConfig *tls.Config
	baseCtx       context.Context
	baseCancel    context.CancelFunc

	mu                sync.Mutex
	closed            bool
	totalConns        int
	activeWatchConns  int
	idle              []*upstreamConn
	waiters           []chan struct{}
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
	return &UpstreamPool{
		cfg:           cfg,
		tlsConfig:     tlsCfg,
		meshTLSConfig: meshTLSCfg,
		baseCtx:       baseCtx,
		baseCancel:    baseCancel,
		idle:          make([]*upstreamConn, 0, cfg.PoolSize),
	}, nil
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
	return p.totalConns, len(p.idle)
}

// Close terminates all idle connections, interrupts in-flight dials, and wakes any waiters.
func (p *UpstreamPool) Close() error {
	p.baseCancel()

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	toClose := p.idle
	p.idle = nil
	p.totalConns -= len(toClose)
	waiters := p.waiters
	p.waiters = nil
	p.mu.Unlock()

	for _, uc := range toClose {
		uc.close()
	}
	for _, w := range waiters {
		close(w)
	}
	return nil
}

func (p *UpstreamPool) notifyOneWaiterLocked() {
	if len(p.waiters) == 0 {
		return
	}
	w := p.waiters[0]
	copy(p.waiters, p.waiters[1:])
	p.waiters[len(p.waiters)-1] = nil
	p.waiters = p.waiters[:len(p.waiters)-1]
	close(w)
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

	// Negotiate Protocol v2 via CmdHello so structured_errors and server metadata are active.
	helloPayload, err := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 2,
		ClientName:      "lunadb-api",
		ClientVersion:   "2.0.0",
		Capabilities:    protocol.ServerCapabilitiesV2,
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

func (p *UpstreamPool) acquire(ctx context.Context, cred AuthCreds) (*upstreamConn, error) {
	acqDeadline := time.Now().Add(p.cfg.AcquireTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(acqDeadline) {
		acqDeadline = dl
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}

		// 1. Prune stale idle connections (forward compaction -> safe in-place) and pop newest matching session (LIFO).
		now := time.Now()
		var staleToClose []*upstreamConn
		writeIdx := 0
		for _, uc := range p.idle {
			if now.Sub(uc.lastUsed) >= p.cfg.IdleTimeout {
				staleToClose = append(staleToClose, uc)
				p.totalConns--
				continue
			}
			p.idle[writeIdx] = uc
			writeIdx++
		}
		for i := writeIdx; i < len(p.idle); i++ {
			p.idle[i] = nil
		}
		p.idle = p.idle[:writeIdx]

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
			return matched, nil
		}

		// 2. Room for a new connection -> reserve a slot and dial outside lock.
		if p.totalConns < p.cfg.PoolSize {
			p.totalConns++
			p.mu.Unlock()
			for _, sc := range staleToClose {
				sc.close()
			}
			uc, err := p.dialAndAuth(ctx, cred)
			if err != nil {
				p.mu.Lock()
				p.totalConns--
				p.notifyOneWaiterLocked()
				p.mu.Unlock()
				return nil, err
			}
			return uc, nil
		}

		// 3. Pool full, but another identity has an idle socket -> LRU evict oldest idle socket and dial.
		if len(p.idle) > 0 {
			evicted := p.idle[0]
			copy(p.idle, p.idle[1:])
			p.idle[len(p.idle)-1] = nil
			p.idle = p.idle[:len(p.idle)-1]
			p.mu.Unlock()

			evicted.close()
			for _, sc := range staleToClose {
				sc.close()
			}
			uc, err := p.dialAndAuth(ctx, cred)
			if err != nil {
				p.mu.Lock()
				p.totalConns--
				p.notifyOneWaiterLocked()
				p.mu.Unlock()
				return nil, err
			}
			return uc, nil
		}

		// 4. All PoolSize slots are actively busy -> wait until release or timeout.
		waitCh := make(chan struct{})
		p.waiters = append(p.waiters, waitCh)
		p.mu.Unlock()

		for _, sc := range staleToClose {
			sc.close()
		}

		remaining := time.Until(acqDeadline)
		if remaining <= 0 {
			p.removeWaiter(waitCh)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrPoolAcquireTimeout
		}

		timer := time.NewTimer(remaining)
		select {
		case <-waitCh:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			p.removeWaiter(waitCh)
			return nil, ctx.Err()
		case <-p.baseCtx.Done():
			timer.Stop()
			p.removeWaiter(waitCh)
			return nil, ErrPoolClosed
		case <-timer.C:
			p.removeWaiter(waitCh)
			return nil, ErrPoolAcquireTimeout
		}
	}
}

func (p *UpstreamPool) removeWaiter(target chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, w := range p.waiters {
		if w == target {
			copy(p.waiters[i:], p.waiters[i+1:])
			p.waiters[len(p.waiters)-1] = nil
			p.waiters = p.waiters[:len(p.waiters)-1]
			return
		}
	}
}

func (p *UpstreamPool) release(uc *upstreamConn, healthy bool) {
	if uc == nil {
		return
	}
	p.mu.Lock()
	if p.closed || !healthy || uc.closed {
		p.totalConns--
		p.notifyOneWaiterLocked()
		p.mu.Unlock()
		uc.close()
		return
	}
	uc.lastUsed = time.Now()
	p.idle = append(p.idle, uc)
	p.notifyOneWaiterLocked()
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
func (p *UpstreamPool) HealthHello(ctx context.Context) (*protocol.ServerHello, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, ErrPoolClosed
	}
	conn, sh, err := p.dialRawAndHello(ctx)
	if err != nil {
		return nil, err
	}
	_ = conn.Close()
	return sh, nil
}

// Exec borrows an authenticated persistent connection matching cred, executes writeFn,
// and returns the decoded response. Connections are never retried after bytes are written.
func (p *UpstreamPool) Exec(ctx context.Context, cred AuthCreds, writeFn func(io.Writer) error) (UpstreamResponse, error) {
	uc, err := p.acquire(ctx, cred)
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
	pool      *UpstreamPool
	conn      net.Conn
	Handshake []byte
	stopReq   func() bool
	stopPool  func() bool
	closeOnce sync.Once
}

// ReadSubFrame reads the next [kind 1B][len 4B LE][payload] watch sub-frame from lunadb-server.
func (w *DedicatedWatchConn) ReadSubFrame() (byte, []byte, error) {
	if w == nil || w.conn == nil {
		return 0, nil, io.EOF
	}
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
		pool:      p,
		conn:      uc.conn,
		Handshake: resp.Data,
	}
	dw.stopReq = context.AfterFunc(ctx, func() {
		_ = uc.conn.Close()
	})
	dw.stopPool = context.AfterFunc(p.baseCtx, func() {
		_ = uc.conn.Close()
	})
	return dw, nil
}
