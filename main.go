package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/admin"
	"lunadb/internal/config"
	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/objstore"
	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/proxyproto"
	"lunadb/internal/repl"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

var lastActivity atomic.Value

func init() {
	lastActivity.Store(time.Now())
}

type activityTracker struct{}

func (activityTracker) UpdateActivity() {
	lastActivity.Store(time.Now())
}

// BootstrapDefaultUsers creates initial 'admin' (without _system access) and 'root' (localhost-only) users on primary nodes.
func BootstrapDefaultUsers(cm *store.CollectionManager, cfg config.Config) error {
	systemCollection := cm.GetCollection(globalconst.SystemCollectionName)
	if systemCollection == nil {
		return errors.New("system collection unavailable")
	}

	if _, found := systemCollection.Get(globalconst.UserPrefix + "admin"); !found {
		slog.Info("Default admin user not found, creating...", "user", "admin")
		var hashedPassword string
		if cfg.DefaultAdminPasswordHash != "" {
			if err := handler.ValidateBcryptHash(cfg.DefaultAdminPasswordHash); err == nil {
				hashedPassword = cfg.DefaultAdminPasswordHash
			} else {
				slog.Warn("Invalid LUNADB_ADMIN_PASSWORD_HASH, falling back to plaintext hashing", "error", err)
			}
		}
		if hashedPassword == "" {
			var err error
			hashedPassword, err = handler.HashPassword(cfg.DefaultAdminPassword)
			if err != nil {
				return fmt.Errorf("failed to hash default admin password: %w", err)
			}
		}
		adminUserInfo := handler.UserInfo{
			Username:     "admin",
			PasswordHash: hashedPassword,
			IsRoot:       false,
			Permissions:  map[string]string{"*": globalconst.PermissionWrite},
		}
		adminUserInfoBytes, err := bson.Marshal(adminUserInfo)
		if err != nil {
			return fmt.Errorf("failed to marshal default admin user: %w", err)
		}
		if err := systemCollection.Set(globalconst.UserPrefix+"admin", adminUserInfoBytes); err != nil {
			return fmt.Errorf("failed to persist default admin user: %w", err)
		}
	}

	if _, found := systemCollection.Get(globalconst.UserPrefix + "root"); !found {
		slog.Info("Default root user not found, creating...", "user", "root")
		var hashedPassword string
		if cfg.DefaultRootPasswordHash != "" {
			if err := handler.ValidateBcryptHash(cfg.DefaultRootPasswordHash); err == nil {
				hashedPassword = cfg.DefaultRootPasswordHash
			} else {
				slog.Warn("Invalid LUNADB_ROOT_PASSWORD_HASH, falling back to plaintext hashing", "error", err)
			}
		}
		if hashedPassword == "" {
			var err error
			hashedPassword, err = handler.HashPassword(cfg.DefaultRootPassword)
			if err != nil {
				return fmt.Errorf("failed to hash default root password: %w", err)
			}
		}
		rootUserInfo := handler.UserInfo{
			Username:     "root",
			PasswordHash: hashedPassword,
			IsRoot:       true,
			Permissions:  map[string]string{"*": globalconst.PermissionWrite},
		}
		rootUserInfoBytes, err := bson.Marshal(rootUserInfo)
		if err != nil {
			return fmt.Errorf("failed to marshal default root user: %w", err)
		}
		if err := systemCollection.Set(globalconst.UserPrefix+"root", rootUserInfoBytes); err != nil {
			return fmt.Errorf("failed to persist default root user: %w", err)
		}
	}

	if cfg.ReplUser != "" && cfg.ReplPassword != "" && cfg.ReplUser != "root" && cfg.ReplUser != "admin" {
		if err := handler.ValidateUsername(cfg.ReplUser); err == nil {
			replKey := globalconst.UserPrefix + cfg.ReplUser
			if _, found := systemCollection.Get(replKey); !found {
				slog.Info("Dedicated replication user not found, creating...", "user", cfg.ReplUser)
				hashedReplPass, hErr := handler.HashPassword(cfg.ReplPassword)
				if hErr != nil {
					return fmt.Errorf("failed to hash replication user password: %w", hErr)
				}
				replUserInfo := handler.UserInfo{
					Username:     cfg.ReplUser,
					PasswordHash: hashedReplPass,
					IsRoot:       false,
					Permissions:  map[string]string{globalconst.SystemCollectionName: globalconst.PermissionWrite},
				}
				replBytes, mErr := bson.Marshal(replUserInfo)
				if mErr != nil {
					return fmt.Errorf("failed to marshal replication user: %w", mErr)
				}
				if err := systemCollection.Set(replKey, replBytes); err != nil {
					return fmt.Errorf("failed to persist replication user: %w", err)
				}
			}
		}
	}

	return nil
}

// Server manages the TCP/TLS listener, PROXY protocol v2, non-blocking concurrency admission, connection deadlines, and graceful draining.
type Server struct {
	cfg            config.Config
	cm             *store.CollectionManager
	tm             *store.TransactionManager
	replMu         sync.RWMutex
	replStreamer   func(conn net.Conn, fromLSN uint64, replicaID string) error
	listener        net.Listener
	proxyListener   net.Listener
	proxySocketPath string
	tlsConfig       *tls.Config
	trustedProxies  []*net.IPNet
	sem             chan struct{}
	connsMu         sync.Mutex
	activeConn      map[net.Conn]struct{}
	replConn        map[net.Conn]struct{}
	connWG          sync.WaitGroup
	closing         atomic.Bool
	acceptDone      chan struct{}
	proxyAcceptDone chan struct{}
}

// NewServer creates a bounded TCP/TLS server with active connection tracking and non-blocking admission.
func NewServer(cfg config.Config, cm *store.CollectionManager, tm *store.TransactionManager, listener net.Listener) *Server {
	maxConns := cfg.WorkerPoolSize
	if maxConns <= 0 {
		maxConns = 100
	}
	return &Server{
		cfg:        cfg,
		cm:         cm,
		tm:         tm,
		listener:   listener,
		sem:        make(chan struct{}, maxConns),
		activeConn: make(map[net.Conn]struct{}),
		replConn:   make(map[net.Conn]struct{}),
		acceptDone: make(chan struct{}),
	}
}

// SetTLSAndProxy configures per-connection PROXY protocol v2 parsing (before TLS) and TLS handshake upgrade
// when the underlying listener is a raw TCP listener.
func (s *Server) SetTLSAndProxy(tlsCfg *tls.Config, trustedProxies []*net.IPNet) {
	s.tlsConfig = tlsCfg
	s.trustedProxies = trustedProxies
}

// SetReplStreamer configures the optional Primary->Replica WAL streaming handler safely at startup or dynamic promotion.
func (s *Server) SetReplStreamer(fn func(conn net.Conn, fromLSN uint64, replicaID string) error) {
	s.replMu.Lock()
	s.replStreamer = fn
	s.replMu.Unlock()
}

func (s *Server) getReplStreamer() func(conn net.Conn, fromLSN uint64, replicaID string) error {
	s.replMu.RLock()
	fn := s.replStreamer
	s.replMu.RUnlock()
	return fn
}

// SetProxySocketListener attaches an optional dedicated Unix Domain Socket listener that unconditionally
// requires PROXY protocol v2 before TLS (keeping the primary TCP listener purely direct TLS for LAN clients).
func (s *Server) SetProxySocketListener(ln net.Listener, path string) {
	s.proxyListener = ln
	s.proxySocketPath = path
	if ln != nil {
		s.proxyAcceptDone = make(chan struct{})
	}
}

func (s *Server) acceptLoop(ln net.Listener, done chan struct{}, forceProxyV2 bool) {
	defer close(done)
	var tempDelay time.Duration

	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				slog.Info("Network listener closed, stopping connection acceptance.", "force_proxy_v2", forceProxyV2)
				return
			}
			if tempDelay == 0 {
				tempDelay = 5 * time.Millisecond
			} else {
				tempDelay *= 2
				if tempDelay > 500*time.Millisecond {
					tempDelay = 500 * time.Millisecond
				}
			}
			slog.Warn("Transient error accepting connection, retrying...", "error", err, "retry_in", tempDelay)
			time.Sleep(tempDelay)
			continue
		}
		tempDelay = 0

		// Dynamic runtime MaxConns quota admission check (hot-reloadable via /admin/quota).
		if eng := store.GetEngine(); eng != nil {
			if q := eng.GetQuota(); q.MaxConns > 0 {
				s.connsMu.Lock()
				curConns := len(s.activeConn)
				s.connsMu.Unlock()
				if curConns >= q.MaxConns {
					slog.Warn("Rejecting connection: dynamic /admin/quota max_conns reached", "max_conns", q.MaxConns, "remote_addr", conn.RemoteAddr())
					_ = conn.Close()
					continue
				}
			}
		}

		// Non-blocking concurrency admission: reject overflow immediately instead of stalling Accept()!
		select {
		case s.sem <- struct{}{}:
		default:
			slog.Warn("Rejecting connection: max concurrent connections reached", "remote_addr", conn.RemoteAddr())
			_ = conn.Close()
			continue
		}

		if s.closing.Load() {
			<-s.sem
			_ = conn.Close()
			return
		}

		s.connsMu.Lock()
		s.activeConn[conn] = struct{}{}
		s.connsMu.Unlock()

		s.connWG.Add(1)
		go s.serveConn(conn, forceProxyV2)
	}
}

// Start runs the resilient accept loop(s) with zero head-of-line blocking under saturation.
func (s *Server) Start() {
	go s.acceptLoop(s.listener, s.acceptDone, false)
	if s.proxyListener != nil && s.proxyAcceptDone != nil {
		go s.acceptLoop(s.proxyListener, s.proxyAcceptDone, true)
	}
}

func (s *Server) serveConn(rawConn net.Conn, forceProxyV2 bool) {
	defer func() {
		s.connsMu.Lock()
		delete(s.activeConn, rawConn)
		delete(s.replConn, rawConn)
		s.connsMu.Unlock()
		<-s.sem
		s.connWG.Done()
	}()

	// Disable Nagle's algorithm (TCP_NODELAY) on the underlying TCP socket immediately.
	if tcpConn, okTCP := rawConn.(*net.TCPConn); okTCP {
		_ = tcpConn.SetNoDelay(true)
	} else if tlsConn, okTLS := rawConn.(*tls.Conn); okTLS {
		if innerTCP, okInner := tlsConn.NetConn().(*net.TCPConn); okInner {
			_ = innerTCP.SetNoDelay(true)
		}
	}

	// Meter physical TCP bytes in/out before TLS wrapping.
	conn := obs.WrapCountingConn(rawConn)

	// PROXY protocol v2 parsing BEFORE TLS handshake:
	//   - forceProxyV2 (dedicated LUNADB_PROXY_SOCKET UDS): ALWAYS mandatory fail-closed.
	//   - TCP listener: selective strictly for peer IPs matching LUNADB_TRUSTED_PROXY_CIDRS.
	// Force IsLocalhostConn=false whenever traffic arrived through PROXY protocol v2 / UDS proxy
	// so a proxied client asserting 127.0.0.1 / ::1 / ::ffff:127.0.0.1 can never bypass remote root restrictions.
	fromProxy := forceProxyV2
	if forceProxyV2 {
		wrapped, pErr := proxyproto.ReadAndWrapMandatory(conn, proxyproto.DefaultReadTimeout)
		if pErr != nil {
			slog.Warn("Mandatory UDS PROXY protocol v2 handshake rejected (fail-closed)", "peer_addr", rawConn.RemoteAddr(), "error", pErr)
			_ = rawConn.Close()
			return
		}
		conn = wrapped
	} else if len(s.trustedProxies) > 0 {
		wrapped, pErr := proxyproto.ReadAndWrap(conn, s.trustedProxies, proxyproto.DefaultReadTimeout)
		if pErr != nil {
			slog.Warn("PROXY protocol v2 handshake rejected (fail-closed)", "peer_addr", rawConn.RemoteAddr(), "error", pErr)
			_ = rawConn.Close()
			return
		}
		if proxyproto.IsWrapped(wrapped) {
			fromProxy = true
		}
		conn = wrapped
	}

	handshakeTimeout := s.cfg.TLSHandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = 10 * time.Second
	}

	if s.tlsConfig != nil {
		tlsConn := tls.Server(conn, s.tlsConfig)
		_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := tlsConn.Handshake(); err != nil {
			slog.Warn("TLS handshake failed", "remote_addr", conn.RemoteAddr(), "error", err)
			_ = rawConn.Close()
			return
		}
		_ = tlsConn.SetDeadline(time.Time{})
		conn = tlsConn
	} else if tlsConn, ok := rawConn.(*tls.Conn); ok {
		_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := tlsConn.Handshake(); err != nil {
			slog.Warn("TLS handshake failed", "remote_addr", rawConn.RemoteAddr(), "error", err)
			_ = rawConn.Close()
			return
		}
		_ = tlsConn.SetDeadline(time.Time{})
		conn = obs.WrapCountingConn(tlsConn)
	}

	h := handler.GetConnectionHandlerFromPool(
		s.cm,
		s.tm,
		activityTracker{},
		conn,
	)
	if fromProxy {
		h.IsLocalhostConn = false
	}
	h.Timeouts = handler.ConnectionTimeouts{
		ReadTimeout:  s.cfg.ReadTimeout,
		WriteTimeout: s.cfg.WriteTimeout,
		IdleTimeout:  s.cfg.IdleTimeout,
	}
	if baseStreamer := s.getReplStreamer(); baseStreamer != nil {
		h.ReplStreamer = func(streamConn net.Conn, fromLSN uint64, replicaID string) error {
			s.connsMu.Lock()
			s.replConn[rawConn] = struct{}{}
			s.connsMu.Unlock()
			defer func() {
				s.connsMu.Lock()
				delete(s.replConn, rawConn)
				s.connsMu.Unlock()
			}()
			return baseStreamer(streamConn, fromLSN, replicaID)
		}
	}
	h.HandleConnection(conn)
	handler.PutConnectionHandlerToPool(h)
}

// DisconnectAllClients closes all active client sockets (used by /admin/suspend to drain active sessions).
// During graceful failover draining (reason == "draining"), active replication stream sockets are preserved
// so replicas can catch up to the final primary LSN before promotion.
func (s *Server) DisconnectAllClients(drainTimeout time.Duration) int {
	preserveRepl := false
	if eng := store.GetEngine(); eng != nil {
		if susp, reason, _ := eng.IsSuspended(); susp && reason == "draining" {
			preserveRepl = true
		}
	}
	return s.disconnectClients(drainTimeout, preserveRepl)
}

// DisconnectAllClientsForce closes all active client and replication stream sockets, bypassing draining preservation.
func (s *Server) DisconnectAllClientsForce(drainTimeout time.Duration) int {
	return s.disconnectClients(drainTimeout, false)
}

func (s *Server) disconnectClients(drainTimeout time.Duration, preserveRepl bool) int {
	s.connsMu.Lock()
	conns := make([]net.Conn, 0, len(s.activeConn))
	for c := range s.activeConn {
		if preserveRepl {
			if _, isRepl := s.replConn[c]; isRepl {
				continue
			}
		}
		conns = append(conns, c)
	}
	s.connsMu.Unlock()
	if len(conns) == 0 {
		return 0
	}

	// Give in-flight responses a brief grace window if connections close naturally after suspension notice.
	if drainTimeout > 50*time.Millisecond {
		time.Sleep(20 * time.Millisecond)
	}
	for _, c := range conns {
		_ = c.Close()
	}
	deadline := time.Now().Add(drainTimeout)
	for time.Now().Before(deadline) {
		s.connsMu.Lock()
		rem := 0
		for c := range s.activeConn {
			if preserveRepl {
				if _, isRepl := s.replConn[c]; isRepl {
					continue
				}
			}
			rem++
		}
		s.connsMu.Unlock()
		if rem == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return len(conns)
}

// CloseListenerAndDrainClients closes the TCP listener and drains non-replication client connections
// up to ShutdownTimeout while keeping replication streams open so final draining writes are replicated.
func (s *Server) CloseListenerAndDrainClients() error {
	s.closing.Store(true)
	closeErr := s.listener.Close()
	if s.proxyListener != nil {
		if pErr := s.proxyListener.Close(); pErr != nil && closeErr == nil {
			closeErr = pErr
		}
	}
	<-s.acceptDone
	if s.proxyAcceptDone != nil {
		<-s.proxyAcceptDone
	}
	if s.proxySocketPath != "" {
		removeSocketIfUnixSocket(s.proxySocketPath)
	}

	timeout := s.cfg.ShutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for {
		s.connsMu.Lock()
		remClients := 0
		for c := range s.activeConn {
			if _, isRepl := s.replConn[c]; isRepl {
				continue
			}
			remClients++
		}
		s.connsMu.Unlock()
		if remClients == 0 {
			slog.Info("All active client connections drained cleanly.")
			break
		}
		if !time.Now().Before(deadline) {
			slog.Warn("Shutdown timeout reached; closing remaining client connections...", "timeout", timeout, "remaining", remClients)
			s.connsMu.Lock()
			var toClose []net.Conn
			for c := range s.activeConn {
				if _, isRepl := s.replConn[c]; isRepl {
					continue
				}
				toClose = append(toClose, c)
			}
			s.connsMu.Unlock()
			for _, c := range toClose {
				_ = c.Close()
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return closeErr
}

// WaitShutdown closes any remaining active sockets (e.g. replication streams) and waits for all connection goroutines to exit.
func (s *Server) WaitShutdown() {
	s.connsMu.Lock()
	for c := range s.activeConn {
		_ = c.Close()
	}
	s.connsMu.Unlock()
	s.connWG.Wait()
	slog.Info("TCP server stopped cleanly.")
}

// Shutdown closes the listener, drains active connections up to ShutdownTimeout, and closes remaining sockets.
func (s *Server) Shutdown() error {
	closeErr := s.CloseListenerAndDrainClients()
	s.WaitShutdown()
	return closeErr
}

func rewriteServerLoopback(bindAddr, defaultPort string) string {
	addr := strings.TrimSpace(bindAddr)
	if addr == "" {
		return "127.0.0.1:" + defaultPort
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		if strings.HasPrefix(addr, ":") {
			return "127.0.0.1" + addr
		}
		return "127.0.0.1:" + defaultPort
	}
	if port == "" {
		port = defaultPort
	}
	h := strings.Trim(strings.TrimSpace(host), "[]")
	if h == "" || h == "0.0.0.0" || h == "::" {
		return "127.0.0.1:" + port
	}
	return net.JoinHostPort(h, port)
}

func runServerHealthcheck() int {
	_ = godotenv.Load()
	cfg := config.LoadConfig()

	// Prefer /readyz when internal observability listener is enabled.
	if strings.TrimSpace(cfg.MetricsAddr) != "" {
		hc := &http.Client{Timeout: 2 * time.Second}
		resp, err := hc.Get("http://" + rewriteServerLoopback(cfg.MetricsAddr, "9100") + "/readyz")
		if err != nil {
			return 1
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return 0
		}
		return 1
	}

	// Fallback: probe TLS + CmdHello on loopback TCP port (sending PROXY v2 LOCAL header first if loopback is in TrustedProxyCIDRs).
	target := rewriteServerLoopback(cfg.Port, "5876")
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	rawConn, err := dialer.Dial("tcp", target)
	if err != nil {
		return 1
	}
	defer rawConn.Close()
	_ = rawConn.SetDeadline(time.Now().Add(2 * time.Second))

	if trustedCIDRs, cErr := proxyproto.ParseTrustedCIDRs(cfg.TrustedProxyCIDRs); cErr == nil && len(trustedCIDRs) > 0 {
		if proxyproto.IsTrustedAddr(rawConn.LocalAddr(), trustedCIDRs) {
			if hdr, hErr := proxyproto.BuildV2Header(true, nil, nil); hErr == nil {
				if _, wErr := rawConn.Write(hdr); wErr != nil {
					return 1
				}
			}
		}
	}

	conn := tls.Client(rawConn, &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // Loopback self-probe inside container
	})
	if err := conn.Handshake(); err != nil {
		return 1
	}
	helloBytes, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3})
	if err := protocol.WriteHelloCommand(conn, helloBytes); err != nil {
		return 1
	}
	st, _, _, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		return 1
	}
	return 0
}

func resolveRuntimeSubdir(dataDir, explicitOverride, subName string) string {
	if strings.TrimSpace(explicitOverride) != "" {
		return strings.TrimSpace(explicitOverride)
	}
	cleanData := filepath.Clean(dataDir)
	if cleanData == filepath.FromSlash("/data/data") {
		return filepath.FromSlash("/data/" + subName)
	}
	return filepath.Join(cleanData, subName)
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck":
			os.Exit(runServerHealthcheck())
		case "admin-scrub":
			os.Exit(runServerAdminScrub())
		case "admin-usage":
			os.Exit(runServerAdminUsage())
		case "admin-get":
			os.Exit(runServerAdminGet(os.Args[2:]))
		case "admin-post":
			os.Exit(runServerAdminPost(os.Args[2:]))
		case "verify-pitr":
			os.Exit(runVerifyLocalPITR(os.Args[2:]))
		case "local-create-repl-user":
			os.Exit(runLocalCreateReplUser(os.Args[2:]))
		case "local-root-backup":
			os.Exit(runLocalRootBackup())
		case "local-root-compact":
			os.Exit(runLocalRootCompact())
		}
	}
	// --- 1. Configuration & Rotating Structured Logger ---
	_ = godotenv.Load()
	cfg := config.LoadConfig()

	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "data"
	}
	if err := os.MkdirAll(dataDir, 0750); err != nil {
		slog.Error("Fatal: failed to create data directory", "dir", dataDir, "error", err)
		os.Exit(1)
	}

	logDir := resolveRuntimeSubdir(dataDir, cfg.LogDir, "logs")
	if err := os.MkdirAll(logDir, 0750); err != nil {
		slog.Error("Failed to create log directory", "dir", logDir, "error", err)
		os.Exit(1)
	}
	logWriter, err := obs.NewRotatingFileWriter(filepath.Join(logDir, "lunadb.log"), cfg.LogMaxSizeMB<<20, cfg.LogMaxBackups)
	if err != nil {
		slog.Error("Failed to open rotating log file", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = logWriter.Close()
	}()

	multiWriter := io.MultiWriter(os.Stdout, logWriter)
	slog.SetDefault(slog.New(slog.NewJSONHandler(multiWriter, &slog.HandlerOptions{
		AddSource: true,
		Level:     cfg.LogLevel,
	})))
	slog.Info("Logger configured successfully", "level", cfg.LogLevel.String(), "log_dir", logDir, "version", "3.3.0")

	trustedCIDRs, err := proxyproto.ParseTrustedCIDRs(cfg.TrustedProxyCIDRs)
	if err != nil {
		slog.Error("Fatal: invalid LUNADB_TRUSTED_PROXY_CIDRS configuration", "value", cfg.TrustedProxyCIDRs, "error", err)
		os.Exit(1)
	}

	handler.ConfigureQueryRuntime(cfg.MaxQueryMemoryMB<<20, cfg.MaxQueryDuration, cfg.SlowQueryThreshold)
	handler.ConfigureAuthRuntime(cfg.AuthCacheTTL, cfg.TokenSecret)
	handler.SetDisableRemoteRoot(cfg.DisableRemoteRoot)

	// --- 2. Initialize Pebble v2 LSM Storage Engine ---

	encKey, err := objstore.ParseEncryptionKey(cfg.BackupEncryptionKey)
	if err != nil {
		slog.Error("Fatal: invalid LUNADB_BACKUP_ENCRYPTION_KEY", "error", err)
		os.Exit(1)
	}
	var s3Client *objstore.Client
	if cfg.S3Bucket != "" {
		s3Client, err = objstore.NewClient(objstore.Config{
			Endpoint:       cfg.S3Endpoint,
			Region:         cfg.S3Region,
			Bucket:         cfg.S3Bucket,
			Prefix:         cfg.S3Prefix,
			AccessKey:      cfg.S3AccessKey,
			SecretKey:      cfg.S3SecretKey,
			ForcePathStyle: cfg.S3ForcePathStyle,
		})
		if err != nil {
			slog.Error("Fatal: invalid S3/R2 object storage configuration", "error", err)
			os.Exit(1)
		}
		slog.Info("S3/R2 object storage configured for streaming backups & PITR",
			"bucket", cfg.S3Bucket,
			"endpoint", cfg.S3Endpoint,
			"encrypted", len(encKey) > 0,
		)
	}

	replMgr := repl.NewManager(cfg.ReplSyncMode, cfg.ReplSyncTimeout, cfg.WALArchiveDir)
	_ = replMgr.SetReplPolicy(cfg.ReplSyncMode, cfg.ReplMinSyncReplicas, cfg.ReplSyncTimeout)
	replMgr.SetHotWindowPolicy(cfg.ReplHotWindowRecords, cfg.ReplHotWindowMaxMB<<20)
	replMgr.SetSnapshotMaxMBps(cfg.ReplSnapshotMaxMBps)
	replMgr.SetWALArchiveMaxBytes(cfg.WALArchiveMaxMB << 20)
	replMgr.SetReplicaWALArchive(cfg.ReplicaWALArchive)
	replMgr.ConfigureObjectStore(s3Client, encKey, cfg.WALRetentionHours)
	defer replMgr.Close()

	engOpts := store.EngineOptions{
		DataDir:             dataDir,
		CacheSizeBytes:      cfg.CacheSizeMB << 20,
		MemTableSizeBytes:   uint64(cfg.MemTableSizeMB) << 20,
		MaxOpenFiles:        cfg.MaxOpenFiles,
		MinFreeDiskBytes:    cfg.MinFreeDiskMB << 20,
		MemoryProfile:       cfg.MemoryProfile,
		Role:                store.NodeRole(cfg.Role),
		ReplicationEnabled:  cfg.ReplEnabled || cfg.WALArchiveDir != "" || s3Client != nil,
		ReplicaWALArchive:   cfg.ReplicaWALArchive,
		LeaseRequired:       false, // Armed right before opening the client TCP listener so local pre-listener bootstrap & PITR restores succeed cleanly.
		WALArchiveDir:       cfg.WALArchiveDir,
		ObjectStore:         s3Client,
		BackupEncryptionKey: encKey,
		OnReplPreCommit:     replMgr.PreCommitCheck,
		OnReplCommit:        replMgr.OnCommitHook,
	}
	if err := store.InitEngine(engOpts); err != nil {
		slog.Error("Fatal error starting Pebble v2 Engine", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.CloseEngine(); err != nil {
			slog.Error("Error closing Pebble v2 Engine", "error", err)
		}
	}()

	// --- Boot-Time Restore (Local file or S3/R2 key, with optional PITR target) ---
	buildRestoreOpts := func() store.RestoreOptions {
		opts := store.RestoreOptions{
			WALArchiveDir: cfg.WALArchiveDir,
			ObjectStore:   s3Client,
			EncryptionKey: encKey,
			TargetLSN:     cfg.RestoreTargetLSN,
			NewClusterID:  cfg.RestoreNewClusterID,
		}
		if cfg.RestoreTargetTime != "" {
			tParsed, parseErr := time.Parse(time.RFC3339Nano, cfg.RestoreTargetTime)
			if parseErr != nil {
				slog.Error("Invalid LUNADB_RESTORE_TARGET_TIME (expected RFC3339)", "value", cfg.RestoreTargetTime, "error", parseErr)
				os.Exit(1)
			}
			opts.TargetTime = tParsed
		}
		return opts
	}

	if cfg.RestoreS3Key != "" {
		if s3Client == nil {
			slog.Error("Fatal: LUNADB_RESTORE_S3_KEY is set, but LUNADB_S3_BUCKET credentials are missing")
			os.Exit(1)
		}
		s3Marker := filepath.Join(dataDir, ".s3_restore_completed")
		prevKey, _ := os.ReadFile(s3Marker)
		if strings.TrimSpace(string(prevKey)) == strings.TrimSpace(cfg.RestoreS3Key) {
			slog.Info("Skipping boot-time S3 restore (already completed for this key)", "s3_key", cfg.RestoreS3Key)
		} else {
			slog.Warn("Boot-time S3 PITR restore requested before accepting connections", "s3_key", cfg.RestoreS3Key)
			restoreCtx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
			err := store.RestoreBackupFromS3(restoreCtx, s3Client, cfg.RestoreS3Key, buildRestoreOpts())
			cancel()
			if err != nil {
				slog.Error("Fatal error during boot-time S3 restore", "s3_key", cfg.RestoreS3Key, "error", err)
				os.Exit(1)
			}
			if eng := store.GetEngine(); eng != nil {
				eng.SetReplPreCommitHook(replMgr.PreCommitCheck)
				eng.SetReplCommitHook(replMgr.OnCommitHook)
			}
			if wErr := storage.AtomicWriteFile(s3Marker, []byte(strings.TrimSpace(cfg.RestoreS3Key)), 0640); wErr != nil {
				slog.Error("Fatal error writing S3 restore completion marker", "marker", s3Marker, "error", wErr)
				os.Exit(1)
			}
			slog.Info("Boot-time S3 PITR restore completed cleanly", "s3_key", cfg.RestoreS3Key)
			if cfg.RestoreExitAfter {
				if err := store.CloseEngine(); err != nil {
					slog.Error("Error closing engine after restore-exit-after", "error", err)
					os.Exit(1)
				}
				slog.Info("Exiting cleanly after boot-time S3 restore (LUNADB_RESTORE_EXIT_AFTER=true)")
				os.Exit(0)
			}
		}
	} else if cfg.RestoreFile != "" {
		slog.Warn("Boot-time restore requested before accepting connections", "file", cfg.RestoreFile)
		restoreOpts := store.RestoreOptions{EncryptionKey: encKey}
		if ((cfg.WALArchiveDir != "" || s3Client != nil) && (cfg.RestoreTargetTime != "" || cfg.RestoreTargetLSN > 0)) || cfg.RestoreNewClusterID != "" {
			restoreOpts = buildRestoreOpts()
		}

		if err := store.RestoreBackup(cfg.RestoreFile, restoreOpts); err != nil {
			slog.Error("Fatal error during boot-time restore", "error", err)
			os.Exit(1)
		}
		if eng := store.GetEngine(); eng != nil {
			eng.SetReplPreCommitHook(replMgr.PreCommitCheck)
			eng.SetReplCommitHook(replMgr.OnCommitHook)
		}

		if cfg.RestoreExitAfter {
			if err := store.CloseEngine(); err != nil {
				slog.Error("Error closing engine after restore-exit-after", "error", err)
				os.Exit(1)
			}
			slog.Info("Boot-time restore completed cleanly; exiting without renaming restore file (LUNADB_RESTORE_EXIT_AFTER=true)", "file", cfg.RestoreFile)
			os.Exit(0)
		}

		processedName := cfg.RestoreFile + ".restored"
		if err := os.Rename(cfg.RestoreFile, processedName); err != nil {
			slog.Error("Fatal error renaming processed restore file; aborting boot to prevent data overwrite loop",
				"source", cfg.RestoreFile,
				"destination", processedName,
				"error", err,
			)
			os.Exit(1)
		}
		_ = storage.SyncParentDir(processedName)
		slog.Info("Boot-time restore completed and backup file renamed", "new_name", processedName)
	}

	collectionManager := store.NewCollectionManager()
	if err := collectionManager.InitializeFromDisk(); err != nil {
		slog.Error("Fatal error initializing collections from disk", "error", err)
		os.Exit(1)
	}
	handler.SyncAuthGenerationFromDisk()
	collectionManager.StartTTLWorker(30 * time.Second)
	defer collectionManager.StopTTLWorker()

	transactionManager := store.NewTransactionManager(collectionManager)
	transactionManager.StartGC(5*time.Minute, 1*time.Minute)

	// --- 3. Default Users (Primary) or Streaming Pull Client (Replica) ---
	var replicaMu sync.Mutex
	var replicaClient *repl.ReplicaClient
	var stoppedReplicaCfg *repl.ReplicaClientConfig
	var stoppedReplicaMinTerm uint64
	if store.NodeRole(cfg.Role) == store.RoleReplica {
		if cfg.ReplicaWALArchive {
			if eng := store.GetEngine(); eng != nil {
				eng.SetReplicaWALArchive(true)
			}
			if cfg.WALArchiveDir != "" || s3Client != nil {
				replMgr.StartPITRArchiver(2 * time.Second)
			}
		}
		if cfg.PrimaryAddr != "" {
			replicaClient = repl.NewReplicaClient(repl.ReplicaClientConfig{
				PrimaryAddr:         cfg.PrimaryAddr,
				Username:            cfg.ReplUser,
				Password:            cfg.ReplPassword,
				CertPath:            cfg.ReplCertPath,
				ServerName:          cfg.ReplServerName,
				InsecureSkipVerify:  cfg.ReplInsecureSkipVerify,
				MaxReconnectBackoff: cfg.ReplMaxBackoff,
				OnAuthInvalidated:   handler.SyncReplicaAuthState,
				OnSnapshotRestored:  replMgr.ResetArchivedLSN,
			}, collectionManager)
		} else {
			slog.Warn("Node started in replica role without LUNADB_PRIMARY_ADDR configured")
		}
	} else {
		if err := BootstrapDefaultUsers(collectionManager, cfg); err != nil {
			slog.Error("Fatal error bootstrapping default users", "error", err)
			os.Exit(1)
		}
		if cfg.WALArchiveDir != "" || s3Client != nil {
			replMgr.StartPITRArchiver(2 * time.Second)
		}
	}

	// Arm mandatory HA primary lease fencing (if enabled) and strict_sync quorum enforcement right before
	// starting replica pulling or accepting external TCP traffic.
	if cfg.LeaseRequired {
		if eng := store.GetEngine(); eng != nil {
			eng.SetLeaseRequired(true)
		}
	}
	if store.NodeRole(cfg.Role) == store.RolePrimary {
		replMgr.ArmStrictSync(true)
	}
	if replicaClient != nil {
		replicaClient.Start()
	}

	// --- 4. Hot-Reloadable TLS Server ---
	tlsReloader, err := obs.NewTLSReloader("certificates/server.crt", "certificates/server.key", 5*time.Second)
	if err != nil {
		slog.Error("Failed to initialize TLS certificate reloader", "error", err)
		os.Exit(1)
	}
	defer tlsReloader.Close()

	tlsConfig := &tls.Config{
		GetCertificate: tlsReloader.GetCertificate,
		MinVersion:     tls.VersionTLS12,
	}
	rawListener, err := net.Listen("tcp", cfg.Port)
	if err != nil {
		slog.Error("Fatal error starting TCP listener", "port", cfg.Port, "error", err)
		replMgr.Close()
		_ = store.CloseEngine()
		tlsReloader.Close()
		os.Exit(1)
	}
	slog.Info("TLS TCP server listening securely", "port", cfg.Port, "role", cfg.Role, "proxy_protocol_v2", len(trustedCIDRs) > 0)

	srv := NewServer(cfg, collectionManager, transactionManager, rawListener)
	srv.SetTLSAndProxy(tlsConfig, trustedCIDRs)
	if sockPath := strings.TrimSpace(cfg.ProxySocket); sockPath != "" {
		proxyLn, pErr := listenProxySocket(sockPath)
		if pErr != nil {
			slog.Error("Fatal error setting up LUNADB_PROXY_SOCKET", "socket", sockPath, "error", pErr)
			_ = rawListener.Close()
			replMgr.Close()
			_ = store.CloseEngine()
			tlsReloader.Close()
			os.Exit(1)
		}
		srv.SetProxySocketListener(proxyLn, sockPath)
		slog.Info("Dedicated PROXY protocol v2 Unix socket listening", "socket", sockPath)
	}
	if store.NodeRole(cfg.Role) == store.RolePrimary {
		srv.SetReplStreamer(replMgr.ServeReplStream)
	}
	srv.Start()

	// --- 4b. Optional Local Open Core Control Socket (LUNADB_ADMIN_SOCKET, 0600 UDS) ---
	adminCtrl, err := admin.StartControlServer(admin.ControlConfig{
		SocketPath:          cfg.AdminSocket,
		CheckpointBaseDir:   cfg.CheckpointBaseDir,
		DisconnectClients:   srv.DisconnectAllClients,
		WaitReplicasDrained: replMgr.WaitReplicasCaughtUp,
		AbortTransactions:   transactionManager.AbortAllActiveCount,
		ActiveTxCount:       transactionManager.ActiveCount,
		OnBeforePromote: func(_ uint64) error {
			replicaMu.Lock()
			rc := replicaClient
			replicaClient = nil
			if rc != nil {
				snapCfg, snapMinTerm := rc.SnapshotConfig()
				stoppedReplicaCfg = &snapCfg
				stoppedReplicaMinTerm = snapMinTerm
			} else {
				stoppedReplicaCfg = nil
				stoppedReplicaMinTerm = 0
			}
			replicaMu.Unlock()
			if rc != nil {
				rc.Close()
			}
			return nil
		},
		OnPromoteFailed: func(_ uint64, _ error) {
			replicaMu.Lock()
			if replicaClient == nil && stoppedReplicaCfg != nil {
				rc := repl.NewReplicaClient(*stoppedReplicaCfg, collectionManager)
				if stoppedReplicaMinTerm > 0 {
					_ = rc.Repoint(stoppedReplicaCfg.PrimaryAddr, stoppedReplicaCfg.CertPEM, stoppedReplicaCfg.ServerName, stoppedReplicaMinTerm)
				}
				replicaClient = rc
				stoppedReplicaCfg = nil
				stoppedReplicaMinTerm = 0
				rc.Start()
			}
			replicaMu.Unlock()
		},
		OnAfterPromote: func(_ uint64) error {
			replicaMu.Lock()
			stoppedReplicaCfg = nil
			stoppedReplicaMinTerm = 0
			replicaMu.Unlock()
			if eng := store.GetEngine(); eng != nil {
				eng.SetLeaseRequired(cfg.LeaseRequired)
			}
			srv.SetReplStreamer(replMgr.ServeReplStream)
			if err := BootstrapDefaultUsers(collectionManager, cfg); err != nil {
				slog.Warn("BootstrapDefaultUsers on promoted primary returned warning", "error", err)
			}
			if cfg.WALArchiveDir != "" || s3Client != nil {
				replMgr.StartPITRArchiver(2 * time.Second)
			}
			replMgr.ArmStrictSync(true)
			return nil
		},
		OnDemote: func() {
			replMgr.ArmStrictSync(false)
			srv.SetReplStreamer(nil)
			if cfg.ReplicaWALArchive {
				if eng := store.GetEngine(); eng != nil {
					eng.SetReplicaWALArchive(true)
				}
				if cfg.WALArchiveDir != "" || s3Client != nil {
					replMgr.StartPITRArchiver(2 * time.Second)
				}
			}
			srv.DisconnectAllClientsForce(100 * time.Millisecond)
		},
		GetReplStatus: func() admin.ReplAdminStatus {
			snap := replMgr.StatusSnapshot()
			out := admin.ReplAdminStatus{
				SyncMode:        snap.SyncMode,
				MinSyncReplicas: snap.MinSyncReplicas,
				SyncTimeoutMs:   snap.SyncTimeoutMs,
				HotWindowMaxMB:  snap.HotWindowMaxMB,
				SnapshotMaxMBps: snap.SnapshotMaxMBps,
				PrimaryLSN:      snap.PrimaryLSN,
				Term:            snap.Term,
				QuorumHealthy:   snap.QuorumHealthy,
				InSyncCount:     snap.InSyncCount,
				ConnectedCount:  snap.ConnectedCount,
				MaxLagLSN:       snap.MaxLagLSN,
				MaxLagMs:        snap.MaxLagMs,
				Replicas:        make([]admin.ReplicaLagStatus, 0, len(snap.Replicas)),
			}
			for _, r := range snap.Replicas {
				out.Replicas = append(out.Replicas, admin.ReplicaLagStatus{
					ReplicaID:     r.ReplicaID,
					RemoteAddr:    r.RemoteAddr,
					AppliedLSN:    r.AppliedLSN,
					LagLSN:        r.LagLSN,
					LagMs:         r.LagMs,
					InSync:        r.InSync,
					Bootstrapping: r.Bootstrapping,
					LastAckAt:     r.LastAckAt,
				})
			}
			return out
		},
		SetReplPolicy: func(syncMode string, minSync int, timeoutMs int64) error {
			return replMgr.SetReplPolicy(syncMode, minSync, time.Duration(timeoutMs)*time.Millisecond)
		},
		SetReplTuning: func(hotWindowMaxMB, snapshotMaxMBps *int64) error {
			if hotWindowMaxMB != nil {
				replMgr.SetHotWindowMaxMB(*hotWindowMaxMB)
			}
			if snapshotMaxMBps != nil {
				replMgr.SetSnapshotMaxMBps(*snapshotMaxMBps)
			}
			return nil
		},
		GetReplicaSelfLag: func() (uint64, float64) {
			replicaMu.Lock()
			rc := replicaClient
			replicaMu.Unlock()
			if rc == nil {
				return 0, 0
			}
			_, _, lagLSN, lagMs := rc.ReplicaSelfLag()
			return lagLSN, lagMs
		},
		OnRepoint: func(primaryAddr, primaryCAPEM, serverName string, minTerm uint64) error {
			replicaMu.Lock()
			defer replicaMu.Unlock()
			if replicaClient != nil {
				return replicaClient.Repoint(primaryAddr, primaryCAPEM, serverName, minTerm)
			}
			rcCfg := repl.ReplicaClientConfig{
				PrimaryAddr:         primaryAddr,
				Username:            cfg.ReplUser,
				Password:            cfg.ReplPassword,
				CertPath:            cfg.ReplCertPath,
				CertPEM:             primaryCAPEM,
				ServerName:          serverName,
				InsecureSkipVerify:  cfg.ReplInsecureSkipVerify,
				MaxReconnectBackoff: cfg.ReplMaxBackoff,
				OnAuthInvalidated:   handler.SyncReplicaAuthState,
				OnSnapshotRestored:  replMgr.ResetArchivedLSN,
			}
			if rcCfg.ServerName == "" && primaryAddr == cfg.PrimaryAddr {
				rcCfg.ServerName = cfg.ReplServerName
			}
			stoppedReplicaCfg = nil
			stoppedReplicaMinTerm = 0
			replicaClient = repl.NewReplicaClient(rcCfg, collectionManager)
			if minTerm > 0 {
				_ = replicaClient.Repoint(primaryAddr, primaryCAPEM, rcCfg.ServerName, minTerm)
			}
			replicaClient.Start()
			return nil
		},
	})
	if err != nil {
		slog.Error("Fatal error starting local /admin control socket", "socket", cfg.AdminSocket, "error", err)
		os.Exit(1)
	}
	if adminCtrl != nil {
		defer func() { _ = adminCtrl.Close() }()
	}

	// --- 5. Optional Prometheus /healthz /readyz Observability Server ---
	var adminSrv *obs.AdminServer
	if cfg.MetricsAddr != "" {
		adminSrv, err = obs.StartAdminServer(cfg.MetricsAddr, func() obs.EngineMetricsSnapshot {
			eng := store.GetEngine()
			if eng == nil {
				return obs.EngineMetricsSnapshot{Ready: false}
			}
			st := eng.Stats()
			var repApplied uint64
			replicaMu.Lock()
			rc := replicaClient
			replicaMu.Unlock()
			if rc != nil {
				repApplied = rc.AppliedLSN()
			}
			susp, _, _ := eng.IsSuspended()
			replSnap := replMgr.StatusSnapshot()
			return obs.EngineMetricsSnapshot{
				Ready:              true,
				Role:               string(eng.Role()),
				ClusterID:          eng.ClusterID(),
				Term:               eng.Term(),
				LastLSN:            eng.LastLSN(),
				ActiveTransactions: int64(transactionManager.ActiveCount()),
				CommitLogEntries:   int(eng.CommitLogSize()),
				DiskUsedBytes:      eng.EffectiveDiskBytes(),
				MemTableBytes:      st.MemTableBytes,
				DiskReadOnly:       st.DiskSpaceConstrained,
				Suspended:          susp,
				Fenced:             eng.IsFenced(),
				FreeDiskBytes:      st.FreeDiskBytes,
				ReplicaAppliedLSN:  repApplied,
				ConnectedReplicas:  replSnap.ConnectedCount,
				ReplMaxLagLSN:      replSnap.MaxLagLSN,
				ReplMaxLagMs:       replSnap.MaxLagMs,
				BlockCacheHits:     st.CacheHits,
				BlockCacheMisses:   st.CacheMisses,
				BlockCacheSize:     st.CacheSizeBytes,
			}
		})
		if err != nil {
			slog.Error("Failed to start observability server", "error", err)
			os.Exit(1)
		}
		defer func() { _ = adminSrv.Close() }()
	}

	// --- 6. Background Idle Memory Cleaner & Monotonic Self-Fence Connection Sweeper ---
	shutdownChan := make(chan struct{})
	var bgWG sync.WaitGroup
	if cfg.LeaseRequired {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if eng := store.GetEngine(); eng != nil && eng.ConsumeSelfFenceTransition() {
						rolledBack := transactionManager.AbortAllActiveCount()
						closedConns := srv.DisconnectAllClients(100 * time.Millisecond)
						slog.Warn("Primary lease expired (-500ms monotonic guard): self-fenced and swept active client sessions",
							"rolled_back_txs", rolledBack,
							"disconnected_clients", closedConns,
							"term", eng.Term(),
						)
					}
				case <-shutdownChan:
					return
				}
			}
		}()
	}
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		checkInterval := 1 * time.Minute
		idleThreshold := 2 * time.Minute
		ticker := time.NewTicker(checkInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				lastActive := lastActivity.Load().(time.Time)
				if time.Since(lastActive) >= idleThreshold {
					debug.FreeOSMemory()
				}
			case <-shutdownChan:
				return
			}
		}
	}()

	// --- 7. Graceful Shutdown ---
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	fmt.Printf("LunaDB v3.3.0 (Pebble LSM + MVCC SI, role=%s) ready on %s!\n", cfg.Role, cfg.Port)
	<-sigChan

	slog.Info("Termination signal received. Starting graceful shutdown...")
	close(shutdownChan)
	bgWG.Wait()

	if adminCtrl != nil {
		_ = adminCtrl.Close()
	}
	if adminSrv != nil {
		_ = adminSrv.Close()
	}
	replicaMu.Lock()
	rc := replicaClient
	replicaClient = nil
	replicaMu.Unlock()
	if rc != nil {
		rc.Close()
	}

	if err := srv.CloseListenerAndDrainClients(); err != nil && !errors.Is(err, net.ErrClosed) {
		slog.Error("Error shutting down TCP listener", "error", err)
	}
	replMgr.Close()
	srv.WaitShutdown()

	transactionManager.StopGC()
	slog.Info("Application exiting cleanly.")
}
