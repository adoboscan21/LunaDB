package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/config"
	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/obs"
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
		hashedPassword, err := handler.HashPassword(cfg.DefaultAdminPassword)
		if err != nil {
			return fmt.Errorf("failed to hash default admin password: %w", err)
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
		hashedPassword, err := handler.HashPassword(cfg.DefaultRootPassword)
		if err != nil {
			return fmt.Errorf("failed to hash default root password: %w", err)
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

	return nil
}

// Server manages the TLS listener, non-blocking concurrency admission, connection deadlines, and graceful draining.
type Server struct {
	cfg          config.Config
	cm           *store.CollectionManager
	tm           *store.TransactionManager
	replStreamer func(conn net.Conn, fromLSN uint64, replicaID string) error
	listener     net.Listener
	sem          chan struct{}
	connsMu      sync.Mutex
	activeConn   map[net.Conn]struct{}
	connWG       sync.WaitGroup
	closing      atomic.Bool
	acceptDone   chan struct{}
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
		acceptDone: make(chan struct{}),
	}
}

// SetReplStreamer configures the optional Primary->Replica WAL streaming handler.
func (s *Server) SetReplStreamer(fn func(conn net.Conn, fromLSN uint64, replicaID string) error) {
	s.replStreamer = fn
}

// Start runs the resilient accept loop with zero head-of-line blocking under saturation.
func (s *Server) Start() {
	go func() {
		defer close(s.acceptDone)
		var tempDelay time.Duration

		for {
			conn, err := s.listener.Accept()
			if err != nil {
				if s.closing.Load() || errors.Is(err, net.ErrClosed) {
					slog.Info("Network listener closed, stopping connection acceptance.")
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
			go s.serveConn(conn)
		}
	}()
}

func (s *Server) serveConn(conn net.Conn) {
	defer func() {
		s.connsMu.Lock()
		delete(s.activeConn, conn)
		s.connsMu.Unlock()
		<-s.sem
		s.connWG.Done()
	}()

	// Disable Nagle's algorithm (TCP_NODELAY) before TLS handshake to eliminate Delayed ACK stalls.
	if tlsConn, ok := conn.(*tls.Conn); ok {
		if tcpConn, okTCP := tlsConn.NetConn().(*net.TCPConn); okTCP {
			_ = tcpConn.SetNoDelay(true)
		}
		handshakeTimeout := s.cfg.TLSHandshakeTimeout
		if handshakeTimeout <= 0 {
			handshakeTimeout = 10 * time.Second
		}
		_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := tlsConn.Handshake(); err != nil {
			slog.Warn("TLS handshake failed", "remote_addr", conn.RemoteAddr(), "error", err)
			_ = conn.Close()
			return
		}
		_ = tlsConn.SetDeadline(time.Time{})
	} else if tcpConn, okTCP := conn.(*net.TCPConn); okTCP {
		_ = tcpConn.SetNoDelay(true)
	}

	h := handler.GetConnectionHandlerFromPool(
		s.cm,
		s.tm,
		activityTracker{},
		conn,
	)
	h.Timeouts = handler.ConnectionTimeouts{
		ReadTimeout:  s.cfg.ReadTimeout,
		WriteTimeout: s.cfg.WriteTimeout,
		IdleTimeout:  s.cfg.IdleTimeout,
	}
	h.ReplStreamer = s.replStreamer
	h.HandleConnection(conn)
	handler.PutConnectionHandlerToPool(h)
}

// Shutdown closes the listener, drains active connections up to ShutdownTimeout, and closes remaining sockets.
func (s *Server) Shutdown() error {
	s.closing.Store(true)
	closeErr := s.listener.Close()
	<-s.acceptDone

	doneCh := make(chan struct{})
	go func() {
		s.connWG.Wait()
		close(doneCh)
	}()

	timeout := s.cfg.ShutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	select {
	case <-doneCh:
		slog.Info("All active client connections drained cleanly.")
	case <-time.After(timeout):
		slog.Warn("Shutdown timeout reached; closing remaining idle/active connections...", "timeout", timeout)
		s.connsMu.Lock()
		for c := range s.activeConn {
			_ = c.Close()
		}
		s.connsMu.Unlock()
		<-doneCh
	}

	return closeErr
}

func main() {
	// --- 1. Configuration & Rotating Structured Logger ---
	_ = godotenv.Load()
	cfg := config.LoadConfig()

	if err := os.MkdirAll("logs", 0750); err != nil {
		slog.Error("Failed to create log directory", "error", err)
		os.Exit(1)
	}
	if err := os.MkdirAll("json", 0750); err != nil {
		slog.Error("Failed to create json directory", "error", err)
		os.Exit(1)
	}
	logWriter, err := obs.NewRotatingFileWriter("logs/lunadb.log", cfg.LogMaxSizeMB<<20, cfg.LogMaxBackups)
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
	slog.Info("Logger configured successfully", "level", cfg.LogLevel.String(), "version", "2.0.0")

	handler.ConfigureQueryRuntime(cfg.MaxQueryMemoryMB<<20, cfg.MaxQueryDuration, cfg.SlowQueryThreshold)
	handler.ConfigureAuthRuntime(cfg.AuthCacheTTL, cfg.TokenSecret)

	// --- 2. Initialize Pebble v2 LSM Storage Engine ---
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "data"
	}
	if err := os.MkdirAll(dataDir, 0750); err != nil {
		slog.Error("Fatal: failed to create data directory", "dir", dataDir, "error", err)
		os.Exit(1)
	}

	replMgr := repl.NewManager(cfg.ReplSyncMode, cfg.ReplSyncTimeout, cfg.WALArchiveDir)
	defer replMgr.Close()

	engOpts := store.EngineOptions{
		DataDir:            dataDir,
		CacheSizeBytes:     cfg.CacheSizeMB << 20,
		MemTableSizeBytes:  uint64(cfg.MemTableSizeMB) << 20,
		MaxOpenFiles:       cfg.MaxOpenFiles,
		MinFreeDiskBytes:   cfg.MinFreeDiskMB << 20,
		Role:               store.NodeRole(cfg.Role),
		ReplicationEnabled: cfg.ReplEnabled || cfg.WALArchiveDir != "",
		WALArchiveDir:      cfg.WALArchiveDir,
		OnReplCommit:       replMgr.OnCommitHook,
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

	// --- Boot-Time Restore (with optional PITR target) ---
	if cfg.RestoreFile != "" {
		slog.Warn("Boot-time restore requested before accepting connections", "file", cfg.RestoreFile)
		var restoreOpts store.RestoreOptions
		if cfg.WALArchiveDir != "" && (cfg.RestoreTargetTime != "" || cfg.RestoreTargetLSN > 0) {
			restoreOpts = store.RestoreOptions{
				WALArchiveDir: cfg.WALArchiveDir,
				TargetLSN:     cfg.RestoreTargetLSN,
			}
			if cfg.RestoreTargetTime != "" {
				tParsed, parseErr := time.Parse(time.RFC3339Nano, cfg.RestoreTargetTime)
				if parseErr != nil {
					slog.Error("Invalid LUNADB_RESTORE_TARGET_TIME (expected RFC3339)", "value", cfg.RestoreTargetTime, "error", parseErr)
					os.Exit(1)
				}
				restoreOpts.TargetTime = tParsed
			}
		}

		if err := store.RestoreBackup(cfg.RestoreFile, restoreOpts); err != nil {
			slog.Error("Fatal error during boot-time restore", "error", err)
			os.Exit(1)
		}
		if eng := store.GetEngine(); eng != nil {
			eng.SetReplCommitHook(replMgr.OnCommitHook)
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
	collectionManager.StartTTLWorker(30 * time.Second)
	defer collectionManager.StopTTLWorker()

	transactionManager := store.NewTransactionManager(collectionManager)
	transactionManager.StartGC(5*time.Minute, 1*time.Minute)

	// --- 3. Default Users (Primary) or Streaming Pull Loop (Replica) ---
	var replicaClient *repl.ReplicaClient
	if store.NodeRole(cfg.Role) == store.RoleReplica {
		if cfg.PrimaryAddr != "" {
			replicaClient = repl.NewReplicaClient(repl.ReplicaClientConfig{
				PrimaryAddr:        cfg.PrimaryAddr,
				Username:           cfg.ReplUser,
				Password:           cfg.ReplPassword,
				CertPath:           cfg.ReplCertPath,
				InsecureSkipVerify: cfg.ReplInsecureSkipVerify,
				OnAuthInvalidated:  handler.BumpAuthGeneration,
			}, collectionManager)
			replicaClient.Start()
			defer replicaClient.Close()
		} else {
			slog.Warn("Node started in replica role without LUNADB_PRIMARY_ADDR configured")
		}
	} else {
		if err := BootstrapDefaultUsers(collectionManager, cfg); err != nil {
			slog.Error("Fatal error bootstrapping default users", "error", err)
			os.Exit(1)
		}
		if cfg.WALArchiveDir != "" {
			replMgr.StartPITRArchiver(2 * time.Second)
		}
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
	listener, err := tls.Listen("tcp", cfg.Port, tlsConfig)
	if err != nil {
		slog.Error("Fatal error starting TLS TCP server", "port", cfg.Port, "error", err)
		os.Exit(1)
	}
	slog.Info("TLS TCP server listening securely", "port", cfg.Port, "role", cfg.Role)

	srv := NewServer(cfg, collectionManager, transactionManager, listener)
	if store.NodeRole(cfg.Role) == store.RolePrimary {
		srv.SetReplStreamer(replMgr.ServeReplStream)
	}
	srv.Start()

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
			if replicaClient != nil {
				repApplied = replicaClient.AppliedLSN()
			}
			return obs.EngineMetricsSnapshot{
				Ready:              true,
				Role:               string(eng.Role()),
				ClusterID:          eng.ClusterID(),
				LastLSN:            eng.LastLSN(),
				ActiveTransactions: int64(transactionManager.ActiveCount()),
				CommitLogEntries:   int(eng.CommitLogSize()),
				DiskReadOnly:       st.DiskSpaceConstrained,
				FreeDiskBytes:      st.FreeDiskBytes,
				ReplicaAppliedLSN:  repApplied,
				ConnectedReplicas:  replMgr.ConnectedReplicaCount(),
			}
		})
		if err != nil {
			slog.Error("Failed to start observability server", "error", err)
			os.Exit(1)
		}
		defer func() { _ = adminSrv.Close() }()
	}

	// --- 6. Background Idle Memory Cleaner ---
	shutdownChan := make(chan struct{})
	var bgWG sync.WaitGroup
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
	fmt.Printf("LunaDB v2.0.0 (Pebble LSM + MVCC SI, role=%s) ready on %s!\n", cfg.Role, cfg.Port)
	<-sigChan

	slog.Info("Termination signal received. Starting graceful shutdown...")
	close(shutdownChan)
	bgWG.Wait()

	if adminSrv != nil {
		_ = adminSrv.Close()
	}
	if replicaClient != nil {
		replicaClient.Close()
	}
	replMgr.Close()

	if err := srv.Shutdown(); err != nil && !errors.Is(err, net.ErrClosed) {
		slog.Error("Error shutting down TCP listener", "error", err)
	} else {
		slog.Info("TCP server stopped cleanly.")
	}

	transactionManager.StopGC()
	slog.Info("Application exiting cleanly.")
}
