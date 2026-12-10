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
	"path/filepath"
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

// BootstrapDefaultUsers garantiza la creación segura de los usuarios iniciales 'admin' (sin acceso a _system) y 'root'.
func BootstrapDefaultUsers(cm *store.CollectionManager, cfg config.Config) error {
	systemCollection := cm.GetCollection(globalconst.SystemCollectionName)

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

// Server administra el listener TLS, el límite de concurrencia, los deadlines y el apagado ordenado.
type Server struct {
	cfg        config.Config
	cm         *store.CollectionManager
	tm         *store.TransactionManager
	listener   net.Listener
	sem        chan struct{}
	connsMu    sync.Mutex
	activeConn map[net.Conn]struct{}
	connWG     sync.WaitGroup
	closing    atomic.Bool
	acceptDone chan struct{}
}

// NewServer construye un servidor TCP/TLS con semáforo de concurrencia acotado y seguimiento de conexiones activas.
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

// Start inicia el bucle de aceptación resiliente ante errores transitorios.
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
				// Error transitorio (ej. EMFILE): aplicar backoff exponencial sin matar el bucle de aceptación (P1-17).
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

			// Adquirir slot de concurrencia sin bloquear indefinidamente si el servidor se está apagando.
			acquireTimer := time.NewTimer(5 * time.Second)
			select {
			case s.sem <- struct{}{}:
				acquireTimer.Stop()
			case <-acquireTimer.C:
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

	// Desactivar algoritmo de Nagle (TCP_NODELAY) antes del handshake TLS para eliminar Delayed ACK en tramas pequeñas.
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
	h.HandleConnection(conn)
	handler.PutConnectionHandlerToPool(h)
}

// Shutdown cierra el listener, espera a que las conexiones activas drenen hasta ShutdownTimeout
// y fuerza el cierre de sockets ociosos restantes antes de retornar.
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
	// --- 1. Configuración e Inicialización de Logs ---
	_ = godotenv.Load()

	if err := os.MkdirAll("logs", 0750); err != nil {
		slog.Error("Failed to create log directory", "error", err)
		os.Exit(1)
	}
	if err := os.MkdirAll("json", 0750); err != nil {
		slog.Error("Failed to create json directory", "error", err)
		os.Exit(1)
	}
	logFile, err := os.OpenFile("logs/lunadb.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		slog.Error("Failed to open log file", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = logFile.Close()
	}()

	cfg := config.LoadConfig()

	multiWriter := io.MultiWriter(os.Stdout, logFile)
	slog.SetDefault(slog.New(slog.NewJSONHandler(multiWriter, &slog.HandlerOptions{
		AddSource: true,
		Level:     cfg.LogLevel,
	})))
	slog.Info("Logger configured successfully", "level", cfg.LogLevel.String())

	// --- 2. Inicialización del Motor de Disco (Disk-First) ---
	if err := os.MkdirAll("data", 0750); err != nil {
		slog.Error("Fatal: failed to create data directory", "error", err)
		os.Exit(1)
	}

	dbPath := filepath.Join("data", "luna.db")
	if err := store.InitDiskEngine(dbPath, cfg.NumShards); err != nil {
		slog.Error("Fatal error starting Disk Engine", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.CloseDiskEngine(); err != nil {
			slog.Error("Error closing Disk Engine", "error", err)
		}
	}()

	// --- Restauración en el Arranque (Boot-Time Restore) ---
	if cfg.RestoreFile != "" {
		slog.Warn("Boot-time restore requested. Re-sharding data before accepting connections...", "file", cfg.RestoreFile)

		if err := store.UnifiedRestore(cfg.RestoreFile); err != nil {
			slog.Error("Fatal error during boot-time restore", "error", err)
			os.Exit(1)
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
		slog.Info("Boot-time restore completed and backup file renamed", "new_name", processedName)
	}

	collectionManager := store.NewCollectionManager()
	if err := collectionManager.InitializeFromDisk(); err != nil {
		slog.Error("Fatal error initializing collections from disk", "error", err)
		os.Exit(1)
	}

	transactionManager := store.NewTransactionManager(collectionManager)
	transactionManager.StartGC(5*time.Minute, 1*time.Minute)

	// --- 3. Creación de Usuarios por Defecto ---
	if err := BootstrapDefaultUsers(collectionManager, cfg); err != nil {
		slog.Error("Fatal error bootstrapping default users", "error", err)
		os.Exit(1)
	}

	// --- 4. Inicialización del Servidor TLS ---
	cert, err := tls.LoadX509KeyPair("certificates/server.crt", "certificates/server.key")
	if err != nil {
		slog.Error("Failed to load server certificate or key", "error", err)
		os.Exit(1)
	}
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	listener, err := tls.Listen("tcp", cfg.Port, tlsConfig)
	if err != nil {
		slog.Error("Fatal error starting TLS TCP server", "port", cfg.Port, "error", err)
		os.Exit(1)
	}
	slog.Info("TLS TCP server listening securely", "port", cfg.Port)

	srv := NewServer(cfg, collectionManager, transactionManager, listener)
	srv.Start()

	// --- 5. Tareas en Segundo Plano ---
	shutdownChan := make(chan struct{})
	var bgWG sync.WaitGroup
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		checkInterval := 1 * time.Minute
		idleThreshold := 2 * time.Minute
		ticker := time.NewTicker(checkInterval)
		defer ticker.Stop()
		slog.Info("Starting idle memory cleaner", "check_interval", checkInterval.String(), "idle_threshold", idleThreshold.String())
		for {
			select {
			case <-ticker.C:
				lastActive := lastActivity.Load().(time.Time)
				if time.Since(lastActive) >= idleThreshold {
					slog.Info("Inactivity detected, requesting Go runtime to release OS memory...")
					debug.FreeOSMemory()
				}
			case <-shutdownChan:
				slog.Info("Idle memory cleaner stopped.")
				return
			}
		}
	}()

	// --- 6. Graceful Shutdown ---
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	fmt.Println("LunaDB Disk-First Engine initialized. ACID-compliant and ready to accept connections!")
	<-sigChan

	slog.Info("Termination signal received. Starting graceful shutdown...")
	close(shutdownChan)
	bgWG.Wait()

	if err := srv.Shutdown(); err != nil && !errors.Is(err, net.ErrClosed) {
		slog.Error("Error shutting down TCP listener", "error", err)
	} else {
		slog.Info("TCP server stopped cleanly.")
	}

	transactionManager.StopGC()
	slog.Info("Application exiting cleanly.")
}
