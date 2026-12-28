package handler

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"time"

	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

type ActivityUpdater interface {
	UpdateActivity()
}

// ConnectionTimeouts configures per-connection network deadlines against Slowloris and hung sockets.
type ConnectionTimeouts struct {
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
}

func defaultConnectionTimeouts() ConnectionTimeouts {
	return ConnectionTimeouts{
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  5 * time.Minute,
	}
}

const (
	defaultPreAuthTimeout = 10 * time.Second
	maxPreAuthCommands    = 8
	connBufSize           = 16 * 1024
)

var (
	connBufReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, connBufSize) },
	}
	connBufWriterPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, connBufSize) },
	}
)

// bufferedConn preserves any already-buffered pipelined bytes when upgrading a connection to Watch or ReplStream.
// detachBufferedConn copies buffered bytes out of the pooled bufio.Reader so upgrade goroutines never race
// with bufio.Reader pool reuse after HandleConnection returns.
type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (bc *bufferedConn) Read(p []byte) (int, error) {
	return bc.r.Read(p)
}

func (h *ConnectionHandler) detachBufferedConn(conn net.Conn) net.Conn {
	if h.br == nil {
		return conn
	}
	n := h.br.Buffered()
	if n <= 0 {
		return conn
	}
	pending := make([]byte, n)
	readN, _ := io.ReadFull(h.br, pending)
	if readN <= 0 {
		return conn
	}
	return &bufferedConn{Conn: conn, r: io.MultiReader(bytes.NewReader(pending[:readN]), conn)}
}

// wireReader wraps the pooled bufio.Reader while enforcing a single per-command absolute ReadDeadline on conn
// and tracking framing errors so HandleConnection closes desynced sockets.
type wireReader struct {
	conn net.Conn
	r    io.Reader
	err  error
}

func (wr *wireReader) reset(conn net.Conn, r io.Reader, readTimeout time.Duration) {
	wr.conn = conn
	wr.r = r
	wr.err = nil
	if conn != nil && readTimeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
	}
}

func (wr *wireReader) Read(p []byte) (int, error) {
	if wr.err != nil {
		return 0, wr.err
	}
	n, err := wr.r.Read(p)
	if err != nil && (n == 0 || !errors.Is(err, io.EOF)) {
		wr.err = err
	}
	return n, err
}

func (wr *wireReader) markErr(err error) {
	if err != nil && wr.err == nil {
		wr.err = err
	}
}

func recordWireError(r io.Reader, err error) {
	if wr, ok := r.(*wireReader); ok {
		wr.markErr(err)
	}
}

// ConnectionHandler manages a single client connection, including authentication, permissions, and active TX.
type ConnectionHandler struct {
	CollectionManager         *store.CollectionManager
	ActivityUpdater           ActivityUpdater
	IsAuthenticated           bool
	AuthenticatedUser         string
	AuthGeneration            uint64
	AuthViaToken              bool
	AuthenticatedPasswordHash string
	TokenExpiresAt            time.Time
	IsLocalhostConn      bool
	IsRoot               bool
	Permissions          map[string]string
	TransactionManager   *store.TransactionManager
	CurrentTransactionID string
	Timeouts             ConnectionTimeouts
	ProtocolVersion       int
	Capabilities          map[string]bool
	ReplStreamer          func(conn net.Conn, fromLSN uint64, replicaID string) error
	br                    *bufio.Reader
	bw                    *bufio.Writer
	writeErr              error
	wr                    wireReader
	sessionCheckedThisCmd bool
}

var connectionHandlerPool = sync.Pool{
	New: func() any {
		return &ConnectionHandler{
			Permissions:     make(map[string]string),
			Capabilities:    make(map[string]bool),
			Timeouts:        defaultConnectionTimeouts(),
			ProtocolVersion: 0,
		}
	},
}

// Reset clears the handler's state for reuse from the pool.
func (h *ConnectionHandler) Reset() {
	h.CollectionManager = nil
	h.ActivityUpdater = nil
	h.IsAuthenticated = false
	h.AuthenticatedUser = ""
	h.AuthGeneration = 0
	h.AuthViaToken = false
	h.AuthenticatedPasswordHash = ""
	h.TokenExpiresAt = time.Time{}
	h.IsLocalhostConn = false
	h.IsRoot = false
	if h.Permissions == nil {
		h.Permissions = make(map[string]string)
	} else {
		clear(h.Permissions)
	}
	if h.Capabilities == nil {
		h.Capabilities = make(map[string]bool)
	} else {
		clear(h.Capabilities)
	}
	h.ProtocolVersion = 0
	h.ReplStreamer = nil
	h.TransactionManager = nil
	h.CurrentTransactionID = ""
	h.Timeouts = defaultConnectionTimeouts()
	h.br = nil
	h.bw = nil
	h.writeErr = nil
	h.wr = wireReader{}
	h.sessionCheckedThisCmd = false
}

// GetConnectionHandlerFromPool retrieves a handler from the pool and initializes it.
func GetConnectionHandlerFromPool(
	colManager *store.CollectionManager,
	txManager *store.TransactionManager,
	updater ActivityUpdater,
	conn net.Conn,
) *ConnectionHandler {
	h := connectionHandlerPool.Get().(*ConnectionHandler)

	isLocal := false
	if conn != nil && conn.RemoteAddr() != nil {
		if host, _, err := net.SplitHostPort(conn.RemoteAddr().String()); err == nil {
			if host == "127.0.0.1" || host == "::1" || host == "localhost" {
				isLocal = true
			}
		}
	}

	h.CollectionManager = colManager
	h.TransactionManager = txManager
	h.ActivityUpdater = updater
	h.IsLocalhostConn = isLocal
	if h.Permissions == nil {
		h.Permissions = make(map[string]string)
	}
	if h.Timeouts.ReadTimeout <= 0 && h.Timeouts.WriteTimeout <= 0 && h.Timeouts.IdleTimeout <= 0 {
		h.Timeouts = defaultConnectionTimeouts()
	}

	return h
}

// PutConnectionHandlerToPool returns a handler to the pool after rolling back any abandoned TX.
func PutConnectionHandlerToPool(h *ConnectionHandler) {
	if h.CurrentTransactionID != "" && h.TransactionManager != nil {
		slog.Warn("Connection closed mid-transaction, rolling back", "txID", h.CurrentTransactionID)
		_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
	}
	h.Reset()
	connectionHandlerPool.Put(h)
}

func (h *ConnectionHandler) flushBufferedResponse(conn net.Conn) {
	if conn == nil || h.bw == nil {
		return
	}
	if h.Timeouts.WriteTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(h.Timeouts.WriteTimeout))
	}
	if err := h.bw.Flush(); err != nil {
		h.writeErr = err
		slog.Error("Failed to flush response to client", "remote_addr", remoteAddrString(conn), "error", err)
	}
}

func (h *ConnectionHandler) writeResponse(conn net.Conn, status protocol.ResponseStatus, msg string, data []byte) {
	if conn == nil {
		return
	}
	if _, err := protocol.CheckUint32Limit(len(data), protocol.MaxBytesLen, "response payload"); err != nil {
		slog.Error("Refusing to write oversized wire frame", "remote_addr", remoteAddrString(conn), "bytes", len(data), "max", protocol.MaxBytesLen)
		status = protocol.StatusError
		msg = fmt.Sprintf("ERROR: response payload (%d bytes) exceeds maximum wire frame size (%d bytes)", len(data), protocol.MaxBytesLen)
		data = nil
	}
	if h.Timeouts.WriteTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(h.Timeouts.WriteTimeout))
	}
	if h.bw != nil {
		if err := protocol.WriteResponse(h.bw, status, msg, data); err != nil {
			h.writeErr = err
			slog.Error("Failed to write buffered response to client", "remote_addr", remoteAddrString(conn), "error", err)
			return
		}
		if err := h.bw.Flush(); err != nil {
			h.writeErr = err
			slog.Error("Failed to flush response to client", "remote_addr", remoteAddrString(conn), "error", err)
		}
		return
	}
	if err := protocol.WriteResponse(conn, status, msg, data); err != nil {
		h.writeErr = err
		slog.Error("Failed to write response to client", "remote_addr", remoteAddrString(conn), "error", err)
	}
}

func remoteAddrString(conn net.Conn) string {
	if conn == nil || conn.RemoteAddr() == nil {
		return "unknown"
	}
	return conn.RemoteAddr().String()
}

// HandleConnection is the main loop for processing commands from a single TCP/TLS connection.
func (h *ConnectionHandler) HandleConnection(conn net.Conn) {
	defer conn.Close()
	defer func() {
		if rec := recover(); rec != nil {
			slog.Error("Recovered from unexpected panic in connection handler",
				"remote_addr", remoteAddrString(conn),
				"user", h.AuthenticatedUser,
				"panic", rec,
				"stack", string(debug.Stack()),
			)
			h.writeResponse(conn, protocol.StatusError, "Internal server error", nil)
		}
	}()

	remoteAddr := remoteAddrString(conn)
	obs.Global.TotalConnections.Add(1)
	obs.Global.ActiveConnections.Add(1)
	defer obs.Global.ActiveConnections.Add(-1)
	slog.Info("New client connected", "remote_addr", remoteAddr, "is_localhost", h.IsLocalhostConn)

	br := connBufReaderPool.Get().(*bufio.Reader)
	br.Reset(conn)
	bw := connBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(conn)
	h.br = br
	h.bw = bw
	defer func() {
		h.br = nil
		h.bw = nil
		br.Reset(nil)
		bw.Reset(nil)
		connBufReaderPool.Put(br)
		connBufWriterPool.Put(bw)
	}()

	idleWait := h.Timeouts.IdleTimeout
	if idleWait <= 0 {
		idleWait = h.Timeouts.ReadTimeout
	}
	preAuthCmdCount := 0

	for {
		h.sessionCheckedThisCmd = false
		wait := idleWait
		if !h.IsAuthenticated {
			if wait <= 0 || wait > defaultPreAuthTimeout {
				wait = defaultPreAuthTimeout
			}
		}
		if wait > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(wait))
		}

		cmdByte, err := br.ReadByte()
		cmdType := protocol.CommandType(cmdByte)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				slog.Info("Client disconnected", "remote_addr", remoteAddr)
			} else {
				slog.Warn("Closing connection due to command read failure", "remote_addr", remoteAddr, "error", err)
			}
			return
		}

		if h.ActivityUpdater != nil {
			h.ActivityUpdater.UpdateActivity()
		}

		if !protocol.IsValidCommandType(cmdType) {
			slog.Warn("Closing connection due to unknown command type", "command_type", cmdType, "remote_addr", remoteAddr)
			h.writeResponse(conn, protocol.StatusBadCommand, fmt.Sprintf("BAD COMMAND: Unknown command type %d", cmdType), nil)
			return
		}

		obs.Global.TotalCommands.Add(1)

		// Mandatory CmdHello v3 Handshake: reject every command before protocol v3 negotiation.
		if h.ProtocolVersion != 3 && cmdType != protocol.CmdHello {
			slog.Warn("Closing connection: CmdHello v3 handshake required", "remote_addr", remoteAddr, "command_type", cmdType)
			h.writeStructuredError(conn, protocol.StatusBadCommand, protocol.ErrCodeBadCommand, "PROTOCOL_ERROR: CmdHello v3 handshake required", false, nil)
			return
		}

		// Pre-Auth Barrier: ONLY CmdHello, CmdAuthenticate, and CmdAuthToken are permitted before authentication.
		if !h.IsAuthenticated {
			if cmdType != protocol.CmdAuthenticate && cmdType != protocol.CmdAuthToken && cmdType != protocol.CmdHello {
				slog.Warn("Closing connection on pre-authentication command attempt", "remote_addr", remoteAddr, "command_type", cmdType)
				h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Please authenticate first.", nil)
				return
			}
			preAuthCmdCount++
			if preAuthCmdCount > maxPreAuthCommands {
				slog.Warn("Closing connection due to excessive pre-authentication commands", "remote_addr", remoteAddr, "count", preAuthCmdCount)
				h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Too many pre-authentication commands.", nil)
				return
			}
		}

		cmdReadTimeout := h.Timeouts.ReadTimeout
		if !h.IsAuthenticated && (cmdReadTimeout <= 0 || cmdReadTimeout > defaultPreAuthTimeout) {
			cmdReadTimeout = defaultPreAuthTimeout
		}
		h.wr.reset(conn, br, cmdReadTimeout)
		wr := &h.wr

		if cmdType == protocol.CmdHello {
			if eng := store.GetEngine(); eng != nil {
				if rlErr := eng.CheckRateLimit(); rlErr != nil {
					if dErr := protocol.DiscardCommandPayload(wr, cmdType); dErr != nil {
						slog.Warn("Closing connection due to HELLO read error during rate limit", "remote_addr", remoteAddr, "error", dErr)
						return
					}
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", rlErr), rlErr)
					if !h.IsAuthenticated {
						return
					}
					continue
				}
			}
			h.handleHello(wr, conn)
			if wr.err != nil {
				slog.Warn("Closing connection after malformed HELLO payload", "remote_addr", remoteAddr, "error", wr.err)
				return
			}
			continue
		}

		// Suspension & rate-limit gate: allow CmdHello above so clients negotiate structured_errors,
		// then reject commands immediately if the instance is suspended (allowing replication auth/streaming
		// during graceful 'draining' so replicas finish catching up before failover promotion).
		if eng := store.GetEngine(); eng != nil {
			if suspErr := eng.CheckActive(); suspErr != nil {
				_, suspReason, _ := eng.IsSuspended()
				allowDuringDrain := suspReason == "draining" &&
					(cmdType == protocol.CmdAuthenticate || cmdType == protocol.CmdAuthToken || cmdType == protocol.CmdReplStream)
				if !allowDuringDrain {
					if h.CurrentTransactionID != "" && h.TransactionManager != nil {
						_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
						h.CurrentTransactionID = ""
					}
					_ = protocol.DiscardCommandPayload(wr, cmdType)
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", suspErr), suspErr)
					return
				}
			}
		}

		if cmdType == protocol.CmdAuthenticate {
			h.handleAuthenticate(wr, conn)
			if wr.err != nil {
				slog.Warn("Closing connection after malformed AUTH payload", "remote_addr", remoteAddr, "error", wr.err)
				return
			}
			if h.IsAuthenticated {
				preAuthCmdCount = 0
			}
			continue
		}

		if cmdType == protocol.CmdAuthToken {
			h.handleAuthToken(wr, conn)
			if wr.err != nil {
				slog.Warn("Closing connection after malformed AUTH_TOKEN payload", "remote_addr", remoteAddr, "error", wr.err)
				return
			}
			if h.IsAuthenticated {
				preAuthCmdCount = 0
			}
			continue
		}

		// Verificar vigencia de la sesión del usuario autenticado (revocación inmediata si fue borrado/actualizado).
		if !h.refreshAuthenticatedSession() {
			if h.CurrentTransactionID != "" && h.TransactionManager != nil {
				_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
				h.CurrentTransactionID = ""
			}
			_ = protocol.DiscardCommandPayload(wr, cmdType)
			slog.Warn("Closing invalidated user session", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
			h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Session invalidated.", nil)
			return
		}
		h.sessionCheckedThisCmd = true

		// Primary fencing gate: reject both reads and writes on a self-fenced primary (ERR_FENCED_PRIMARY)
		// and close the socket immediately so persistent L4 clients reconnect through lunadb-proxy to the new primary.
		if cmdType != protocol.CmdTokenIssue && cmdType != protocol.CmdRollback {
			if eng := store.GetEngine(); eng != nil {
				var fenceErr error
				_, suspReason, _ := eng.IsSuspended()
				if suspReason == "draining" &&
					(cmdType == protocol.CmdAuthenticate || cmdType == protocol.CmdAuthToken || cmdType == protocol.CmdReplStream) {
					if eng.IsFenced() {
						fenceErr = store.ErrFencedPrimary
					}
				} else {
					fenceErr = eng.CheckReadable()
				}
				if fenceErr != nil {
					if h.CurrentTransactionID != "" && h.TransactionManager != nil {
						_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
						h.CurrentTransactionID = ""
					}
					_ = protocol.DiscardCommandPayload(wr, cmdType)
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", fenceErr), fenceErr)
					return
				}
			}
		}

		// Framing-safe dynamic ops/sec rate-limiter: consumes the exact command payload before returning
		// ERR_RATE_LIMITED (retryable=true) so the persistent TLS connection stays 100% synchronized.
		// CmdRollback and CmdReplStream are exempted so aborting TXs and draining replicas are never blocked by ops/sec quotas.
		if cmdType != protocol.CmdRollback && cmdType != protocol.CmdReplStream {
			if eng := store.GetEngine(); eng != nil {
				if rlErr := eng.CheckRateLimit(); rlErr != nil {
					if dErr := protocol.DiscardCommandPayload(wr, cmdType); dErr != nil {
						slog.Warn("Closing connection due to payload read error during rate limit", "remote_addr", remoteAddr, "error", dErr)
						return
					}
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", rlErr), rlErr)
					continue
				}
			}
		}

		cmdStart := time.Now()
		switch cmdType {
		case protocol.CmdCommit:
			h.HandleCommit(wr, conn)
		case protocol.CmdRollback:
			h.handleRollback(wr, conn)
		case protocol.CmdCollectionCreate:
			h.HandleCollectionCreate(wr, conn)
		case protocol.CmdCollectionDelete:
			h.HandleCollectionDelete(wr, conn)
		case protocol.CmdCollectionList:
			h.handleCollectionList(wr, conn)
		case protocol.CmdCollectionIndexDelete:
			h.HandleCollectionIndexDelete(wr, conn)
		case protocol.CmdCollectionIndexList:
			h.handleCollectionIndexList(wr, conn)
		case protocol.CmdCollectionItemSet:
			h.HandleCollectionItemSet(wr, conn)
		case protocol.CmdCollectionItemSetMany:
			h.HandleCollectionItemSetMany(wr, conn)
		case protocol.CmdCollectionItemDeleteMany:
			h.HandleCollectionItemDeleteMany(wr, conn)
		case protocol.CmdCollectionItemGet:
			h.handleCollectionItemGet(wr, conn)
		case protocol.CmdCollectionItemGetMany:
			h.handleCollectionItemGetMany(wr, conn)
		case protocol.CmdCollectionItemDelete:
			h.HandleCollectionItemDelete(wr, conn)
		case protocol.CmdCollectionItemList:
			h.handleCollectionItemList(wr, conn)
		case protocol.CmdCollectionItemUpdateMany:
			h.HandleCollectionItemUpdateMany(wr, conn)
		case protocol.CmdCollectionQuery:
			h.handleCollectionQuery(wr, conn)
		case protocol.CmdChangeUserPassword:
			h.HandleChangeUserPassword(wr, conn)
		case protocol.CmdUserCreate:
			h.HandleUserCreate(wr, conn)
		case protocol.CmdUserUpdate:
			h.HandleUserUpdate(wr, conn)
		case protocol.CmdUserDelete:
			h.HandleUserDelete(wr, conn)
		case protocol.CmdBackup:
			h.handleBackup(wr, conn)
		case protocol.CmdRestore:
			h.HandleRestore(wr, conn)
		case protocol.CmdCollectionUpdateWhere:
			h.HandleCollectionUpdateWhere(wr, conn)
		case protocol.CmdCollectionDeleteWhere:
			h.HandleCollectionDeleteWhere(wr, conn)
		case protocol.CmdIndexCreateEx:
			h.HandleIndexCreateEx(wr, conn)
		case protocol.CmdCollectionSchemaSet:
			h.HandleCollectionSchemaSet(wr, conn)
		case protocol.CmdCollectionSchemaGet:
			h.handleCollectionSchemaGet(wr, conn)
		case protocol.CmdBeginEx:
			h.handleBeginEx(wr, conn)
		case protocol.CmdTokenIssue:
			h.handleTokenIssue(wr, conn)
		case protocol.CmdAnalyze:
			h.HandleAnalyze(wr, conn)
		case protocol.CmdCompact:
			h.HandleCompact(wr, conn)
		case protocol.CmdReplStream:
			if h.handleReplStream(wr, conn) {
				return
			}
		case protocol.CmdCollectionItemMutate:
			h.HandleCollectionItemMutate(wr, conn)
		case protocol.CmdWatch:
			if h.HandleWatch(wr, conn) {
				return
			}
		case protocol.CmdRollupCreate:
			h.HandleRollupCreate(wr, conn)
		case protocol.CmdRollupList:
			h.handleRollupList(wr, conn)
		case protocol.CmdRollupDelete:
			h.HandleRollupDelete(wr, conn)
		case protocol.CmdRollupQuery:
			h.handleRollupQuery(wr, conn)
		default:
			slog.Warn("Received unhandled command type", "command_type", cmdType, "remote_addr", remoteAddr)
			h.writeResponse(conn, protocol.StatusBadCommand, fmt.Sprintf("BAD COMMAND: Unhandled command type %d", cmdType), nil)
			return
		}
		if cmdType != protocol.CmdReplStream && cmdType != protocol.CmdWatch && cmdType != protocol.CmdHello {
			obs.Global.OpLatency.Observe(time.Since(cmdStart))
		}

		// Si ocurrió cualquier error de lectura de payload / framing o escritura, cerramos la conexión para impedir desincronización TCP (P1-09).
		if h.writeErr != nil {
			slog.Warn("Closing connection due to wire write error", "remote_addr", remoteAddr, "command_type", cmdType, "error", h.writeErr)
			return
		}
		if wr.err != nil {
			slog.Warn("Closing connection due to wire framing error", "remote_addr", remoteAddr, "command_type", cmdType, "error", wr.err)
			return
		}
	}
}
