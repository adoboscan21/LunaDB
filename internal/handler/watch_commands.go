package handler

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/cdc"
	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

// WatchFrameWriteTimeout bounds per-chunk socket writes on Change Streams so frozen slow consumers
// are disconnected cleanly without buffering events in RAM (default 20s per blueprint).
var WatchFrameWriteTimeout = 20 * time.Second

// HandleWatch (CmdWatch = 39) upgrades an authenticated connection into a demand-driven Change Stream.
// Returns true when the connection has entered streaming mode and must close upon return.
func (h *ConnectionHandler) HandleWatch(r io.Reader, conn net.Conn) bool {
	optsBytes, err := protocol.ReadWatchCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid WATCH command format", nil)
		return true
	}
	if h.CurrentTransactionID != "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Cannot open WATCH stream while a transaction is active on this connection", nil)
		return false
	}

	var opts cdc.WatchOptions
	if len(optsBytes) > 0 {
		if uErr := bson.Unmarshal(optsBytes, &opts); uErr != nil {
			h.writeResponse(conn, protocol.StatusBadRequest, "Invalid WATCH options BSON payload", nil)
			return false
		}
	}

	// Validate explicit collection filters against collection naming and read permissions upfront.
	for _, col := range opts.Collections {
		if err := ValidateUserCollectionName(col); err != nil {
			h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
			return false
		}
		if !h.hasPermission(col, globalconst.PermissionRead) {
			h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No read permission for '%s'", col), nil)
			return false
		}
	}

	eng := store.GetEngine()
	if eng == nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Storage engine unavailable.", nil)
		return false
	}
	if acqErr := eng.TryAcquireWatchStream(); acqErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", acqErr), acqErr)
		return false
	}
	defer eng.ReleaseWatchStream()

	cur, curErr := cdc.OpenCursor(eng, h.CollectionManager, opts)
	if curErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", curErr), curErr)
		return false
	}

	hbInterval := 15 * time.Second
	if opts.HeartbeatMs > 0 {
		d := time.Duration(opts.HeartbeatMs) * time.Millisecond
		if d < 100*time.Millisecond {
			d = 100 * time.Millisecond
		}
		if d > 30*time.Second {
			d = 30 * time.Second
		}
		hbInterval = d
	}

	var maxAwaitTimer *time.Timer
	var maxAwaitCh <-chan time.Time
	if opts.MaxAwaitMs > 0 {
		maxAwaitTimer = time.NewTimer(time.Duration(opts.MaxAwaitMs) * time.Millisecond)
		defer maxAwaitTimer.Stop()
		maxAwaitCh = maxAwaitTimer.C
	}

	initTerm, initLSN := cur.LastTermAndLSN()
	ackRaw, mErr := bson.Marshal(bson.M{
		"resume_token": cur.ResumeToken(),
		"term":         initTerm,
		"lsn":          initLSN,
	})
	if mErr != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to encode WATCH handshake", nil)
		return false
	}

	writeTO := WatchFrameWriteTimeout
	if writeTO <= 0 {
		writeTO = 20 * time.Second
	}
	prevWriteTO := h.Timeouts.WriteTimeout
	h.Timeouts.WriteTimeout = writeTO
	h.writeResponse(conn, protocol.StatusOk, "OK: Change stream active", ackRaw)
	h.Timeouts.WriteTimeout = prevWriteTO
	if h.writeErr != nil {
		return true
	}

	watchConn := h.detachBufferedConn(conn)
	// Clear read deadline and monitor client EOF/disconnect asynchronously so closed sockets exit immediately.
	_ = watchConn.SetReadDeadline(time.Time{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		var b [1]byte
		_, _ = watchConn.Read(b[:])
		cancel()
	}()

	bw := bufio.NewWriterSize(conn, 32*1024)

	writeSubFrame := func(kind byte, payload []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(writeTO))
		if err := protocol.WriteWatchSubFrame(bw, kind, payload); err != nil {
			return err
		}
		return bw.Flush()
	}

	sendEndFrame := func(code, message string, retryable bool, extraDetails map[string]any) {
		details := map[string]any{
			"resume_token": cur.ResumeToken(),
		}
		for k, v := range extraDetails {
			details[k] = v
		}
		endRaw, err := bson.Marshal(protocol.StructuredError{
			Code:      code,
			Message:   message,
			Retryable: retryable,
			Details:   details,
		})
		if err == nil {
			_ = writeSubFrame(protocol.WatchFrameEnd, endRaw)
		}
	}

	canReadCol := func(col string) bool {
		if ValidateUserCollectionName(col) != nil {
			return false
		}
		return h.hasPermission(col, globalconst.PermissionRead)
	}

	hbTicker := time.NewTicker(hbInterval)
	defer hbTicker.Stop()

	for {
		// 1. Re-verify session token expiry and live user/role revocation before every batch!
		if !h.refreshAuthenticatedSession() {
			sendEndFrame(protocol.ErrCodeAuthInvalid, "session expired or user permissions revoked", false, nil)
			return true
		}
		for _, col := range opts.Collections {
			if !h.hasPermission(col, globalconst.PermissionRead) {
				sendEndFrame(protocol.ErrCodeAuthInvalid, fmt.Sprintf("read permission revoked for '%s'", col), false, nil)
				return true
			}
		}

		// 2. Check engine suspension / primary lease fencing via CheckReadable()
		if susp, reason, retryable := eng.IsSuspended(); susp {
			sendEndFrame(protocol.ErrCodeTenantSuspended, fmt.Sprintf("database instance is suspended (%s)", reason), retryable, map[string]any{
				"reason": reason,
			})
			return true
		}
		if rErr := eng.CheckReadable(); rErr != nil {
			if errors.Is(rErr, store.ErrFencedPrimary) {
				sendEndFrame(protocol.ErrCodeFencedPrimary, "primary lease expired or fenced", true, nil)
			} else {
				sendEndFrame(protocol.ErrCodeTenantSuspended, rErr.Error(), true, nil)
			}
			return true
		}

		notifyCh := eng.WatchNotifyChan()

		events, rErr := cur.ReadBatch(ctx, 64, canReadCol)
		if rErr != nil {
			if ctx.Err() != nil {
				return true
			}
			switch {
			case errors.Is(rErr, store.ErrResumeTokenExpired):
				var extra map[string]any
				var rtErr *store.ResumeTokenExpiredError
				if errors.As(rErr, &rtErr) && rtErr.CurrentResumeToken != "" {
					extra = map[string]any{"current_resume_token": rtErr.CurrentResumeToken}
				}
				sendEndFrame(protocol.ErrCodeResumeTokenExpired, rErr.Error(), false, extra)
			case errors.Is(rErr, store.ErrTenantSuspended):
				retryable := true
				var extra map[string]any
				var tsErr *store.TenantSuspendedError
				if errors.As(rErr, &tsErr) {
					retryable = tsErr.Retryable
					if tsErr.Reason != "" {
						extra = map[string]any{"reason": tsErr.Reason}
					}
				}
				sendEndFrame(protocol.ErrCodeTenantSuspended, rErr.Error(), retryable, extra)
			case errors.Is(rErr, store.ErrEngineClosed):
				sendEndFrame(protocol.ErrCodeTenantSuspended, "storage engine shutting down", true, nil)
			default:
				sendEndFrame("ERR_INTERNAL", rErr.Error(), true, nil)
			}
			return true
		}

		if len(events) > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(writeTO))
			for i := range events {
				evRaw, eErr := bson.Marshal(events[i])
				if eErr != nil {
					return true
				}
				if wErr := protocol.WriteWatchSubFrame(bw, protocol.WatchFrameEvent, evRaw); wErr != nil {
					return true
				}
			}
			if fErr := bw.Flush(); fErr != nil {
				return true
			}
			eng.AddWatchEventsOut(uint64(len(events)))
			// Keep draining immediately if more commits may already be queued behind the batch cap.
			continue
		}
		if cur.HasPending() {
			select {
			case <-ctx.Done():
				return true
			case <-clientDone:
				return true
			case <-maxAwaitCh:
				sendEndFrame("WATCH_AWAIT_COMPLETED", "max_await_ms elapsed", true, nil)
				return true
			default:
			}
			continue
		}

		select {
		case <-ctx.Done():
			return true
		case <-clientDone:
			return true
		case <-notifyCh:
			continue
		case <-maxAwaitCh:
			sendEndFrame("WATCH_AWAIT_COMPLETED", "max_await_ms elapsed", true, nil)
			return true
		case <-hbTicker.C:
			if !h.refreshAuthenticatedSession() {
				sendEndFrame(protocol.ErrCodeAuthInvalid, "session expired or user permissions revoked", false, nil)
				return true
			}
			for _, col := range opts.Collections {
				if !h.hasPermission(col, globalconst.PermissionRead) {
					sendEndFrame(protocol.ErrCodeAuthInvalid, fmt.Sprintf("read permission revoked for '%s'", col), false, nil)
					return true
				}
			}
			if susp, reason, retryable := eng.IsSuspended(); susp {
				sendEndFrame(protocol.ErrCodeTenantSuspended, fmt.Sprintf("database instance is suspended (%s)", reason), retryable, map[string]any{
					"reason": reason,
				})
				return true
			}
			if rErr := eng.CheckReadable(); rErr != nil {
				if errors.Is(rErr, store.ErrFencedPrimary) {
					sendEndFrame(protocol.ErrCodeFencedPrimary, "primary lease expired or fenced", true, nil)
				} else {
					sendEndFrame(protocol.ErrCodeTenantSuspended, rErr.Error(), true, nil)
				}
				return true
			}
			term, lsn := cur.LastTermAndLSN()
			hbRaw, _ := bson.Marshal(bson.M{
				"resume_token": cur.ResumeToken(),
				"term":         term,
				"lsn":          lsn,
			})
			if wErr := writeSubFrame(protocol.WatchFrameHeartbeat, hbRaw); wErr != nil {
				return true
			}
		}
	}
}
