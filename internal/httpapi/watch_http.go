package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/cdc"
	"lunadb/internal/protocol"
)

// WatchChunkWriteTimeout bounds per-chunk HTTP/2 response writes on /v1/watch so wedged slow consumers
// are disconnected cleanly without stalling goroutines or growing memory (default 20s per blueprint).
var WatchChunkWriteTimeout = 20 * time.Second

func parseCSVStrings(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func (g *Gateway) acquireUpstreamPoolForWatch(w http.ResponseWriter, r *http.Request) (*UpstreamPool, func(), bool) {
	if g.resolver == nil {
		return g.pool, func() {}, true
	}
	pool, epID, release, err := g.resolver.ResolvePoolForWatch(r)
	if epID != "" {
		setMeteredEndpointID(w, epID)
	}
	if err != nil {
		writeTransportErrHTTP(w, err)
		return nil, nil, false
	}
	return pool, release, true
}

// handleWatch serves Edge HTTP/2 Change Streams on GET /v1/watch (SSE text/event-stream, with Last-Event-ID)
// and POST /v1/watch (NDJSON application/x-ndjson by default, or SSE when Accept: text/event-stream).
func (g *Gateway) handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writeErrorJSON(w, http.StatusMethodNotAllowed, "ERR_METHOD", "GET or POST required for /v1/watch", false)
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

	var opts cdc.WatchOptions
	if r.Method == http.MethodPost {
		if r.Body != nil {
			decErr := g.decodeBody(r, &opts)
			if decErr != nil && !errors.Is(decErr, io.EOF) {
				writeDecodeError(w, decErr, "invalid /v1/watch JSON options")
				return
			}
		}
	}
	q := r.URL.Query()
	if len(opts.Collections) == 0 {
		opts.Collections = parseCSVStrings(q.Get("collections"))
		if single := strings.TrimSpace(q.Get("collection")); single != "" && len(opts.Collections) == 0 {
			opts.Collections = []string{single}
		}
	}
	if len(opts.Operations) == 0 {
		opts.Operations = parseCSVStrings(q.Get("operations"))
	}
	if opts.FullDocument == "" {
		opts.FullDocument = strings.TrimSpace(q.Get("full_document"))
	}
	if opts.ResumeAfter == "" {
		opts.ResumeAfter = strings.TrimSpace(q.Get("resume_after"))
	}
	if opts.ResumeAfter == "" {
		if lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); lastID != "" {
			opts.ResumeAfter = lastID
		}
	}
	if opts.StartAtLSN == 0 {
		if rawLSN := strings.TrimSpace(q.Get("start_at_lsn")); rawLSN != "" {
			if parsed, pErr := strconv.ParseUint(rawLSN, 10, 64); pErr == nil {
				opts.StartAtLSN = parsed
			} else {
				writeErrorJSON(w, http.StatusBadRequest, protocol.ErrCodeInvalidUpdateOp, "invalid start_at_lsn parameter", false)
				return
			}
		}
	}
	if opts.HeartbeatMs == 0 {
		if rawHB := strings.TrimSpace(q.Get("heartbeat_ms")); rawHB != "" {
			if parsed, pErr := strconv.ParseInt(rawHB, 10, 64); pErr == nil && parsed > 0 {
				opts.HeartbeatMs = parsed
			}
		}
	}
	if opts.MaxAwaitMs == 0 {
		if rawAw := strings.TrimSpace(q.Get("max_await_ms")); rawAw != "" {
			if parsed, pErr := strconv.ParseInt(rawAw, 10, 64); pErr == nil && parsed > 0 {
				opts.MaxAwaitMs = parsed
			}
		}
	}

	optsBSON, mErr := bson.Marshal(opts)
	if mErr != nil {
		writeErrorJSON(w, http.StatusBadRequest, "ERR_BAD_REQUEST", "failed to encode watch options", false)
		return
	}

	watchCtx := r.Context()
	if g.watchCtx != nil {
		var cancelWatch context.CancelFunc
		watchCtx, cancelWatch = context.WithCancel(r.Context())
		stopGatewayWatch := context.AfterFunc(g.watchCtx, cancelWatch)
		defer func() {
			stopGatewayWatch()
			cancelWatch()
		}()
		if watchCtx.Err() != nil {
			return
		}
	}

	pool, releasePoolPin, ok := g.acquireUpstreamPoolForWatch(w, r.WithContext(watchCtx))
	if !ok {
		return
	}
	defer releasePoolPin()

	watchConn, dialErr := pool.DialDedicatedWatch(watchCtx, creds, optsBSON)
	if dialErr != nil {
		if errors.Is(dialErr, ErrUpstreamAuthFailed) {
			g.recordClientAuthOutcome(r, true)
		}
		writeTransportErrHTTP(w, dialErr)
		return
	}
	defer func() { _ = watchConn.Close() }()
	watchReadTimeout := defaultWatchReadTimeout
	if opts.HeartbeatMs > 0 {
		if candidate := 3 * time.Duration(opts.HeartbeatMs) * time.Millisecond; candidate > watchReadTimeout {
			watchReadTimeout = candidate
		}
	}
	watchConn.SetReadTimeout(watchReadTimeout)
	g.recordClientAuthOutcome(r, false)

	var initAck struct {
		ResumeToken string `bson:"resume_token" json:"resume_token"`
		Term        uint64 `bson:"term" json:"term"`
		LSN         uint64 `bson:"lsn" json:"lsn"`
	}
	if len(watchConn.Handshake) > 0 {
		_ = bson.Unmarshal(watchConn.Handshake, &initAck)
	}

	acceptLower := strings.ToLower(r.Header.Get("Accept"))
	useNDJSON := strings.Contains(acceptLower, "application/x-ndjson") ||
		(r.Method == http.MethodPost && !strings.Contains(acceptLower, "text/event-stream"))

	flusher, canFlush := w.(http.Flusher)
	rc := http.NewResponseController(w)
	// Clear server-wide WriteTimeout first; we enforce WatchChunkWriteTimeout per written chunk below!
	_ = rc.SetWriteDeadline(time.Time{})

	chunkTimeout := WatchChunkWriteTimeout
	if chunkTimeout <= 0 {
		chunkTimeout = 20 * time.Second
	}

	writeChunk := func(b []byte) error {
		_ = rc.SetWriteDeadline(time.Now().Add(chunkTimeout))
		if _, wErr := w.Write(b); wErr != nil {
			return wErr
		}
		if canFlush {
			flusher.Flush()
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return nil
	}

	if initAck.ResumeToken != "" {
		w.Header().Set("X-LunaDB-Resume-Token", initAck.ResumeToken)
	}
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	if useNDJSON {
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	}
	w.WriteHeader(http.StatusOK)

	// Immediately flush initial handshake frame so SSE / fetch() clients resolve headers without waiting for the first mutation!
	if useNDJSON {
		ackLine, _ := json.Marshal(map[string]any{
			"type":         "ready",
			"resume_token": initAck.ResumeToken,
			"term":         initAck.Term,
			"lsn":          initAck.LSN,
		})
		ackLine = append(ackLine, '\n')
		if err := writeChunk(ackLine); err != nil {
			return
		}
	} else {
		readyJSON, _ := json.Marshal(map[string]any{
			"resume_token": initAck.ResumeToken,
			"term":         initAck.Term,
			"lsn":          initAck.LSN,
		})
		var buf bytes.Buffer
		if initAck.ResumeToken != "" {
			fmt.Fprintf(&buf, "id: %s\n", initAck.ResumeToken)
		}
		fmt.Fprintf(&buf, "event: ready\ndata: %s\n\n", readyJSON)
		if err := writeChunk(buf.Bytes()); err != nil {
			return
		}
	}

	for {
		kind, payload, fErr := watchConn.ReadSubFrame()
		if fErr != nil {
			return
		}

		switch kind {
		case protocol.WatchFrameEvent:
			var ev cdc.ChangeEvent
			if uErr := bson.Unmarshal(payload, &ev); uErr != nil {
				return
			}
			jsonBytes, jErr := json.Marshal(ev)
			if jErr != nil {
				return
			}
			if useNDJSON {
				var line bytes.Buffer
				line.Grow(len(jsonBytes) + 1)
				line.Write(jsonBytes)
				line.WriteByte('\n')
				if err := writeChunk(line.Bytes()); err != nil {
					return
				}
			} else {
				var sse bytes.Buffer
				sse.Grow(len(jsonBytes) + len(ev.ID) + 32)
				fmt.Fprintf(&sse, "id: %s\nevent: change\ndata: %s\n\n", ev.ID, jsonBytes)
				if err := writeChunk(sse.Bytes()); err != nil {
					return
				}
			}

		case protocol.WatchFrameHeartbeat:
			var hb struct {
				ResumeToken string `bson:"resume_token" json:"resume_token"`
				Term        uint64 `bson:"term" json:"term"`
				LSN         uint64 `bson:"lsn" json:"lsn"`
			}
			_ = bson.Unmarshal(payload, &hb)
			if useNDJSON {
				hbLine, _ := json.Marshal(map[string]any{
					"type":         "heartbeat",
					"resume_token": hb.ResumeToken,
					"term":         hb.Term,
					"lsn":          hb.LSN,
				})
				hbLine = append(hbLine, '\n')
				if err := writeChunk(hbLine); err != nil {
					return
				}
			} else {
				hbJSON, _ := json.Marshal(hb)
				var sse bytes.Buffer
				if hb.ResumeToken != "" {
					fmt.Fprintf(&sse, "id: %s\n", hb.ResumeToken)
				}
				fmt.Fprintf(&sse, "event: heartbeat\ndata: %s\n\n", hbJSON)
				if err := writeChunk(sse.Bytes()); err != nil {
					return
				}
			}

		case protocol.WatchFrameEnd:
			var se protocol.StructuredError
			_ = bson.Unmarshal(payload, &se)
			if useNDJSON {
				endLine, _ := json.Marshal(map[string]any{
					"type":      "end",
					"code":      se.Code,
					"error":     se.Message,
					"retryable": se.Retryable,
					"details":   se.Details,
				})
				endLine = append(endLine, '\n')
				_ = writeChunk(endLine)
			} else {
				endJSON, _ := json.Marshal(map[string]any{
					"code":      se.Code,
					"error":     se.Message,
					"retryable": se.Retryable,
					"details":   se.Details,
				})
				var sse bytes.Buffer
				fmt.Fprintf(&sse, "event: end\ndata: %s\n\n", endJSON)
				_ = writeChunk(sse.Bytes())
			}
			return
		}
	}
}
