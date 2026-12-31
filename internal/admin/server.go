package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"lunadb/internal/obs"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

const maxAdminBodyBytes = 1 << 20 // 1 MiB cap for local admin payloads

// ReplicaLagStatus summarizes one streaming replica attached to this primary.
type ReplicaLagStatus struct {
	ReplicaID     string  `json:"replica_id"`
	RemoteAddr    string  `json:"remote_addr,omitempty"`
	AppliedLSN    uint64  `json:"applied_lsn"`
	LagLSN        uint64  `json:"lag_lsn"`
	LagMs         float64 `json:"lag_ms"`
	InSync        bool    `json:"in_sync"`
	Bootstrapping bool    `json:"bootstrapping"`
	LastAckAt     string  `json:"last_ack_at,omitempty"`
}

// ReplAdminStatus describes the live replication policy, quorum health, and per-replica lag.
type ReplAdminStatus struct {
	SyncMode                string             `json:"sync_mode"`
	MinSyncReplicas         int                `json:"min_sync_replicas"`
	SyncTimeoutMs           int64              `json:"sync_timeout_ms"`
	HotWindowMaxMB          int64              `json:"hot_window_max_mb"`
	SnapshotMaxMBps         int64              `json:"snapshot_max_mbps"`
	PrimaryLSN              uint64             `json:"primary_lsn"`
	Term                    uint64             `json:"term"`
	QuorumHealthy           bool               `json:"quorum_healthy"`
	InSyncCount             int                `json:"in_sync_count"`
	ConnectedCount          int                `json:"connected_count"`
	MaxLagLSN               uint64             `json:"max_lag_lsn"`
	MaxLagMs                float64            `json:"max_lag_ms"`
	LatestVerifiedBackupLSN uint64             `json:"latest_verified_backup_lsn"`
	ReplicaWALArchive       bool               `json:"replica_wal_archive"`
	Replicas                []ReplicaLagStatus `json:"replicas"`
}

// ControlConfig wires the local Unix Domain Socket /admin/* server into engine, transaction, and server hooks.
type ControlConfig struct {
	SocketPath          string
	CheckpointBaseDir   string // Optional override; defaults to <DataDir>/tmp
	DisconnectClients   func(drainTimeout time.Duration) int
	WaitReplicasDrained func(targetLSN uint64, timeout time.Duration) bool
	AbortTransactions   func() int
	ActiveTxCount       func() int
	OnBeforePromote     func(newTerm uint64) error
	OnPromoteFailed     func(newTerm uint64, err error)
	OnAfterPromote      func(newTerm uint64) error
	OnDemote            func()
	OnRepoint           func(primaryAddr, primaryCAPEM, serverName string, minTerm uint64) error
	GetReplStatus       func() ReplAdminStatus
	SetReplPolicy       func(syncMode string, minSync int, timeoutMs int64) error
	SetReplTuning       func(hotWindowMaxMB, snapshotMaxMBps *int64) error
	GetReplicaSelfLag   func() (lagLSN uint64, lagMs float64)
}

// ControlServer serves the local 0600 Unix Domain Socket control plane (/admin/*).
type ControlServer struct {
	cfg        ControlConfig
	socketPath string
	listener   net.Listener
	srv        *http.Server
}

// UsageResponse is returned by GET /admin/usage.
type UsageResponse struct {
	ClusterID           string             `json:"cluster_id"`
	Role                string             `json:"role"`
	Term                uint64             `json:"term"`
	LastLSN             uint64             `json:"last_lsn"`
	DiskBytes           int64              `json:"disk_bytes"`
	MemTableBytes       uint64             `json:"memtable_bytes"`
	LogicalBytesWritten uint64             `json:"logical_bytes_written"`
	ReadOps             uint64             `json:"read_ops"`
	WriteOps            uint64             `json:"write_ops"`
	DocsRead            uint64             `json:"docs_read"`
	DocsWritten         uint64             `json:"docs_written"`
	BytesIn             uint64             `json:"bytes_in"`
	BytesOut            uint64             `json:"bytes_out"`
	ActiveConns         int64              `json:"active_conns"`
	ActiveTxs           int                `json:"active_txs"`
	ActiveWatchers      int                `json:"active_watchers"`
	WatchEventsOut      uint64             `json:"watch_events_out"`
	Suspended           bool               `json:"suspended"`
	SuspendReason       string             `json:"suspend_reason,omitempty"`
	Fenced              bool               `json:"fenced"`
	ReadOnly            bool               `json:"read_only"`
	Quota               store.RuntimeQuota `json:"quota"`
	LatencyP50Ms        float64            `json:"latency_p50_ms"`
	LatencyP95Ms        float64            `json:"latency_p95_ms"`
	LatencyP99Ms        float64            `json:"latency_p99_ms"`
	DocCacheHitRatio    float64            `json:"doc_cache_hit_ratio"`
	VecCacheHitRatio    float64            `json:"vec_cache_hit_ratio"`
	BlockCacheHitRatio  float64            `json:"block_cache_hit_ratio"`
	CacheHitRatio       float64            `json:"cache_hit_ratio"`
	SyncMode            string             `json:"sync_mode"`
	MinSyncReplicas     int                `json:"min_sync_replicas"`
	SyncTimeoutMs       int64              `json:"sync_timeout_ms"`
	QuorumHealthy       bool               `json:"quorum_healthy"`
	MaxLagLSN           uint64             `json:"max_lag_lsn"`
	MaxLagMs            float64            `json:"max_lag_ms"`
	Replicas            []ReplicaLagStatus `json:"replicas,omitempty"`
}

// StartControlServer binds the local 0600 Unix Domain Socket and starts serving /admin/*.
// If cfg.SocketPath is empty, returns (nil, nil) without binding any listener.
func StartControlServer(cfg ControlConfig) (*ControlServer, error) {
	sock := strings.TrimSpace(cfg.SocketPath)
	if sock == "" {
		return nil, nil
	}
	ln, err := listenAdminSocket(sock)
	if err != nil {
		return nil, err
	}

	cs := &ControlServer{
		cfg:        cfg,
		socketPath: filepath.Clean(sock),
		listener:   ln,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/admin/health", cs.handleHealth)
	mux.HandleFunc("/admin/usage", cs.handleUsage)
	mux.HandleFunc("/admin/quota", cs.handleQuota)
	mux.HandleFunc("/admin/suspend", cs.handleSuspend)
	mux.HandleFunc("/admin/resume", cs.handleResume)
	mux.HandleFunc("/admin/flush", cs.handleFlush)
	mux.HandleFunc("/admin/checkpoint", cs.handleCheckpoint)
	mux.HandleFunc("/admin/promote", cs.handlePromote)
	mux.HandleFunc("/admin/repoint", cs.handleRepoint)
	mux.HandleFunc("/admin/lease", cs.handleLease)
	mux.HandleFunc("/admin/scrub", cs.handleScrub)
	mux.HandleFunc("/admin/repl", cs.handleRepl)

	cs.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
	}

	go func() {
		if sErr := cs.srv.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			slog.Error("Local /admin Unix socket server stopped with error", "socket", cs.socketPath, "error", sErr)
		}
	}()
	slog.Info("Local Open Core /admin control socket listening", "socket", cs.socketPath)
	return cs, nil
}

// SocketPath returns the bound Unix socket path.
func (cs *ControlServer) SocketPath() string {
	if cs == nil {
		return ""
	}
	return cs.socketPath
}

// Close shuts down the local Unix socket server and removes the socket file cleanly.
func (cs *ControlServer) Close() error {
	if cs == nil || cs.srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := cs.srv.Shutdown(ctx)
	if cs.socketPath != "" {
		if fi, sErr := os.Lstat(cs.socketPath); sErr == nil && fi.Mode()&os.ModeSocket != 0 {
			_ = os.Remove(cs.socketPath)
		}
	}
	return err
}

func writeAdminJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeAdminErr(w http.ResponseWriter, status int, msg string) {
	writeAdminJSON(w, status, map[string]any{
		"ok":    false,
		"error": msg,
	})
}

func decodeOptionalJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxAdminBodyBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxAdminBodyBytes {
		return errors.New("request body exceeds 1 MiB limit")
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil
	}
	return json.Unmarshal([]byte(trimmed), dst)
}

func requireMethod(w http.ResponseWriter, r *http.Request, expected string) bool {
	if r.Method != expected {
		writeAdminErr(w, http.StatusMethodNotAllowed, fmt.Sprintf("method %s not allowed (expected %s)", r.Method, expected))
		return false
	}
	return true
}

func (cs *ControlServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	susp, suspReason, _ := eng.IsSuspended()
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"cluster_id":     eng.ClusterID(),
		"role":           string(eng.Role()),
		"term":           eng.Term(),
		"last_lsn":       eng.LastLSN(),
		"fenced":         eng.IsFenced(),
		"suspended":      susp,
		"suspend_reason": suspReason,
	})
}

func (cs *ControlServer) handleUsage(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	st := eng.Stats()
	quota := eng.GetQuota()
	susp, suspReason, _ := eng.IsSuspended()
	activeTxs := 0
	if cs.cfg.ActiveTxCount != nil {
		activeTxs = cs.cfg.ActiveTxCount()
	}
	readOnly := eng.IsReplica() || quota.ReadOnly || st.DiskSpaceConstrained
	p50Ms, p95Ms, p99Ms := obs.Global.OpLatency.Percentiles()
	docHits := obs.Global.DocCacheHits.Load()
	docMiss := obs.Global.DocCacheMisses.Load()
	vecHits := obs.Global.VecCacheHits.Load()
	vecMiss := obs.Global.VecCacheMisses.Load()
	var blkHits, blkMiss uint64
	if st.CacheHits > 0 {
		blkHits = uint64(st.CacheHits)
	}
	if st.CacheMisses > 0 {
		blkMiss = uint64(st.CacheMisses)
	}
	ratioOf := func(h, m uint64) float64 {
		if h+m == 0 {
			return 0
		}
		return float64(h) / float64(h+m)
	}
	docRatio := ratioOf(docHits, docMiss)
	vecRatio := ratioOf(vecHits, vecMiss)
	blkRatio := ratioOf(blkHits, blkMiss)
	aggRatio := ratioOf(docHits+vecHits+blkHits, docMiss+vecMiss+blkMiss)

	replStatus := ReplAdminStatus{
		SyncMode:        "async",
		MinSyncReplicas: 1,
		SyncTimeoutMs:   5000,
		PrimaryLSN:      eng.LastLSN(),
		Term:            eng.Term(),
		QuorumHealthy:   true,
	}
	if cs.cfg.GetReplStatus != nil {
		replStatus = cs.cfg.GetReplStatus()
	}
	maxLagLSN := replStatus.MaxLagLSN
	maxLagMs := replStatus.MaxLagMs
	if eng.IsReplica() && cs.cfg.GetReplicaSelfLag != nil {
		selfLSN, selfMs := cs.cfg.GetReplicaSelfLag()
		if selfLSN > maxLagLSN {
			maxLagLSN = selfLSN
		}
		if selfMs > maxLagMs {
			maxLagMs = selfMs
		}
	}

	writeAdminJSON(w, http.StatusOK, UsageResponse{
		ClusterID:           eng.ClusterID(),
		Role:                string(eng.Role()),
		Term:                eng.Term(),
		LastLSN:             eng.LastLSN(),
		DiskBytes:           eng.EffectiveDiskBytes(),
		MemTableBytes:       st.MemTableBytes,
		LogicalBytesWritten: obs.Global.LogicalBytesWritten.Load(),
		ReadOps:             obs.Global.ReadOps.Load(),
		WriteOps:            obs.Global.WriteOps.Load(),
		DocsRead:            obs.Global.DocsRead.Load(),
		DocsWritten:         obs.Global.DocsWritten.Load(),
		BytesIn:             obs.Global.BytesIn.Load(),
		BytesOut:            obs.Global.BytesOut.Load(),
		ActiveConns:         obs.Global.ActiveConnections.Load(),
		ActiveTxs:           activeTxs,
		ActiveWatchers:      eng.ActiveWatchers(),
		WatchEventsOut:      eng.WatchEventsOut(),
		Suspended:           susp,
		SuspendReason:       suspReason,
		Fenced:              eng.IsFenced(),
		ReadOnly:            readOnly,
		Quota:               quota,
		LatencyP50Ms:        p50Ms,
		LatencyP95Ms:        p95Ms,
		LatencyP99Ms:        p99Ms,
		DocCacheHitRatio:    docRatio,
		VecCacheHitRatio:    vecRatio,
		BlockCacheHitRatio:  blkRatio,
		CacheHitRatio:       aggRatio,
		SyncMode:            replStatus.SyncMode,
		MinSyncReplicas:     replStatus.MinSyncReplicas,
		SyncTimeoutMs:       replStatus.SyncTimeoutMs,
		QuorumHealthy:       replStatus.QuorumHealthy,
		MaxLagLSN:           maxLagLSN,
		MaxLagMs:            maxLagMs,
		Replicas:            replStatus.Replicas,
	})
}

func (cs *ControlServer) handleQuota(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	var q store.RuntimeQuota
	if err := decodeOptionalJSON(r, &q); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if q.MaxDiskBytes < 0 || q.MaxConns < 0 || q.MaxOpsPerSec < 0 || q.MaxQueryMemoryMB < 0 || q.MaxWatchStreams < 0 || q.GoMemLimitBytes < 0 || q.GoMaxProcs < 0 {
		writeAdminErr(w, http.StatusBadRequest, "quota limits must be non-negative")
		return
	}
	eng.SetQuota(q)
	slog.Info("Runtime quota updated via /admin/quota",
		"max_disk_bytes", q.MaxDiskBytes,
		"max_conns", q.MaxConns,
		"max_ops_per_sec", q.MaxOpsPerSec,
		"max_query_memory_mb", q.MaxQueryMemoryMB,
		"max_watch_streams", q.MaxWatchStreams,
		"read_only", q.ReadOnly,
		"gomemlimit_bytes", q.GoMemLimitBytes,
		"gomaxprocs", q.GoMaxProcs,
	)
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"quota": eng.GetQuota(),
	})
}

type suspendRequest struct {
	Reason         string `json:"reason"`
	DrainTimeoutMs int64  `json:"drain_timeout_ms"`
	Flush          *bool  `json:"flush"`
}

func (cs *ControlServer) handleSuspend(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	req := suspendRequest{
		Reason:         "scale_to_zero",
		DrainTimeoutMs: 5000,
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	reason := strings.ToLower(strings.TrimSpace(req.Reason))
	if reason == "" {
		reason = "scale_to_zero"
	}
	if reason != "scale_to_zero" && reason != "admin" && reason != "maintenance" && reason != "billing" && reason != "draining" {
		writeAdminErr(w, http.StatusBadRequest, "reason must be 'scale_to_zero', 'admin', 'maintenance', 'billing', or 'draining'")
		return
	}
	doFlush := true
	if req.Flush != nil {
		doFlush = *req.Flush
	}
	drainDur := time.Duration(req.DrainTimeoutMs) * time.Millisecond
	if drainDur <= 0 {
		drainDur = 5 * time.Second
	}

	eng.Suspend(reason)
	watcherDrainWait := drainDur / 2
	if watcherDrainWait > 250*time.Millisecond {
		watcherDrainWait = 250 * time.Millisecond
	}
	eng.WaitWatchersDrained(watcherDrainWait)

	rolledBack := 0
	if cs.cfg.AbortTransactions != nil {
		rolledBack = cs.cfg.AbortTransactions()
	}
	drainedConns := 0
	if cs.cfg.DisconnectClients != nil {
		drainedConns = cs.cfg.DisconnectClients(drainDur)
	}
	if reason == "draining" && cs.cfg.WaitReplicasDrained != nil {
		replDrainWait := drainDur
		if replDrainWait < 2*time.Second {
			replDrainWait = 2 * time.Second
		} else if replDrainWait > 5*time.Second {
			replDrainWait = 5 * time.Second
		}
		if !cs.cfg.WaitReplicasDrained(eng.LastLSN(), replDrainWait) {
			slog.Warn("Timed out waiting for replicas to drain WAL before /admin/suspend", "target_lsn", eng.LastLSN(), "timeout", replDrainWait)
		}
	}
	if doFlush {
		if st, sErr := eng.Storage(); sErr == nil {
			if fErr := st.Flush(r.Context()); fErr != nil {
				slog.Warn("Flush during /admin/suspend returned error", "error", fErr)
			}
			eng.RefreshDiskBytes()
		}
	}
	_, _, retryable := eng.IsSuspended()
	slog.Info("Instance suspended via /admin/suspend",
		"reason", reason,
		"retryable", retryable,
		"drained_conns", drainedConns,
		"rolled_back_txs", rolledBack,
	)
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":              true,
		"suspended":       true,
		"reason":          reason,
		"retryable":       retryable,
		"drained_conns":   drainedConns,
		"rolled_back_txs": rolledBack,
		"term":            eng.Term(),
		"last_lsn":        eng.LastLSN(),
	})
}

func (cs *ControlServer) handleResume(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	eng.Resume()
	slog.Info("Instance resumed via /admin/resume")
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"suspended": false,
	})
}

func (cs *ControlServer) handleFlush(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	st, err := eng.Storage()
	if err != nil {
		writeAdminErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	start := time.Now()
	if err := st.Flush(r.Context()); err != nil {
		writeAdminErr(w, http.StatusInternalServerError, fmt.Sprintf("flush failed: %v", err))
		return
	}
	diskBytes := eng.RefreshDiskBytes()
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":          true,
		"flushed":     true,
		"term":        eng.Term(),
		"last_lsn":    eng.LastLSN(),
		"disk_bytes":  diskBytes,
		"duration_ms": time.Since(start).Milliseconds(),
	})
}

type checkpointRequest struct {
	Dir string `json:"dir"`
}

func (cs *ControlServer) resolveSafeCheckpointDir(eng *store.Engine, rawDir string) (string, error) {
	base := strings.TrimSpace(cs.cfg.CheckpointBaseDir)
	if base == "" {
		base = filepath.Join(eng.DataDir(), "tmp")
	}
	if err := os.MkdirAll(base, 0750); err != nil {
		return "", fmt.Errorf("failed to create checkpoint base dir: %w", err)
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", err
	}
	if evalBase, eErr := filepath.EvalSymlinks(absBase); eErr == nil {
		absBase = evalBase
	}

	target := strings.TrimSpace(rawDir)
	if target == "" {
		target = filepath.Join(absBase, "ckpt_"+uuid.New().String())
	} else {
		if strings.ContainsRune(target, 0) {
			return "", errors.New("invalid null byte in checkpoint path")
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(absBase, target)
		}
	}
	absTarget, err := filepath.Abs(filepath.Clean(target))
	if err != nil {
		return "", err
	}

	// Verify strict containment inside absBase (reject ".", "..", or escaping paths).
	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("checkpoint directory '%s' escapes allowed base '%s'", rawDir, absBase)
	}

	// Also evaluate symlinks on parent directory to block symlink traversal attacks.
	targetParent := filepath.Dir(absTarget)
	if err := os.MkdirAll(targetParent, 0750); err != nil {
		return "", err
	}
	evalParent, err := filepath.EvalSymlinks(targetParent)
	if err != nil {
		return "", err
	}
	relParent, err := filepath.Rel(absBase, evalParent)
	if err != nil || relParent == ".." || strings.HasPrefix(relParent, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("checkpoint parent '%s' escapes allowed base via symlink", rawDir)
	}
	finalTarget := filepath.Join(evalParent, filepath.Base(absTarget))
	if _, statErr := os.Lstat(finalTarget); statErr == nil {
		return "", fmt.Errorf("checkpoint destination '%s' already exists", finalTarget)
	} else if !os.IsNotExist(statErr) {
		return "", statErr
	}
	return finalTarget, nil
}

func (cs *ControlServer) handleCheckpoint(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	if _, err := eng.Storage(); err != nil {
		writeAdminErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	var req checkpointRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	destDir, err := cs.resolveSafeCheckpointDir(eng, req.Dir)
	if err != nil {
		writeAdminErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.MkdirAll(destDir, 0750); err != nil {
		writeAdminErr(w, http.StatusInternalServerError, err.Error())
		return
	}

	pebbleDest := filepath.Join(destDir, "pebble")
	res, meta, lastLSN, err := eng.CheckpointConsistent(r.Context(), pebbleDest)
	if err != nil {
		_ = os.RemoveAll(destDir)
		writeAdminErr(w, http.StatusInternalServerError, fmt.Sprintf("checkpoint failed: %v", err))
		return
	}
	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		_ = os.RemoveAll(destDir)
		writeAdminErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := storage.AtomicWriteFile(filepath.Join(destDir, "system_metadata.json"), metaBytes, 0640); err != nil {
		_ = os.RemoveAll(destDir)
		writeAdminErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	_ = storage.SyncDir(destDir)

	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"dir":        destDir,
		"cluster_id": meta.ClusterID,
		"term":       meta.Term,
		"last_lsn":   lastLSN,
		"file_count": res.FileCount,
		"size_bytes": res.SizeBytes,
	})
}

type promoteRequest struct {
	NewTerm    uint64 `json:"new_term"`
	LeaseID    string `json:"lease_id"`
	LeaseTTLMs int64  `json:"lease_ttl_ms"`
}

func (cs *ControlServer) handlePromote(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	var req promoteRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if req.NewTerm <= eng.Term() {
		writeAdminJSON(w, http.StatusConflict, map[string]any{
			"ok":           false,
			"error":        fmt.Sprintf("new_term (%d) must be strictly greater than current term (%d)", req.NewTerm, eng.Term()),
			"current_term": eng.Term(),
		})
		return
	}
	if cs.cfg.OnBeforePromote != nil {
		if err := cs.cfg.OnBeforePromote(req.NewTerm); err != nil {
			writeAdminErr(w, http.StatusInternalServerError, fmt.Sprintf("pre-promote hook failed: %v", err))
			return
		}
	}
	ttl := time.Duration(req.LeaseTTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	if err := eng.Promote(req.NewTerm, req.LeaseID, ttl); err != nil {
		if cs.cfg.OnPromoteFailed != nil {
			cs.cfg.OnPromoteFailed(req.NewTerm, err)
		}
		writeAdminErr(w, http.StatusConflict, err.Error())
		return
	}
	if cs.cfg.OnAfterPromote != nil {
		if err := cs.cfg.OnAfterPromote(req.NewTerm); err != nil {
			slog.Warn("Post-promote hook returned warning", "error", err)
		}
	}
	slog.Info("Node dynamically promoted to primary via /admin/promote",
		"new_term", req.NewTerm,
		"last_lsn", eng.LastLSN(),
	)
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"role":     string(eng.Role()),
		"term":     eng.Term(),
		"last_lsn": eng.LastLSN(),
	})
}

type leaseRequest struct {
	Term    uint64 `json:"term"`
	LeaseID string `json:"lease_id"`
	TTLMs   int64  `json:"ttl_ms"`
}

func (cs *ControlServer) handleLease(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	var req leaseRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if req.Term == 0 {
		writeAdminErr(w, http.StatusBadRequest, "term must be >= 1")
		return
	}
	ttl := time.Duration(req.TTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	if err := eng.RenewLease(req.Term, req.LeaseID, ttl); err != nil {
		writeAdminJSON(w, http.StatusConflict, map[string]any{
			"ok":           false,
			"error":        err.Error(),
			"current_term": eng.Term(),
		})
		return
	}
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"term":     eng.Term(),
		"fenced":   eng.IsFenced(),
		"last_lsn": eng.LastLSN(),
	})
}

type repointRequest struct {
	PrimaryAddr  string `json:"primary_addr"`
	PrimaryCAPEM string `json:"primary_ca_pem,omitempty"`
	ServerName   string `json:"server_name,omitempty"`
	MinTerm      uint64 `json:"min_term,omitempty"`
}

func (cs *ControlServer) handleRepoint(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	var req repointRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	req.PrimaryAddr = strings.TrimSpace(req.PrimaryAddr)
	if req.PrimaryAddr == "" {
		writeAdminErr(w, http.StatusBadRequest, "primary_addr is required")
		return
	}
	effSNI := strings.TrimSpace(req.ServerName)
	if req.MinTerm > 0 && req.MinTerm < eng.Term() {
		writeAdminJSON(w, http.StatusConflict, map[string]any{
			"ok":           false,
			"error":        fmt.Sprintf("min_term (%d) cannot be lower than current local term (%d)", req.MinTerm, eng.Term()),
			"current_term": eng.Term(),
		})
		return
	}
	if !eng.IsReplica() {
		eng.SetRole(store.RoleReplica)
		if cs.cfg.OnDemote != nil {
			cs.cfg.OnDemote()
		}
		if cs.cfg.AbortTransactions != nil {
			_ = cs.cfg.AbortTransactions()
		}
		if cs.cfg.DisconnectClients != nil {
			_ = cs.cfg.DisconnectClients(100 * time.Millisecond)
		}
	}
	if cs.cfg.OnRepoint == nil {
		writeAdminErr(w, http.StatusNotImplemented, "repoint hook not configured on this server")
		return
	}
	if err := cs.cfg.OnRepoint(req.PrimaryAddr, req.PrimaryCAPEM, effSNI, req.MinTerm); err != nil {
		writeAdminErr(w, http.StatusInternalServerError, fmt.Sprintf("repoint failed: %v", err))
		return
	}
	slog.Info("Replica dynamically repointed to new primary via /admin/repoint",
		"primary_addr", req.PrimaryAddr,
		"min_term", req.MinTerm,
		"last_lsn", eng.LastLSN(),
	)
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"role":         string(eng.Role()),
		"term":         eng.Term(),
		"last_lsn":     eng.LastLSN(),
		"primary_addr": req.PrimaryAddr,
	})
}

func (cs *ControlServer) handleScrub(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	rep, err := store.ScrubEngineBijectiveIntegrity(r.Context(), eng)
	if err != nil {
		writeAdminErr(w, http.StatusInternalServerError, fmt.Sprintf("bijective scrub failed: %v", err))
		return
	}
	status := http.StatusOK
	if !rep.OK {
		status = http.StatusConflict
	}
	writeAdminJSON(w, status, rep)
}

type replPolicyRequest struct {
	SyncMode        string `json:"sync_mode"`
	MinSyncReplicas int    `json:"min_sync_replicas"`
	SyncTimeoutMs   int64  `json:"sync_timeout_ms"`
	HotWindowMaxMB  *int64 `json:"hot_window_max_mb,omitempty"`
	SnapshotMaxMBps *int64 `json:"snapshot_max_mbps,omitempty"`
}

func (cs *ControlServer) handleRepl(w http.ResponseWriter, r *http.Request) {
	eng := store.GetEngine()
	if eng == nil {
		writeAdminErr(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		var st ReplAdminStatus
		if cs.cfg.GetReplStatus != nil {
			st = cs.cfg.GetReplStatus()
		} else {
			st = ReplAdminStatus{
				SyncMode:        "async",
				MinSyncReplicas: 1,
				SyncTimeoutMs:   5000,
				PrimaryLSN:      eng.LastLSN(),
				Term:            eng.Term(),
				QuorumHealthy:   true,
				Replicas:        []ReplicaLagStatus{},
			}
		}
		if st.Replicas == nil {
			st.Replicas = []ReplicaLagStatus{}
		}
		st.LatestVerifiedBackupLSN = eng.LatestVerifiedBackupLSN()
		st.ReplicaWALArchive = eng.ReplicaWALArchive()
		writeAdminJSON(w, http.StatusOK, st)
	case http.MethodPost:
		if cs.cfg.SetReplPolicy == nil {
			writeAdminErr(w, http.StatusNotImplemented, "replication policy update hook not configured")
			return
		}
		var req replPolicyRequest
		if err := decodeOptionalJSON(r, &req); err != nil {
			writeAdminErr(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
			return
		}
		if req.MinSyncReplicas == 0 {
			req.MinSyncReplicas = 1
		}
		if req.SyncTimeoutMs == 0 {
			req.SyncTimeoutMs = 5000
		}
		if req.MinSyncReplicas < 1 || req.SyncTimeoutMs < 50 {
			writeAdminErr(w, http.StatusBadRequest, "min_sync_replicas must be >= 1 and sync_timeout_ms must be >= 50")
			return
		}
		const maxMBValue int64 = 1 << 20 // 1 TiB in MiB (prevents int64 << 20 overflow)
		if req.HotWindowMaxMB != nil && (*req.HotWindowMaxMB <= 0 || *req.HotWindowMaxMB > maxMBValue) {
			writeAdminErr(w, http.StatusBadRequest, "hot_window_max_mb must be in [1, 1048576]")
			return
		}
		if req.SnapshotMaxMBps != nil && (*req.SnapshotMaxMBps < 0 || *req.SnapshotMaxMBps > maxMBValue) {
			writeAdminErr(w, http.StatusBadRequest, "snapshot_max_mbps must be in [0, 1048576]")
			return
		}
		if req.SyncMode != "" || req.HotWindowMaxMB == nil && req.SnapshotMaxMBps == nil {
			if err := cs.cfg.SetReplPolicy(req.SyncMode, req.MinSyncReplicas, req.SyncTimeoutMs); err != nil {
				writeAdminErr(w, http.StatusBadRequest, err.Error())
				return
			}
		}
		if (req.HotWindowMaxMB != nil || req.SnapshotMaxMBps != nil) && cs.cfg.SetReplTuning != nil {
			if err := cs.cfg.SetReplTuning(req.HotWindowMaxMB, req.SnapshotMaxMBps); err != nil {
				writeAdminErr(w, http.StatusBadRequest, err.Error())
				return
			}
		}
		var st ReplAdminStatus
		if cs.cfg.GetReplStatus != nil {
			st = cs.cfg.GetReplStatus()
		}
		if st.Replicas == nil {
			st.Replicas = []ReplicaLagStatus{}
		}
		st.LatestVerifiedBackupLSN = eng.LatestVerifiedBackupLSN()
		st.ReplicaWALArchive = eng.ReplicaWALArchive()
		writeAdminJSON(w, http.StatusOK, st)
	default:
		writeAdminErr(w, http.StatusMethodNotAllowed, fmt.Sprintf("method %s not allowed (expected GET or POST)", r.Method))
	}
}
