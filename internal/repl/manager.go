package repl

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lunadb/internal/objstore"
	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

const (
	lsnTimeRingSize              = 4096
	replReadTimeout              = 15 * time.Second
	replWriteTimeout             = 10 * time.Second
	replSnapshotBootstrapTimeout = 10 * time.Minute
	replSnapshotChunkTimeout     = 30 * time.Second
	maxReplMBConfigValue   int64 = 1 << 20 // 1 TiB in MiB (prevents int64 << 20 overflow)
)

var errReplHotGap = errors.New("hot NSRepl gap detected before requested LSN")

func ackReadWindow(boot, wasTxDone bool) (readTO time.Duration, retryOnTimeout bool) {
	if boot && wasTxDone {
		return replSnapshotBootstrapTimeout, false
	}
	return replReadTimeout, boot && !wasTxDone
}

type replDynamicDeadlineReader struct {
	conn    net.Conn
	timeout *atomic.Int64
}

func (r replDynamicDeadlineReader) Read(p []byte) (int, error) {
	d := time.Duration(r.timeout.Load())
	if d <= 0 {
		d = replReadTimeout
	}
	_ = r.conn.SetReadDeadline(time.Now().Add(d))
	return r.conn.Read(p)
}


type replDeadlineWriter struct {
	conn    net.Conn
	timeout time.Duration
}

func (w replDeadlineWriter) Write(p []byte) (int, error) {
	_ = w.conn.SetWriteDeadline(time.Now().Add(w.timeout))
	return w.conn.Write(p)
}

type lsnTimeEntry struct {
	lsn    uint64
	tsNano int64
}

type replicaSession struct {
	id                   string
	remoteAddr           string
	conn                 net.Conn
	connectedAt          time.Time
	appliedLSN           atomic.Uint64
	lastAckAt            atomic.Int64 // UnixNano of latest ReplAckApplied (incl. heartbeat ACKs)
	bootstrapping        atomic.Bool
	snapshotTargetLSN    atomic.Uint64
	snapshotSent         atomic.Bool
	snapshotTransferDone atomic.Bool
	notifyCh             chan struct{}
}

// ReplPolicy describes the hot-reloadable synchronous replication durability policy.
type ReplPolicy struct {
	SyncMode        string `json:"sync_mode"`
	MinSyncReplicas int    `json:"min_sync_replicas"`
	SyncTimeoutMs   int64  `json:"sync_timeout_ms"`
	HotWindowMaxMB  int64  `json:"hot_window_max_mb"`
	SnapshotMaxMBps int64  `json:"snapshot_max_mbps"`
}

// ReplicaStatus captures per-replica live lag and quorum health telemetry.
type ReplicaStatus struct {
	ReplicaID     string  `json:"replica_id"`
	RemoteAddr    string  `json:"remote_addr,omitempty"`
	AppliedLSN    uint64  `json:"applied_lsn"`
	LagLSN        uint64  `json:"lag_lsn"`
	LagMs         float64 `json:"lag_ms"`
	InSync        bool    `json:"in_sync"`
	Bootstrapping bool    `json:"bootstrapping"`
	LastAckAt     string  `json:"last_ack_at,omitempty"`
}

// ReplStatusSnapshot is returned by GET /admin/repl and embedded in GET /admin/usage.
type ReplStatusSnapshot struct {
	SyncMode        string          `json:"sync_mode"`
	MinSyncReplicas int             `json:"min_sync_replicas"`
	SyncTimeoutMs   int64           `json:"sync_timeout_ms"`
	HotWindowMaxMB  int64           `json:"hot_window_max_mb"`
	SnapshotMaxMBps int64           `json:"snapshot_max_mbps"`
	PrimaryLSN      uint64          `json:"primary_lsn"`
	Term            uint64          `json:"term"`
	QuorumHealthy   bool            `json:"quorum_healthy"`
	InSyncCount     int             `json:"in_sync_count"`
	ConnectedCount  int             `json:"connected_count"`
	MaxLagLSN       uint64          `json:"max_lag_lsn"`
	MaxLagMs        float64         `json:"max_lag_ms"`
	Replicas        []ReplicaStatus `json:"replicas"`
}

// Manager coordinates Primary -> Replica WAL streaming, async/semi-sync/strict-sync ACKs, and local/S3 PITR WAL archiving.
type Manager struct {
	syncMode         string // "async" | "semi_sync" | "strict_sync" (protected by mu)
	minSyncReplicas  int    // >= 1 (protected by mu)
	syncTimeout      time.Duration
	strictSyncArmed  atomic.Bool
	archiveDir         string
	objClient          *objstore.Client
	encKey             []byte
	retentionHours     int
	hotWindowRecords   int
	hotWindowMaxBytes  atomic.Int64
	snapshotMaxMBps    atomic.Int64
	walArchiveMaxBytes atomic.Int64
	replicaWALArchive  atomic.Bool

	mu              sync.Mutex
	replicas        map[string]*replicaSession
	replayPins      map[*replicaSession]uint64
	lsnTimes        [lsnTimeRingSize]lsnTimeEntry
	ackCond         *sync.Cond
	archivedLSN     atomic.Uint64
	archivedLoaded  atomic.Bool
	lastSweep       time.Time
	closing         bool
	pruneRunning    bool
	prunePendingLSN uint64
	prunePendingHW  uint64

	archiverStarted atomic.Bool
	archiverNotify  chan struct{}
	quit            chan struct{}
	stopOnce        sync.Once
	wg              sync.WaitGroup
}

// ConfigureObjectStore attaches an optional zero-dependency S3/R2 client, encryption key, and WAL retention window.
func (m *Manager) ConfigureObjectStore(client *objstore.Client, encKey []byte, retentionHours int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.objClient = client
	if len(encKey) > 0 {
		m.encKey = append([]byte(nil), encKey...)
	} else {
		m.encKey = nil
	}
	m.retentionHours = retentionHours
	m.mu.Unlock()
}

func (m *Manager) hasArchiveTarget() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	has := m.archiveDir != "" || m.objClient != nil
	m.mu.Unlock()
	return has
}

// NewManager creates a replication & PITR manager.
func NewManager(syncMode string, syncTimeout time.Duration, archiveDir string) *Manager {
	mode := normalizeSyncMode(syncMode)
	if syncTimeout <= 0 {
		syncTimeout = 5 * time.Second
	}
	m := &Manager{
		syncMode:         mode,
		minSyncReplicas:  1,
		syncTimeout:      syncTimeout,
		archiveDir:       archiveDir,
		hotWindowRecords: 2048,
		replicas:         make(map[string]*replicaSession),
		replayPins:       make(map[*replicaSession]uint64),
		archiverNotify:   make(chan struct{}, 1),
		quit:             make(chan struct{}),
	}
	m.hotWindowMaxBytes.Store(defaultMaxHotWindowBytes)
	m.ackCond = sync.NewCond(&m.mu)
	return m
}

// SetHotWindowPolicy configures both the record-count and byte-size caps for retained hot NSRepl entries.
func (m *Manager) SetHotWindowPolicy(records int, maxBytes int64) {
	if m == nil {
		return
	}
	if records > 0 {
		m.mu.Lock()
		m.hotWindowRecords = records
		m.mu.Unlock()
	}
	if maxBytes > 0 {
		m.hotWindowMaxBytes.Store(maxBytes)
	}
}

// SetHotWindowMaxMB updates the retained NSRepl byte cap in MiB.
func (m *Manager) SetHotWindowMaxMB(mb int64) {
	if m == nil || mb <= 0 {
		return
	}
	if mb > maxReplMBConfigValue {
		mb = maxReplMBConfigValue
	}
	m.hotWindowMaxBytes.Store(mb << 20)
}

// HotWindowMaxMB returns the configured NSRepl byte cap in MiB.
func (m *Manager) HotWindowMaxMB() int64 {
	if m == nil {
		return defaultMaxHotWindowBytes >> 20
	}
	b := m.hotWindowMaxBytes.Load()
	if b <= 0 {
		return defaultMaxHotWindowBytes >> 20
	}
	return b >> 20
}

// SetSnapshotMaxMBps sets the WAN snapshot streaming bandwidth limit in MiB/s (0 = unlimited).
func (m *Manager) SetSnapshotMaxMBps(mbps int64) {
	if m == nil {
		return
	}
	if mbps < 0 {
		mbps = 0
	}
	if mbps > maxReplMBConfigValue {
		mbps = maxReplMBConfigValue
	}
	m.snapshotMaxMBps.Store(mbps)
}

// SnapshotMaxMBps returns the current WAN snapshot streaming rate cap in MiB/s.
func (m *Manager) SnapshotMaxMBps() int64 {
	if m == nil {
		return 0
	}
	return m.snapshotMaxMBps.Load()
}

// SetWALArchiveMaxBytes configures the local disk ring cap for .lwal.zst[.enc] files (0 = disabled).
func (m *Manager) SetWALArchiveMaxBytes(maxBytes int64) {
	if m == nil {
		return
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	m.walArchiveMaxBytes.Store(maxBytes)
}

// SetReplicaWALArchive enables or disables archiving replicated WAL records from a replica node.
func (m *Manager) SetReplicaWALArchive(enabled bool) {
	if m == nil {
		return
	}
	m.replicaWALArchive.Store(enabled)
}

func normalizeSyncMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "semi_sync":
		return "semi_sync"
	case "strict_sync":
		return "strict_sync"
	default:
		return "async"
	}
}

// ArmStrictSync enables or disables fail-closed quorum enforcement for strict_sync mode.
// Startup bootstrap keeps this unarmed until default users and listeners are ready.
func (m *Manager) ArmStrictSync(armed bool) {
	if m == nil {
		return
	}
	m.strictSyncArmed.Store(armed)
}

// GetReplPolicy returns the current durability policy safely.
func (m *Manager) GetReplPolicy() ReplPolicy {
	if m == nil {
		return ReplPolicy{SyncMode: "async", MinSyncReplicas: 1, SyncTimeoutMs: 5000}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return ReplPolicy{
		SyncMode:        m.syncMode,
		MinSyncReplicas: m.minSyncReplicas,
		SyncTimeoutMs:   m.syncTimeout.Milliseconds(),
		HotWindowMaxMB:  m.HotWindowMaxMB(),
		SnapshotMaxMBps: m.SnapshotMaxMBps(),
	}
}

// SetReplPolicy validates and hot-reloads replication durability settings without restarting the server.
func (m *Manager) SetReplPolicy(mode string, minSync int, timeout time.Duration) error {
	if m == nil {
		return store.ErrEngineClosed
	}
	norm := strings.ToLower(strings.TrimSpace(mode))
	if norm != "async" && norm != "semi_sync" && norm != "strict_sync" {
		return fmt.Errorf("invalid sync_mode %q (allowed: async, semi_sync, strict_sync)", mode)
	}
	if minSync < 1 {
		return fmt.Errorf("min_sync_replicas must be >= 1")
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	m.mu.Lock()
	m.syncMode = norm
	m.minSyncReplicas = minSync
	m.syncTimeout = timeout
	m.ackCond.Broadcast()
	m.mu.Unlock()
	slog.Info("Replication durability policy updated",
		"sync_mode", norm,
		"min_sync_replicas", minSync,
		"sync_timeout_ms", timeout.Milliseconds(),
	)
	return nil
}

func (m *Manager) eligibleWindow(syncTimeout time.Duration) time.Duration {
	w := 2 * syncTimeout
	if w < 10*time.Second {
		w = 10 * time.Second
	}
	return w
}

func (m *Manager) isReplicaEligibleLocked(s *replicaSession, nowNano int64, window time.Duration) bool {
	if s.bootstrapping.Load() {
		return false
	}
	lastAck := s.lastAckAt.Load()
	return lastAck > 0 && nowNano-lastAck <= int64(window)
}

func (m *Manager) recordLSNTimestamp(lsn uint64, tsNano int64) {
	if lsn == 0 {
		return
	}
	if tsNano <= 0 {
		tsNano = time.Now().UTC().UnixNano()
	}
	m.mu.Lock()
	m.lsnTimes[lsn%lsnTimeRingSize] = lsnTimeEntry{lsn: lsn, tsNano: tsNano}
	m.mu.Unlock()
}

func (m *Manager) lookupLagMsRingLocked(appliedLSN, primaryLSN uint64, lastAckNano, nowNano int64) (float64, bool) {
	if primaryLSN <= appliedLSN {
		return 0, true
	}
	nextLSN := appliedLSN + 1
	slot := m.lsnTimes[nextLSN%lsnTimeRingSize]
	if slot.lsn == nextLSN && slot.tsNano > 0 && nowNano >= slot.tsNano {
		return float64(nowNano-slot.tsNano) / float64(time.Millisecond), true
	}
	return 0, false
}

func computeFallbackLagMs(st storage.StorageEngine, appliedLSN, lastAckNano, nowNano int64) float64 {
	if st != nil {
		if raw, found, gErr := st.Get(context.Background(), storage.EncodeReplKey(uint64(appliedLSN)+1)); gErr == nil && found && len(raw) >= 29 {
			tsNano := int64(binary.LittleEndian.Uint64(raw[21:29]))
			if tsNano > 0 && nowNano >= tsNano {
				return float64(nowNano-tsNano) / float64(time.Millisecond)
			}
		}
	}
	if lastAckNano > 0 && nowNano >= lastAckNano {
		return float64(nowNano-lastAckNano) / float64(time.Millisecond)
	}
	return 0
}

// StatusSnapshot returns the current durability policy, quorum health, and per-replica lag telemetry.
func (m *Manager) StatusSnapshot() ReplStatusSnapshot {
	if m == nil {
		return ReplStatusSnapshot{
			SyncMode:        "async",
			MinSyncReplicas: 1,
			SyncTimeoutMs:   5000,
			HotWindowMaxMB:  defaultMaxHotWindowBytes >> 20,
			Term:            1,
			QuorumHealthy:   true,
			Replicas:        []ReplicaStatus{},
		}
	}
	eng := store.GetEngine()
	var primaryLSN uint64
	term := uint64(1)
	if eng != nil {
		primaryLSN = eng.LastLSN()
		term = eng.Term()
	}
	now := time.Now().UTC()
	nowNano := now.UnixNano()

	type pendingLagLookup struct {
		idx         int
		appliedLSN  uint64
		lastAckNano int64
	}
	var fallbacks []pendingLagLookup

	m.mu.Lock()
	mode := m.syncMode
	minSync := m.minSyncReplicas
	timeout := m.syncTimeout
	window := m.eligibleWindow(timeout)
	reps := make([]ReplicaStatus, 0, len(m.replicas))
	inSyncCount := 0
	var maxLagLSN uint64
	var maxLagMs float64
	for _, s := range m.replicas {
		applied := s.appliedLSN.Load()
		lastAckNano := s.lastAckAt.Load()
		booting := s.bootstrapping.Load()
		var lagLSN uint64
		if primaryLSN > applied {
			lagLSN = primaryLSN - applied
		}
		lagMs, resolved := m.lookupLagMsRingLocked(applied, primaryLSN, lastAckNano, nowNano)
		if !resolved {
			fallbacks = append(fallbacks, pendingLagLookup{
				idx:         len(reps),
				appliedLSN:  applied,
				lastAckNano: lastAckNano,
			})
		}
		inSync := m.isReplicaEligibleLocked(s, nowNano, window)
		if inSync {
			inSyncCount++
		}
		if lagLSN > maxLagLSN {
			maxLagLSN = lagLSN
		}
		if resolved && lagMs > maxLagMs {
			maxLagMs = lagMs
		}
		var lastAckStr string
		if lastAckNano > 0 {
			lastAckStr = time.Unix(0, lastAckNano).UTC().Format(time.RFC3339Nano)
		}
		reps = append(reps, ReplicaStatus{
			ReplicaID:     s.id,
			RemoteAddr:    s.remoteAddr,
			AppliedLSN:    applied,
			LagLSN:        lagLSN,
			LagMs:         lagMs,
			InSync:        inSync,
			Bootstrapping: booting,
			LastAckAt:     lastAckStr,
		})
	}
	m.mu.Unlock()

	if len(fallbacks) > 0 {
		var st storage.StorageEngine
		if eng != nil {
			if gotSt, err := eng.Storage(); err == nil {
				st = gotSt
			}
		}
		for _, fb := range fallbacks {
			lagMs := computeFallbackLagMs(st, int64(fb.appliedLSN), fb.lastAckNano, nowNano)
			reps[fb.idx].LagMs = lagMs
			if lagMs > maxLagMs {
				maxLagMs = lagMs
			}
		}
	}

	sort.Slice(reps, func(i, j int) bool { return reps[i].ReplicaID < reps[j].ReplicaID })
	quorumHealthy := mode != "strict_sync" || inSyncCount >= minSync
	return ReplStatusSnapshot{
		SyncMode:        mode,
		MinSyncReplicas: minSync,
		SyncTimeoutMs:   timeout.Milliseconds(),
		HotWindowMaxMB:  m.HotWindowMaxMB(),
		SnapshotMaxMBps: m.SnapshotMaxMBps(),
		PrimaryLSN:      primaryLSN,
		Term:            term,
		QuorumHealthy:   quorumHealthy,
		InSyncCount:     inSyncCount,
		ConnectedCount:  len(reps),
		MaxLagLSN:       maxLagLSN,
		MaxLagMs:        maxLagMs,
		Replicas:        reps,
	}
}

// PreCommitCheck runs before local Pebble commit (outside ckptMu/replCommitMu).
// In strict_sync mode once armed, it fails closed if fewer than minSyncReplicas eligible replicas are connected.
func (m *Manager) PreCommitCheck() error {
	if m == nil || !m.strictSyncArmed.Load() {
		return nil
	}
	nowNano := time.Now().UTC().UnixNano()
	m.mu.Lock()
	mode := m.syncMode
	if mode != "strict_sync" {
		m.mu.Unlock()
		return nil
	}
	required := m.minSyncReplicas
	window := m.eligibleWindow(m.syncTimeout)
	eligible := 0
	for _, s := range m.replicas {
		if m.isReplicaEligibleLocked(s, nowNano, window) {
			eligible++
		}
	}
	m.mu.Unlock()
	if eligible < required {
		return fmt.Errorf("%w: need %d in-sync replica(s), have %d", store.ErrSyncQuorumUnavailable, required, eligible)
	}
	return nil
}

// SetHotWindowRecords configures how many recent NSRepl records are retained in Pebble before pruning
// (always additionally bounded by <= 32 MiB of serialized NSRepl payload).
func (m *Manager) SetHotWindowRecords(records int) {
	if m == nil || records <= 0 {
		return
	}
	m.mu.Lock()
	m.hotWindowRecords = records
	m.mu.Unlock()
}

// ConnectedReplicaCount returns the number of currently streaming replicas.
func (m *Manager) ConnectedReplicaCount() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.replicas)
}

// WaitReplicasCaughtUp wakes all connected replicas and blocks until every connected replica has ACKed
// at least targetLSN, all replicas disconnect, timeout elapses, or the manager shuts down.
func (m *Manager) WaitReplicasCaughtUp(targetLSN uint64, timeout time.Duration) bool {
	if m == nil || targetLSN == 0 {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.replicas) == 0 {
		return true
	}
	for _, s := range m.replicas {
		select {
		case s.notifyCh <- struct{}{}:
		default:
		}
	}
	if timeout <= 0 {
		for _, s := range m.replicas {
			if s.appliedLSN.Load() < targetLSN {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(timeout)
	timer := time.AfterFunc(timeout, func() {
		m.mu.Lock()
		m.ackCond.Broadcast()
		m.mu.Unlock()
	})
	defer timer.Stop()

	for {
		allCaughtUp := true
		for _, s := range m.replicas {
			if s.appliedLSN.Load() < targetLSN {
				allCaughtUp = false
				break
			}
		}
		if allCaughtUp || len(m.replicas) == 0 {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-m.quit:
			return false
		default:
		}
		m.ackCond.Wait()
	}
}

// OnCommitHook is invoked by store.Engine immediately after a durable commit writes its ReplRecord.
func (m *Manager) OnCommitHook(lsn uint64, recBytes []byte) error {
	if m == nil {
		return nil
	}
	var commitTS int64
	if len(recBytes) >= 29 {
		commitTS = int64(binary.LittleEndian.Uint64(recBytes[21:29]))
	}
	m.recordLSNTimestamp(lsn, commitTS)

	m.mu.Lock()
	mode := m.syncMode
	hasReplicas := len(m.replicas) > 0
	for _, s := range m.replicas {
		select {
		case s.notifyCh <- struct{}{}:
		default:
		}
	}
	m.mu.Unlock()

	// Batch PITR WAL archiving: only wake the archiver early when >= 1024 records have accumulated
	// (otherwise the periodic 2s ticker and graceful Close() flush cleanly without competing with hot WAL fsyncs).
	if m.hasArchiveTarget() {
		archived := m.archivedLSN.Load()
		if lsn > archived && lsn-archived >= 1024 {
			select {
			case m.archiverNotify <- struct{}{}:
			default:
			}
		}
	} else if !hasReplicas && lsn%512 == 0 {
		// Standalone mode without PITR archive target: keep NSRepl bounded to hotWindowRecords (<= 32 MiB) for CDC watchers!
		m.mu.Lock()
		hw := m.hotWindowRecords
		m.mu.Unlock()
		if hw <= 0 {
			hw = 2048
		}
		if lsn > uint64(hw) {
			m.schedulePrune(lsn, uint64(hw))
		}
	}

	if (mode == "strict_sync" && m.strictSyncArmed.Load()) || (mode == "semi_sync" && hasReplicas) {
		waitStart := time.Now()
		var timer *time.Timer
		var lastTimeout time.Duration
		scheduleTimer := func(d time.Duration) {
			if timer != nil {
				timer.Stop()
			}
			timer = time.AfterFunc(d, func() {
				m.mu.Lock()
				m.ackCond.Broadcast()
				m.mu.Unlock()
			})
		}
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()

		m.mu.Lock()
		for {
			curMode := m.syncMode
			required := m.minSyncReplicas
			curTimeout := m.syncTimeout
			armed := m.strictSyncArmed.Load()

			if curMode == "async" || (curMode == "strict_sync" && !armed) {
				m.mu.Unlock()
				return nil
			}
			deadline := waitStart.Add(curTimeout)
			if curTimeout != lastTimeout {
				lastTimeout = curTimeout
				if rem := time.Until(deadline); rem > 0 {
					scheduleTimer(rem)
				}
			}
			window := m.eligibleWindow(curTimeout)
			nowNano := time.Now().UTC().UnixNano()

			if curMode == "strict_sync" {
				ackedCount := 0
				eligibleCount := 0
				for _, s := range m.replicas {
					if m.isReplicaEligibleLocked(s, nowNano, window) {
						eligibleCount++
						if s.appliedLSN.Load() >= lsn {
							ackedCount++
						}
					}
				}
				if ackedCount >= required {
					m.mu.Unlock()
					return nil
				}
				if eligibleCount < required {
					m.mu.Unlock()
					return fmt.Errorf("%w: quorum dropped during commit lsn=%d (need %d, eligible %d, acked %d)", store.ErrSyncQuorumUnavailable, lsn, required, eligibleCount, ackedCount)
				}
				if !time.Now().Before(deadline) {
					m.mu.Unlock()
					return fmt.Errorf("%w: timed out waiting for %d replica ACK(s) at lsn=%d (acked %d)", store.ErrSyncQuorumUnavailable, required, lsn, ackedCount)
				}
			} else if curMode == "semi_sync" {
				ackedCount := 0
				for _, s := range m.replicas {
					if m.isReplicaEligibleLocked(s, nowNano, window) && s.appliedLSN.Load() >= lsn {
						ackedCount++
					}
				}
				if ackedCount >= required || len(m.replicas) == 0 {
					m.mu.Unlock()
					return nil
				}
				if !time.Now().Before(deadline) {
					slog.Warn("Semi-sync replication ACK timeout; continuing asynchronously", "lsn", lsn, "acked", ackedCount, "required", required, "timeout", curTimeout)
					m.mu.Unlock()
					return nil
				}
			}

			select {
			case <-m.quit:
				m.mu.Unlock()
				if curMode == "strict_sync" {
					return store.ErrEngineClosed
				}
				return nil
			default:
			}
			m.ackCond.Wait()
		}
	}
	return nil
}

// ServeReplStream handles an authenticated CmdReplStream session on the primary node.
func (m *Manager) ServeReplStream(conn net.Conn, fromLSN uint64, replicaID string) error {
	eng := store.GetEngine()
	if eng == nil {
		return store.ErrEngineClosed
	}
	if eng.IsReplica() {
		return nil
	}
	if replicaID == "" {
		replicaID = conn.RemoteAddr().String()
	}
	// Ensure replication logging is enabled on the primary so future commits record to NSRepl!
	eng.SetReplicationEnabled(true)

	cursorLSN := fromLSN
	lastLSN := eng.LastLSN()

	// Determine whether the replica needs an initial Checkpoint() snapshot bootstrap (or forced timeline resync)
	// BEFORE inserting sess into m.replicas so strict_sync never observes a half-initialized replica.
	// Before falling back to a full snapshot, check whether contiguous local .lwal.zst[.enc] archive segments cover the gap.
	needsSnapshot := false
	var archiveReplaySegs []walArchiveSeg
	var archiveReplayStop uint64
	if fromLSN == protocol.ReplForceSnapshotLSN || fromLSN > lastLSN {
		needsSnapshot = true
	} else if lastLSN > 0 {
		if fromLSN == 0 {
			needsSnapshot = true
		} else if fromLSN < lastLSN {
			firstAvail, hasAny := firstAvailableReplLSN(eng)
			if !hasAny || firstAvail > fromLSN+1 {
				stopEnd := lastLSN
				if hasAny && firstAvail-1 < stopEnd {
					stopEnd = firstAvail - 1
				}
				m.mu.Lock()
				archDir := m.archiveDir
				encKey := append([]byte(nil), m.encKey...)
				m.mu.Unlock()
				if archDir != "" {
					if segs, ok := findContiguousArchiveSegments(archDir, fromLSN, stopEnd); ok {
						archiveReplaySegs = segs
						archiveReplayStop = stopEnd
						_ = encKey
					} else {
						needsSnapshot = true
					}
				} else {
					needsSnapshot = true
				}
			}
		}
	}

	now := time.Now().UTC()
	remoteAddr := ""
	if conn.RemoteAddr() != nil {
		remoteAddr = conn.RemoteAddr().String()
	}
	sess := &replicaSession{
		id:          replicaID,
		remoteAddr:  remoteAddr,
		conn:        conn,
		connectedAt: now,
		notifyCh:    make(chan struct{}, 1),
	}
	if needsSnapshot {
		sess.appliedLSN.Store(0)
		sess.lastAckAt.Store(0)
		sess.bootstrapping.Store(true)
	} else {
		sess.appliedLSN.Store(fromLSN)
		sess.lastAckAt.Store(now.UnixNano())
	}

	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	m.replicas[replicaID] = sess
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		if m.replicas[replicaID] == sess {
			delete(m.replicas, replicaID)
		}
		m.ackCond.Broadcast()
		m.mu.Unlock()
		slog.Info("Replica disconnected from WAL stream", "replica_id", replicaID, "applied_lsn", sess.appliedLSN.Load())
	}()

	slog.Info("Replica connected for WAL streaming", "replica_id", replicaID, "from_lsn", fromLSN)

	// Sliding per-operation read/write deadlines keep stalled sockets bounded while respecting heartbeats.
	_ = conn.SetDeadline(time.Time{})
	bw := bufio.NewWriterSize(replDeadlineWriter{conn: conn, timeout: replWriteTimeout}, 64*1024)

	// Background ACK reader
	streamDone := make(chan struct{})
	defer close(streamDone)
	ackClosed := make(chan struct{})
	cancelSnap := make(chan struct{})
	var cancelSnapOnce sync.Once
	stopSnap := func() { cancelSnapOnce.Do(func() { close(cancelSnap) }) }
	defer stopSnap()

	go func() {
		defer close(ackClosed)
		defer stopSnap()
		var hdr [9]byte
		for {
			boot := sess.bootstrapping.Load()
			// Capture txDone BEFORE arming the read deadline so a flip to true while io.ReadFull
			// blocks on the 15s streaming deadline does NOT prematurely abort the 10m restore window (P0-1).
			wasTxDone := sess.snapshotTransferDone.Load()
			readTO, retryOnTimeout := ackReadWindow(boot, wasTxDone)
			_ = conn.SetReadDeadline(time.Now().Add(readTO))
			if _, err := io.ReadFull(conn, hdr[:]); err != nil {
				// While snapshot archive bytes were streaming when this deadline was armed,
				// read timeouts are expected because the replica ACKs only after transfer + restore.
				if ne, ok := err.(net.Error); ok && ne.Timeout() && retryOnTimeout {
					select {
					case <-streamDone:
						return
					case <-m.quit:
						return
					default:
						continue
					}
				}
				return
			}
			if hdr[0] == protocol.ReplAckApplied {
				ackLSN := binary.LittleEndian.Uint64(hdr[1:9])
				if sess.bootstrapping.Load() {
					if !sess.snapshotSent.Load() {
						continue
					}
					snapTarget := sess.snapshotTargetLSN.Load()
					if ackLSN < snapTarget {
						continue
					}
					sess.lastAckAt.Store(time.Now().UTC().UnixNano())
					for {
						prev := sess.appliedLSN.Load()
						if ackLSN <= prev {
							break
						}
						if sess.appliedLSN.CompareAndSwap(prev, ackLSN) {
							break
						}
					}
					sess.bootstrapping.Store(false)
				} else {
					sess.lastAckAt.Store(time.Now().UTC().UnixNano())
					for {
						prev := sess.appliedLSN.Load()
						if ackLSN <= prev {
							break
						}
						if sess.appliedLSN.CompareAndSwap(prev, ackLSN) {
							break
						}
					}
				}
				m.mu.Lock()
				m.ackCond.Broadcast()
				m.mu.Unlock()
			}
		}
	}()

	if needsSnapshot {
		snapLSN, err := sendSnapshotFrame(bw, eng, &m.snapshotMaxMBps, cancelSnap, func(baseLSN uint64) {
			// Publish target LSN + snapshotSent BEFORE any archive bytes flush onto the socket
			// (including auto-flushes from bufio.Writer on exact 64 KiB boundaries and final bw.Flush())
			// so an immediate replica ACK is never discarded.
			sess.snapshotTargetLSN.Store(baseLSN)
			sess.snapshotSent.Store(true)
		})
		if err != nil {
			return fmt.Errorf("failed to stream base snapshot to replica %s: %w", replicaID, err)
		}
		if err := bw.Flush(); err != nil {
			return err
		}
		// Start post-transfer restore ACK countdown only AFTER every snapshot byte is flushed on the wire.
		sess.snapshotTransferDone.Store(true)
		cursorLSN = snapLSN
		slog.Info("Streamed base snapshot checkpoint to replica", "replica_id", replicaID, "base_lsn", snapLSN, "max_mbps", m.snapshotMaxMBps.Load())
	} else if len(archiveReplaySegs) > 0 {
		m.mu.Lock()
		encKey := append([]byte(nil), m.encKey...)
		m.replayPins[sess] = cursorLSN + 1
		m.mu.Unlock()
		newCursor, err := streamArchivedReplRecords(bw, archiveReplaySegs, encKey, cursorLSN, archiveReplayStop)
		m.mu.Lock()
		delete(m.replayPins, sess)
		m.mu.Unlock()
		if err != nil {
			return fmt.Errorf("failed to replay local WAL archive to replica %s: %w", replicaID, err)
		}
		if err := bw.Flush(); err != nil {
			return err
		}
		cursorLSN = newCursor
		slog.Info("Replayed contiguous local WAL archive segments to replica", "replica_id", replicaID, "segments", len(archiveReplaySegs), "up_to_lsn", cursorLSN)
	}

	heartbeat := time.NewTicker(3 * time.Second)
	defer heartbeat.Stop()

	sendHeartbeat := func() error {
		var hb [9]byte
		hb[0] = protocol.ReplFrameHeartbeat
		binary.LittleEndian.PutUint64(hb[1:9], eng.LastLSN())
		if _, err := bw.Write(hb[:]); err != nil {
			return err
		}
		return bw.Flush()
	}

	for {
		if eng.IsReplica() {
			return nil
		}
		// Drain all available WAL records > cursorLSN in NSRepl
		sentAny, newCursor, err := streamPendingReplRecords(bw, eng, cursorLSN)
		if err != nil {
			if errors.Is(err, errReplHotGap) {
				// Hot NSRepl pruned past cursorLSN concurrently; close stream cleanly so replica
				// reconnects and catches up via archive replay or snapshot instead of diverging.
				slog.Warn("Closing replica stream due to hot NSRepl gap; replica will resync", "replica_id", replicaID, "cursor_lsn", cursorLSN, "error", err)
				return nil
			}
			return err
		}
		if sentAny {
			if err := bw.Flush(); err != nil {
				return err
			}
			cursorLSN = newCursor
			select {
			case <-heartbeat.C:
				if err := sendHeartbeat(); err != nil {
					return err
				}
			case <-ackClosed:
				return nil
			case <-m.quit:
				return nil
			default:
			}
			continue
		}

		select {
		case <-sess.notifyCh:
		case <-heartbeat.C:
			if err := sendHeartbeat(); err != nil {
				return err
			}
		case <-ackClosed:
			return nil
		case <-m.quit:
			return nil
		}
	}
}

func firstAvailableReplLSN(eng *store.Engine) (uint64, bool) {
	st, err := eng.Storage()
	if err != nil {
		return 0, false
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(1),
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	})
	if err != nil {
		return 0, false
	}
	defer it.Close()
	if !it.First() || !it.Valid() {
		return 0, false
	}
	lsn, ok := storage.DecodeReplLSN(it.Key())
	return lsn, ok
}

type walArchiveSeg struct {
	path     string
	name     string
	term     uint64
	startLSN uint64
	endLSN   uint64
	size     int64
	modTime  time.Time
}

func listWALArchiveSegs(dir string) []walArchiveSeg {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var segs []walArchiveSeg
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		term, startLSN, endLSN, ok := store.ParseWALSegmentMeta(name)
		if !ok {
			continue
		}
		fi, fErr := e.Info()
		if fErr != nil {
			continue
		}
		segs = append(segs, walArchiveSeg{
			path:     filepath.Join(dir, name),
			name:     name,
			term:     term,
			startLSN: startLSN,
			endLSN:   endLSN,
			size:     fi.Size(),
			modTime:  fi.ModTime(),
		})
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].startLSN != segs[j].startLSN {
			return segs[i].startLSN < segs[j].startLSN
		}
		if segs[i].endLSN != segs[j].endLSN {
			return segs[i].endLSN < segs[j].endLSN
		}
		if segs[i].term != segs[j].term {
			return segs[i].term > segs[j].term // Prefer higher term on identical LSN range (P1-5)
		}
		return segs[i].modTime.After(segs[j].modTime)
	})
	deduped := make([]walArchiveSeg, 0, len(segs))
	for _, sg := range segs {
		if len(deduped) > 0 && deduped[len(deduped)-1].startLSN == sg.startLSN && deduped[len(deduped)-1].endLSN == sg.endLSN {
			continue
		}
		deduped = append(deduped, sg)
	}
	return deduped
}

func findContiguousArchiveSegments(dir string, fromLSN, stopEnd uint64) ([]walArchiveSeg, bool) {
	if stopEnd <= fromLSN {
		return nil, false
	}
	all := listWALArchiveSegs(dir)
	if len(all) == 0 {
		return nil, false
	}
	expected := fromLSN + 1
	var chosen []walArchiveSeg
	for _, seg := range all {
		if seg.endLSN < expected {
			continue
		}
		if seg.startLSN > expected {
			return nil, false
		}
		chosen = append(chosen, seg)
		expected = seg.endLSN + 1
		if expected > stopEnd {
			return chosen, true
		}
	}
	return nil, false
}

func streamArchivedReplRecords(w io.Writer, segs []walArchiveSeg, encKey []byte, afterLSN, stopEnd uint64) (uint64, error) {
	cur := afterLSN
	var hdr [13]byte
	for _, seg := range segs {
		f, err := os.Open(seg.path)
		if err != nil {
			return cur, err
		}
		rawRecs, rErr := store.ReadWALArchiveSegmentFromReader(f, encKey, seg.name)
		_ = f.Close()
		if rErr != nil {
			return cur, rErr
		}
		for _, raw := range rawRecs {
			rec, dErr := store.DecodeReplRecord(raw)
			if dErr != nil {
				return cur, dErr
			}
			if rec.LSN <= cur {
				continue
			}
			if rec.LSN > stopEnd {
				return cur, nil
			}
			if rec.LSN != cur+1 {
				return cur, fmt.Errorf("non-contiguous WAL archive record: got %d want %d", rec.LSN, cur+1)
			}
			hdr[0] = protocol.ReplFrameRecord
			binary.LittleEndian.PutUint64(hdr[1:9], rec.LSN)
			binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(raw)))
			if _, err := w.Write(hdr[:]); err != nil {
				return cur, err
			}
			if _, err := w.Write(raw); err != nil {
				return cur, err
			}
			cur = rec.LSN
		}
	}
	if cur < stopEnd {
		return cur, fmt.Errorf("WAL archive ended early at LSN %d (wanted %d)", cur, stopEnd)
	}
	return cur, nil
}

type pacedReader struct {
	r               io.Reader
	snapshotMaxMBps *atomic.Int64
	staticBPS       int64
	cancel          <-chan struct{}
	start           time.Time
	readTotal       int64
}

func (p *pacedReader) currentBPS() int64 {
	if p.snapshotMaxMBps != nil {
		mbps := p.snapshotMaxMBps.Load()
		if mbps <= 0 {
			return 0
		}
		if mbps > maxReplMBConfigValue {
			mbps = maxReplMBConfigValue
		}
		return mbps << 20
	}
	return p.staticBPS
}

func (p *pacedReader) Read(buf []byte) (int, error) {
	const maxChunk = 64 * 1024
	if len(buf) > maxChunk {
		buf = buf[:maxChunk]
	}
	n, err := p.r.Read(buf)
	if n > 0 {
		bps := p.currentBPS()
		if bps > 0 {
			p.readTotal += int64(n)
			target := time.Duration(float64(p.readTotal) / float64(bps) * float64(time.Second))
			elapsed := time.Since(p.start)
			// Clamp accumulated burst credit to at most 1s after WAN stalls (P2-1).
			if elapsed-target > time.Second {
				p.start = time.Now()
				p.readTotal = int64(n)
				target = time.Duration(float64(p.readTotal) / float64(bps) * float64(time.Second))
				elapsed = 0
			}
			if wait := target - elapsed; wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-p.cancel:
					timer.Stop()
					return n, fmt.Errorf("snapshot stream aborted")
				}
			}
		} else {
			p.start = time.Now()
			p.readTotal = 0
		}
	}
	return n, err
}

func sendSnapshotFrame(w io.Writer, eng *store.Engine, maxMBpsRef *atomic.Int64, cancel <-chan struct{}, onBeforeFlush func(snapLSN uint64)) (uint64, error) {
	tmpDir := filepath.Join(eng.DataDir(), "tmp")
	if err := os.MkdirAll(tmpDir, 0750); err != nil {
		return 0, err
	}
	tmpArchive := filepath.Join(tmpDir, fmt.Sprintf("repl_snap_%d.tar.zst", time.Now().UnixNano()))
	defer func() { _ = os.Remove(tmpArchive) }()

	manifest, err := store.CreateEphemeralSnapshotBackup(tmpArchive)
	if err != nil {
		return 0, err
	}
	f, err := os.Open(tmpArchive)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if onBeforeFlush != nil {
		onBeforeFlush(manifest.BaseLSN)
	}

	var hdr [17]byte
	hdr[0] = protocol.ReplFrameSnapshot
	binary.LittleEndian.PutUint64(hdr[1:9], manifest.BaseLSN)
	binary.LittleEndian.PutUint64(hdr[9:17], uint64(fi.Size()))
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	src := io.Reader(f)
	if maxMBpsRef != nil {
		src = &pacedReader{
			r:               f,
			snapshotMaxMBps: maxMBpsRef,
			cancel:          cancel,
			start:           time.Now(),
		}
	}
	if _, err := io.Copy(w, src); err != nil {
		return 0, err
	}
	return manifest.BaseLSN, nil
}

func streamPendingReplRecords(w io.Writer, eng *store.Engine, afterLSN uint64) (bool, uint64, error) {
	// Strictly bound upper LSN to the engine's contiguous durable watermark so replicas never observe an uncommitted gap.
	durableWatermark := eng.LastLSN()
	if durableWatermark <= afterLSN {
		return false, afterLSN, nil
	}
	st, err := eng.Storage()
	if err != nil {
		return false, afterLSN, err
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(afterLSN + 1),
		UpperBound: storage.EncodeReplKey(durableWatermark + 1),
	})
	if err != nil {
		return false, afterLSN, err
	}
	defer it.Close()

	sent := false
	cur := afterLSN
	expected := afterLSN + 1
	var hdr [13]byte
	for it.First(); it.Valid(); it.Next() {
		lsn, ok := storage.DecodeReplLSN(it.Key())
		if !ok {
			continue
		}
		if lsn != expected {
			return sent, cur, fmt.Errorf("%w: got %d want %d", errReplHotGap, lsn, expected)
		}
		val := it.Value()
		hdr[0] = protocol.ReplFrameRecord
		binary.LittleEndian.PutUint64(hdr[1:9], lsn)
		binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(val)))
		if _, err := w.Write(hdr[:]); err != nil {
			return sent, cur, err
		}
		if _, err := w.Write(val); err != nil {
			return sent, cur, err
		}
		cur = lsn
		expected = lsn + 1
		sent = true
		obs.Global.ReplRecordsSent.Add(1)
	}
	return sent, cur, it.Error()
}

// StartPITRArchiver runs the background WAL segment archiver and NSRepl/S3 retention pruner (idempotent).
func (m *Manager) StartPITRArchiver(interval time.Duration) {
	if m == nil || !m.hasArchiveTarget() {
		return
	}
	if m.archiverStarted.Swap(true) {
		return
	}
	if interval <= 0 {
		interval = 2 * time.Second
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.archiverNotify:
				m.ArchiveOnce()
			case <-ticker.C:
				m.ArchiveOnce()
			case <-m.quit:
				m.ArchiveOnce()
				return
			}
		}
	}()
	slog.Info("PITR WAL archiver started", "archive_dir", m.archiveDir, "s3_enabled", m.objClient != nil)
}

// PruneRetentionNow runs one safe WAL retention sweep, deleting archived segments older than retentionHours
// ONLY if their endLSN <= eng.LatestVerifiedBackupLSN().
func (m *Manager) PruneRetentionNow(ctx context.Context, now time.Time) (int, error) {
	if m == nil {
		return 0, nil
	}
	m.mu.Lock()
	retHours := m.retentionHours
	objClient := m.objClient
	archDir := m.archiveDir
	m.mu.Unlock()
	if retHours <= 0 {
		return 0, nil
	}
	eng := store.GetEngine()
	if eng == nil {
		return 0, nil
	}
	anchorLSN := eng.LatestVerifiedBackupLSN()
	if anchorLSN == 0 {
		return 0, nil
	}
	cutoff := now.Add(-time.Duration(retHours) * time.Hour)
	return store.PruneExpiredWALArchives(ctx, archDir, objClient, eng.ClusterID(), cutoff, anchorLSN)
}

// ArchiveOnce flushes unarchived NSRepl records into compressed .lwal.zst[.enc] segments (local and/or S3/R2)
// and safely prunes old NSRepl and expired archived WAL segments.
func (m *Manager) ArchiveOnce() {
	if m == nil || !m.hasArchiveTarget() {
		return
	}
	eng := store.GetEngine()
	if eng == nil || (eng.IsReplica() && !m.replicaWALArchive.Load()) {
		return
	}
	st, err := eng.Storage()
	if err != nil {
		return
	}
	m.mu.Lock()
	archDir := m.archiveDir
	objClient := m.objClient
	encKey := append([]byte(nil), m.encKey...)
	retHours := m.retentionHours
	needSweep := retHours > 0 && time.Since(m.lastSweep) >= 15*time.Minute
	if needSweep {
		m.lastSweep = time.Now()
	}
	m.mu.Unlock()

	archivedLSNMetaKey := storage.EncodeMetaKey(storage.MetaRepl, []byte("archived_lsn"))
	if m.archivedLoaded.CompareAndSwap(false, true) && m.archivedLSN.Load() == 0 {
		if raw, found, gErr := st.Get(context.Background(), archivedLSNMetaKey); gErr == nil && found && len(raw) == 8 {
			m.archivedLSN.Store(binary.BigEndian.Uint64(raw))
		}
	}

	// Strictly bound archiving to the engine's contiguous durable watermark so .lwal.zst segments are always gap-free.
	durableWatermark := eng.LastLSN()
	term := eng.Term()
	clusterID := eng.ClusterID()
	const maxRecordsPerSegment = 4096
	const maxSegmentRawBytes = 4 << 20 // 4 MiB per archived segment to bound peak memory under low-memory cgroups
	var lastArchived uint64

	localWriteFailed := false
	s3UploadFailed := false
	for {
		startLSN := m.archivedLSN.Load() + 1
		if durableWatermark < startLSN {
			break
		}
		it, err := st.NewIter(context.Background(), storage.IterOptions{
			LowerBound: storage.EncodeReplKey(startLSN),
			UpperBound: storage.EncodeReplKey(durableWatermark + 1),
		})
		if err != nil {
			break
		}
		var rawRecords [][]byte
		var rawBytes int
		var minLSN, maxLSN uint64
		for it.First(); it.Valid() && len(rawRecords) < maxRecordsPerSegment; it.Next() {
			lsn, ok := storage.DecodeReplLSN(it.Key())
			if !ok {
				continue
			}
			val := it.Value()
			if len(rawRecords) > 0 && rawBytes+len(val) > maxSegmentRawBytes {
				break
			}
			if minLSN == 0 {
				minLSN = lsn
			}
			maxLSN = lsn
			rawRecords = append(rawRecords, append([]byte(nil), val...))
			rawBytes += len(val)
		}
		_ = it.Close()

		if len(rawRecords) == 0 {
			break
		}
		segBytes, encErr := store.EncodeWALArchiveSegmentBytes(rawRecords, encKey)
		if encErr != nil {
			slog.Warn("PITR WAL segment encoding failed", "min_lsn", minLSN, "max_lsn", maxLSN, "error", encErr)
			break
		}
		rawRecords = nil // Release raw record buffers immediately after encoding
		ext := ".lwal.zst"
		if len(encKey) > 0 {
			ext = ".lwal.zst.enc"
		}
		var segFileName string
		if term > 0 {
			segFileName = fmt.Sprintf("term_%08d_lsn_%016d_%016d%s", term, minLSN, maxLSN, ext)
		} else {
			segFileName = fmt.Sprintf("lsn_%016d_%016d%s", minLSN, maxLSN, ext)
		}
		if archDir != "" {
			if mkErr := os.MkdirAll(archDir, 0750); mkErr != nil {
				slog.Warn("Local PITR WAL archive dir creation failed", "archive_dir", archDir, "error", mkErr)
				localWriteFailed = true
				break
			}
			if wErr := storage.AtomicWriteFile(filepath.Join(archDir, segFileName), segBytes, 0640); wErr != nil {
				slog.Warn("Local PITR WAL archive segment write failed", "min_lsn", minLSN, "max_lsn", maxLSN, "error", wErr)
				localWriteFailed = true
				break
			}
		}
		if objClient != nil {
			s3Key := objClient.JoinKey(path.Join("wal", clusterID, segFileName))
			upCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			upErr := objClient.PutObject(upCtx, s3Key, segBytes, "application/octet-stream")
			cancel()
			if upErr != nil {
				slog.Warn("S3 PITR WAL segment upload failed", "key", s3Key, "error", upErr)
				s3UploadFailed = true
				break
			}
		}
		m.archivedLSN.Store(maxLSN)
		persistArchivedLSN(st, maxLSN)
		lastArchived = maxLSN
		if archDir != "" {
			m.enforceLocalWALArchiveCap(archDir)
		}
		if maxLSN >= durableWatermark {
			break
		}
	}

	if needSweep {
		if pruned, sErr := m.PruneRetentionNow(context.Background(), time.Now().UTC()); sErr == nil && pruned > 0 {
			slog.Info("Pruned expired WAL archive segments", "pruned_segments", pruned)
		}
	}

	if archDir != "" {
		m.enforceLocalWALArchiveCap(archDir)
	}

	if lastArchived == 0 {
		// Emergency anti-ErrDiskFull pruning when local archive or S3 is failing while a disk ring cap is active.
		if (s3UploadFailed || localWriteFailed) && m.walArchiveMaxBytes.Load() > 0 {
			m.mu.Lock()
			hw := m.hotWindowRecords
			m.mu.Unlock()
			if hw <= 0 {
				hw = 2048
			}
			m.pruneNSReplWithWatermark(st, durableWatermark, uint64(hw))
		}
		return
	}

	// Safe NSRepl pruning: never delete records still needed by any live non-bootstrapping replica,
	// excluding replicas that are currently bootstrapping or replaying from local archive (P1-3).
	firstAvail, hasAvail := firstAvailableReplLSN(eng)
	safePruneLSN := lastArchived
	m.mu.Lock()
	hw := m.hotWindowRecords
	for _, s := range m.replicas {
		if s.bootstrapping.Load() {
			continue
		}
		rLSN := s.appliedLSN.Load()
		if archDir != "" && hasAvail && rLSN+1 < firstAvail {
			continue
		}
		if rLSN < safePruneLSN {
			safePruneLSN = rLSN
		}
	}
	m.mu.Unlock()
	if hw <= 0 {
		hw = 2048
	}

	// Retain a bounded hot window (hotWindowRecords, capped at configured hotWindowMaxBytes) for brief replica/CDC reconnects.
	// Store commits already persist monotonic MetaRepl/last_lsn atomically, so pruners never overwrite it.
	m.pruneNSReplWithWatermark(st, safePruneLSN, uint64(hw))
	// Always enforce the hard byte ceiling on NSRepl even if a lagging replica pinned safePruneLSN low (P1-3).
	if safePruneLSN < durableWatermark {
		m.enforceHardNSReplByteCap(st, durableWatermark)
	}
}

const defaultMaxHotWindowBytes = 32 << 20 // 32 MiB default ceiling on retained NSRepl window

func persistArchivedLSN(st storage.StorageEngine, lsn uint64) {
	if st == nil {
		return
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], lsn)
	b := st.NewBatch(false)
	_ = b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("archived_lsn")), buf[:])
	_ = b.Commit(context.Background(), storage.SyncNoSync)
	_ = b.Close()
}

// ResetArchivedLSN resets and persists the archiver watermark after a replica snapshot restore
// so PITR WAL archiving never stalls when a resync lands at a lower BaseLSN (P1-5).
func (m *Manager) ResetArchivedLSN(baseLSN uint64) {
	if m == nil {
		return
	}
	m.archivedLSN.Store(baseLSN)
	m.archivedLoaded.Store(true)
	if eng := store.GetEngine(); eng != nil {
		if st, err := eng.Storage(); err == nil {
			persistArchivedLSN(st, baseLSN)
		}
	}
}

func (m *Manager) enforceHardNSReplByteCap(st storage.StorageEngine, durableWatermark uint64) {
	maxBytes := m.hotWindowMaxBytes.Load()
	if maxBytes <= 0 {
		maxBytes = defaultMaxHotWindowBytes
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(1),
		UpperBound: storage.EncodeReplKey(durableWatermark + 1),
	})
	if err != nil {
		return
	}
	var retainedBytes int64
	var pruneEnd uint64
	for it.Last(); it.Valid(); it.Prev() {
		lsn, ok := storage.DecodeReplLSN(it.Key())
		if !ok {
			continue
		}
		retainedBytes += int64(len(it.Key()) + len(it.Value()))
		if retainedBytes > maxBytes {
			pruneEnd = lsn
			break
		}
	}
	_ = it.Close()
	if pruneEnd == 0 {
		return
	}
	b := st.NewBatch(false)
	_ = b.DeleteRange(storage.EncodeReplKey(0), storage.EncodeReplKey(pruneEnd+1))
	_ = b.Commit(context.Background(), storage.SyncNoSync)
	_ = b.Close()
}

func (m *Manager) enforceLocalWALArchiveCap(dir string) {
	capBytes := m.walArchiveMaxBytes.Load()
	if capBytes <= 0 || strings.TrimSpace(dir) == "" {
		return
	}
	segs := listWALArchiveSegs(dir)
	var total int64
	for _, s := range segs {
		total += s.size
	}
	if total <= capBytes {
		return
	}
	var minPin uint64
	m.mu.Lock()
	for _, pin := range m.replayPins {
		if pin > 0 && (minPin == 0 || pin < minPin) {
			minPin = pin
		}
	}
	m.mu.Unlock()

	pruned := 0
	for len(segs) > 1 && total > capBytes {
		oldest := segs[0]
		if minPin > 0 && oldest.endLSN >= minPin {
			break // Preserve segment actively being replayed to a reconnecting replica (P1-4)
		}
		segs = segs[1:]
		if err := os.Remove(oldest.path); err == nil {
			total -= oldest.size
			pruned++
		}
	}
	if pruned > 0 {
		slog.Warn("Pruned oldest local WAL archive segments to enforce LUNADB_WAL_ARCHIVE_MAX_MB ring cap",
			"archive_dir", dir, "pruned", pruned, "remaining_bytes", total, "cap_bytes", capBytes)
	}
}

func (m *Manager) schedulePrune(safePruneLSN, hotWindow uint64) {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return
	}
	if safePruneLSN > m.prunePendingLSN {
		m.prunePendingLSN = safePruneLSN
	}
	m.prunePendingHW = hotWindow
	if m.pruneRunning {
		m.mu.Unlock()
		return
	}
	m.pruneRunning = true
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		for {
			m.mu.Lock()
			if m.closing || m.prunePendingLSN == 0 {
				m.prunePendingLSN = 0
				m.pruneRunning = false
				m.mu.Unlock()
				return
			}
			targetLSN := m.prunePendingLSN
			hw := m.prunePendingHW
			m.prunePendingLSN = 0
			m.mu.Unlock()

			m.pruneNSReplUpTo(targetLSN, hw)
		}
	}()
}

func (m *Manager) pruneNSReplUpTo(safePruneLSN, hotWindow uint64) {
	eng := store.GetEngine()
	if eng == nil || (eng.IsReplica() && !m.replicaWALArchive.Load()) {
		return
	}
	st, err := eng.Storage()
	if err != nil {
		return
	}
	firstAvail, hasAvail := firstAvailableReplLSN(eng)
	m.mu.Lock()
	archDir := m.archiveDir
	for _, s := range m.replicas {
		if s.bootstrapping.Load() {
			continue
		}
		rLSN := s.appliedLSN.Load()
		if archDir != "" && hasAvail && rLSN+1 < firstAvail {
			continue
		}
		if rLSN < safePruneLSN {
			safePruneLSN = rLSN
		}
	}
	m.mu.Unlock()
	m.pruneNSReplWithWatermark(st, safePruneLSN, hotWindow)
}

func (m *Manager) pruneNSReplWithWatermark(st storage.StorageEngine, safePruneLSN, hotWindow uint64) {
	if safePruneLSN == 0 {
		return
	}
	var pruneEnd uint64
	if safePruneLSN > hotWindow {
		pruneEnd = safePruneLSN - hotWindow
	}
	// Also enforce the configured byte ceiling over retained NSRepl records [pruneEnd+1 .. safePruneLSN].
	maxBytes := m.hotWindowMaxBytes.Load()
	if maxBytes <= 0 {
		maxBytes = defaultMaxHotWindowBytes
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(pruneEnd + 1),
		UpperBound: storage.EncodeReplKey(safePruneLSN + 1),
	})
	if err == nil {
		var retainedBytes int64
		for it.Last(); it.Valid(); it.Prev() {
			lsn, ok := storage.DecodeReplLSN(it.Key())
			if !ok {
				continue
			}
			retainedBytes += int64(len(it.Key()) + len(it.Value()))
			if retainedBytes > maxBytes && lsn > pruneEnd {
				pruneEnd = lsn
				break
			}
		}
		_ = it.Close()
	}
	if pruneEnd == 0 {
		return
	}
	b := st.NewBatch(false)
	_ = b.DeleteRange(storage.EncodeReplKey(0), storage.EncodeReplKey(pruneEnd+1))
	_ = b.Commit(context.Background(), storage.SyncNoSync)
	_ = b.Close()
}

// Close shuts down the replication manager, unblocks active stream sessions, and waits for background workers.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		close(m.quit)
		m.mu.Lock()
		m.closing = true
		m.ackCond.Broadcast()
		conns := make([]net.Conn, 0, len(m.replicas))
		for _, s := range m.replicas {
			if s.conn != nil {
				conns = append(conns, s.conn)
			}
		}
		m.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	m.wg.Wait()
}
