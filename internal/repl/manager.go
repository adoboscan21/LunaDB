package repl

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"lunadb/internal/objstore"
	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

type replicaSession struct {
	id         string
	appliedLSN atomic.Uint64
	notifyCh   chan struct{}
}

// Manager coordinates Primary -> Replica WAL streaming, optional semi-sync ACKs, and local/S3 PITR WAL archiving.
type Manager struct {
	syncMode       string // "async" | "semi_sync"
	syncTimeout    time.Duration
	archiveDir     string
	objClient      *objstore.Client
	encKey           []byte
	retentionHours   int
	hotWindowRecords int

	mu          sync.Mutex
	replicas    map[string]*replicaSession
	ackCond     *sync.Cond
	archivedLSN atomic.Uint64
	lastSweep   time.Time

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
	if syncMode != "semi_sync" {
		syncMode = "async"
	}
	if syncTimeout <= 0 {
		syncTimeout = 5 * time.Second
	}
	m := &Manager{
		syncMode:         syncMode,
		syncTimeout:      syncTimeout,
		archiveDir:       archiveDir,
		hotWindowRecords: 2048,
		replicas:         make(map[string]*replicaSession),
		archiverNotify:   make(chan struct{}, 1),
		quit:             make(chan struct{}),
	}
	m.ackCond = sync.NewCond(&m.mu)
	return m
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
func (m *Manager) OnCommitHook(lsn uint64, _ []byte) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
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
			go m.pruneNSReplUpTo(lsn, uint64(hw))
		}
	}

	if m.syncMode == "semi_sync" && hasReplicas {
		deadline := time.Now().Add(m.syncTimeout)
		timer := time.AfterFunc(m.syncTimeout, func() {
			m.mu.Lock()
			m.ackCond.Broadcast()
			m.mu.Unlock()
		})
		defer timer.Stop()

		m.mu.Lock()
		for {
			acked := false
			for _, s := range m.replicas {
				if s.appliedLSN.Load() >= lsn {
					acked = true
					break
				}
			}
			if acked || len(m.replicas) == 0 || time.Now().After(deadline) {
				if !acked && len(m.replicas) > 0 {
					slog.Warn("Semi-sync replication ACK timeout; continuing asynchronously", "lsn", lsn, "timeout", m.syncTimeout)
				}
				break
			}
			select {
			case <-m.quit:
				m.mu.Unlock()
				return nil
			default:
			}
			m.ackCond.Wait()
		}
		m.mu.Unlock()
	}
	return nil
}

// ServeReplStream handles an authenticated CmdReplStream session on the primary node.
func (m *Manager) ServeReplStream(conn net.Conn, fromLSN uint64, replicaID string) error {
	eng := store.GetEngine()
	if eng == nil {
		return store.ErrEngineClosed
	}
	if replicaID == "" {
		replicaID = conn.RemoteAddr().String()
	}
	// Ensure replication logging is enabled on the primary so future commits record to NSRepl!
	eng.SetReplicationEnabled(true)

	sess := &replicaSession{
		id:       replicaID,
		notifyCh: make(chan struct{}, 1),
	}
	sess.appliedLSN.Store(fromLSN)

	m.mu.Lock()
	m.replicas[replicaID] = sess
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.replicas, replicaID)
		m.ackCond.Broadcast()
		m.mu.Unlock()
		slog.Info("Replica disconnected from WAL stream", "replica_id", replicaID, "applied_lsn", sess.appliedLSN.Load())
	}()

	slog.Info("Replica connected for WAL streaming", "replica_id", replicaID, "from_lsn", fromLSN)

	// Clear read/write deadlines for long-lived replication stream (heartbeats keep it alive).
	_ = conn.SetDeadline(time.Time{})
	bw := bufio.NewWriterSize(conn, 64*1024)

	// Background ACK reader
	ackClosed := make(chan struct{})
	go func() {
		defer close(ackClosed)
		var hdr [9]byte
		for {
			if _, err := io.ReadFull(conn, hdr[:]); err != nil {
				return
			}
			if hdr[0] == protocol.ReplAckApplied {
				ackLSN := binary.LittleEndian.Uint64(hdr[1:9])
				for {
					prev := sess.appliedLSN.Load()
					if ackLSN <= prev {
						break
					}
					if sess.appliedLSN.CompareAndSwap(prev, ackLSN) {
						break
					}
				}
				m.mu.Lock()
				m.ackCond.Broadcast()
				m.mu.Unlock()
			}
		}
	}()

	cursorLSN := fromLSN
	lastLSN := eng.LastLSN()

	// Determine whether the replica needs an initial Checkpoint() snapshot bootstrap (or forced timeline resync).
	needsSnapshot := false
	if fromLSN == protocol.ReplForceSnapshotLSN {
		needsSnapshot = true
	} else if lastLSN > 0 {
		if fromLSN == 0 || fromLSN > lastLSN {
			needsSnapshot = true
		} else if fromLSN < lastLSN {
			firstAvail, hasAny := firstAvailableReplLSN(eng)
			if !hasAny || firstAvail > fromLSN+1 {
				needsSnapshot = true
			}
		}
	}

	if needsSnapshot {
		snapLSN, err := sendSnapshotFrame(bw, eng)
		if err != nil {
			return fmt.Errorf("failed to stream base snapshot to replica %s: %w", replicaID, err)
		}
		if err := bw.Flush(); err != nil {
			return err
		}
		cursorLSN = snapLSN
		slog.Info("Streamed base snapshot checkpoint to replica", "replica_id", replicaID, "base_lsn", snapLSN)
	}

	heartbeat := time.NewTicker(3 * time.Second)
	defer heartbeat.Stop()

	for {
		// Drain all available WAL records > cursorLSN in NSRepl
		sentAny, newCursor, err := streamPendingReplRecords(bw, eng, cursorLSN)
		if err != nil {
			return err
		}
		if sentAny {
			if err := bw.Flush(); err != nil {
				return err
			}
			cursorLSN = newCursor
			continue
		}

		select {
		case <-sess.notifyCh:
		case <-heartbeat.C:
			var hb [9]byte
			hb[0] = protocol.ReplFrameHeartbeat
			binary.LittleEndian.PutUint64(hb[1:9], eng.LastLSN())
			if _, err := bw.Write(hb[:]); err != nil {
				return err
			}
			if err := bw.Flush(); err != nil {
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

func sendSnapshotFrame(w io.Writer, eng *store.Engine) (uint64, error) {
	tmpDir := filepath.Join(eng.DataDir(), "tmp")
	if err := os.MkdirAll(tmpDir, 0750); err != nil {
		return 0, err
	}
	tmpArchive := filepath.Join(tmpDir, fmt.Sprintf("repl_snap_%d.tar.zst", time.Now().UnixNano()))
	defer func() { _ = os.Remove(tmpArchive) }()

	manifest, err := store.CreateBackup(tmpArchive)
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

	var hdr [17]byte
	hdr[0] = protocol.ReplFrameSnapshot
	binary.LittleEndian.PutUint64(hdr[1:9], manifest.BaseLSN)
	binary.LittleEndian.PutUint64(hdr[9:17], uint64(fi.Size()))
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	if _, err := io.Copy(w, f); err != nil {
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
	var hdr [13]byte
	for it.First(); it.Valid(); it.Next() {
		lsn, ok := storage.DecodeReplLSN(it.Key())
		if !ok {
			continue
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
	if eng == nil || eng.IsReplica() {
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

	// Strictly bound archiving to the engine's contiguous durable watermark so .lwal.zst segments are always gap-free.
	durableWatermark := eng.LastLSN()
	term := eng.Term()
	clusterID := eng.ClusterID()
	const maxRecordsPerSegment = 4096
	const maxSegmentRawBytes = 4 << 20 // 4 MiB per archived segment to bound peak memory under low-memory cgroups
	var lastArchived uint64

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
				break
			}
			if wErr := storage.AtomicWriteFile(filepath.Join(archDir, segFileName), segBytes, 0640); wErr != nil {
				slog.Warn("Local PITR WAL archive segment write failed", "min_lsn", minLSN, "max_lsn", maxLSN, "error", wErr)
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
				break
			}
		}
		m.archivedLSN.Store(maxLSN)
		lastArchived = maxLSN
		if maxLSN >= durableWatermark {
			break
		}
	}

	if needSweep {
		if pruned, sErr := m.PruneRetentionNow(context.Background(), time.Now().UTC()); sErr == nil && pruned > 0 {
			slog.Info("Pruned expired WAL archive segments", "pruned_segments", pruned)
		}
	}

	if lastArchived == 0 {
		return
	}

	// Safe NSRepl pruning: never delete records still needed by any connected replica!
	safePruneLSN := lastArchived
	m.mu.Lock()
	hw := m.hotWindowRecords
	for _, s := range m.replicas {
		if rLSN := s.appliedLSN.Load(); rLSN < safePruneLSN {
			safePruneLSN = rLSN
		}
	}
	m.mu.Unlock()
	if hw <= 0 {
		hw = 2048
	}

	// Retain a bounded hot window (hotWindowRecords, capped at <= 32 MiB) for brief replica/CDC reconnects,
	// and persist monotonic MetaRepl/last_lsn so startup recovery never regresses after pruning.
	m.pruneNSReplWithWatermark(st, safePruneLSN, lastArchived, uint64(hw))
}

const maxHotWindowBytes = 32 << 20 // 32 MiB hard ceiling on retained NSRepl window

func (m *Manager) pruneNSReplUpTo(safePruneLSN, hotWindow uint64) {
	eng := store.GetEngine()
	if eng == nil || eng.IsReplica() {
		return
	}
	st, err := eng.Storage()
	if err != nil {
		return
	}
	m.mu.Lock()
	for _, s := range m.replicas {
		if rLSN := s.appliedLSN.Load(); rLSN < safePruneLSN {
			safePruneLSN = rLSN
		}
	}
	m.mu.Unlock()
	m.pruneNSReplWithWatermark(st, safePruneLSN, eng.LastLSN(), hotWindow)
}

func (m *Manager) pruneNSReplWithWatermark(st storage.StorageEngine, safePruneLSN, persistedWatermark, hotWindow uint64) {
	if safePruneLSN == 0 {
		return
	}
	var pruneEnd uint64
	if safePruneLSN > hotWindow {
		pruneEnd = safePruneLSN - hotWindow
	}
	// Also enforce the <= 32 MiB byte ceiling over retained NSRepl records [pruneEnd+1 .. safePruneLSN].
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
			if retainedBytes > maxHotWindowBytes && lsn > pruneEnd {
				pruneEnd = lsn
				break
			}
		}
		_ = it.Close()
	}
	if pruneEnd == 0 {
		return
	}
	var lsnBuf [8]byte
	binary.BigEndian.PutUint64(lsnBuf[:], persistedWatermark)
	b := st.NewBatch(false)
	_ = b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:])
	_ = b.DeleteRange(storage.EncodeReplKey(0), storage.EncodeReplKey(pruneEnd+1))
	_ = b.Commit(context.Background(), storage.SyncNoSync)
	_ = b.Close()
}

// Close shuts down the replication manager and background archiver cleanly.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		close(m.quit)
		m.mu.Lock()
		m.ackCond.Broadcast()
		m.mu.Unlock()
	})
	m.wg.Wait()
}
