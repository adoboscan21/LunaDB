package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"lunadb/internal/storage"
)

const (
	numKeyLockStripes   = 4096
	numCommitLogShards  = 64
	maxCommitLogEntries = 1000000
)

// EngineOptions configures the single-Pebble LunaDB v2 engine.
type EngineOptions struct {
	DataDir            string
	CacheSizeBytes     int64
	MemTableSizeBytes  uint64
	MaxOpenFiles       int
	MinFreeDiskBytes   uint64
	Role               NodeRole
	ReplicationEnabled bool
	WALArchiveDir      string
	OnReplCommit       func(lsn uint64, recBytes []byte) error
}

// DefaultEngineOptions returns sensible v2 defaults for a primary node.
func DefaultEngineOptions(dataDir string) EngineOptions {
	p := storage.DefaultPebbleOptions(dataDir)
	return EngineOptions{
		DataDir:           dataDir,
		CacheSizeBytes:    p.CacheSizeBytes,
		MemTableSizeBytes: p.MemTableSizeBytes,
		MaxOpenFiles:      p.MaxOpenFiles,
		MinFreeDiskBytes:  p.MinFreeDiskBytes,
		Role:              RolePrimary,
	}
}

// ReplOpKind identifies physical storage mutations recorded in a ReplRecord.
type ReplOpKind byte

const (
	ReplOpSet         ReplOpKind = 1
	ReplOpDelete      ReplOpKind = 2
	ReplOpDeleteRange ReplOpKind = 3
)

// ReplOp is a single physical Pebble batch mutation replicated by LSN.
type ReplOp struct {
	Kind  ReplOpKind
	Key   []byte
	Value []byte // Value for Set, EndKey for DeleteRange, nil for Delete
}

// ReplRecord represents an atomic committed batch serialized in NSRepl (0x05) and PITR .lwal archives.
type ReplRecord struct {
	LSN           uint64
	TimestampNano int64
	Ops           []ReplOp
}

const replMagic = "LREP"
const replFormatVersion byte = 0x01

// EncodeReplRecord serializes a ReplRecord with 29-byte header + CRC32C checksum over body.
func EncodeReplRecord(rec ReplRecord) []byte {
	bodySize := 0
	for _, op := range rec.Ops {
		bodySize += 1 + 4 + len(op.Key) + 4 + len(op.Value)
	}
	out := make([]byte, 29+bodySize)
	copy(out[0:4], replMagic)
	out[4] = replFormatVersion
	binary.LittleEndian.PutUint64(out[5:13], rec.LSN)
	binary.LittleEndian.PutUint64(out[13:21], uint64(rec.TimestampNano))
	binary.LittleEndian.PutUint32(out[25:29], uint32(len(rec.Ops)))

	pos := 29
	for _, op := range rec.Ops {
		out[pos] = byte(op.Kind)
		pos++
		binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(op.Key)))
		pos += 4
		copy(out[pos:pos+len(op.Key)], op.Key)
		pos += len(op.Key)
		binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(op.Value)))
		pos += 4
		copy(out[pos:pos+len(op.Value)], op.Value)
		pos += len(op.Value)
	}
	crc := storage.ChecksumCRC32C(out[29:])
	binary.LittleEndian.PutUint32(out[21:25], crc)
	return out
}

// DecodeReplRecord validates the header magic and CRC32C and decodes a ReplRecord.
func DecodeReplRecord(raw []byte) (ReplRecord, error) {
	if len(raw) < 29 {
		return ReplRecord{}, fmt.Errorf("%w: truncated replication record (%d bytes)", ErrCorruptedData, len(raw))
	}
	if string(raw[0:4]) != replMagic || raw[4] != replFormatVersion {
		return ReplRecord{}, fmt.Errorf("%w: invalid replication record header", ErrCorruptedData)
	}
	expectedCRC := binary.LittleEndian.Uint32(raw[21:25])
	if actualCRC := storage.ChecksumCRC32C(raw[29:]); actualCRC != expectedCRC {
		return ReplRecord{}, fmt.Errorf("%w: replication record CRC32C mismatch", ErrCorruptedData)
	}
	rec := ReplRecord{
		LSN:           binary.LittleEndian.Uint64(raw[5:13]),
		TimestampNano: int64(binary.LittleEndian.Uint64(raw[13:21])),
	}
	opCount := int(binary.LittleEndian.Uint32(raw[25:29]))
	ops := make([]ReplOp, 0, opCount)
	pos := 29
	for i := 0; i < opCount; i++ {
		if pos+9 > len(raw) {
			return ReplRecord{}, fmt.Errorf("%w: truncated replication op header", ErrCorruptedData)
		}
		kind := ReplOpKind(raw[pos])
		pos++
		kLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+kLen+4 > len(raw) {
			return ReplRecord{}, fmt.Errorf("%w: truncated replication op key", ErrCorruptedData)
		}
		keyCopy := make([]byte, kLen)
		copy(keyCopy, raw[pos:pos+kLen])
		pos += kLen
		vLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+vLen > len(raw) {
			return ReplRecord{}, fmt.Errorf("%w: truncated replication op value", ErrCorruptedData)
		}
		var valCopy []byte
		if vLen > 0 {
			valCopy = make([]byte, vLen)
			copy(valCopy, raw[pos:pos+vLen])
			pos += vLen
		}
		ops = append(ops, ReplOp{Kind: kind, Key: keyCopy, Value: valCopy})
	}
	rec.Ops = ops
	return rec, nil
}

// commitLogShard stores recent (colID+docKey) -> lastCommitSeq for O(1) MVCC write-write conflict detection.
type commitLogShard struct {
	mu      sync.RWMutex
	entries map[string]uint64
}

// Engine encapsulates the active v2 StorageEngine, MVCC sequencing, striped key locks, and replication state.
type Engine struct {
	mu      sync.RWMutex
	opts    EngineOptions
	storage storage.StorageEngine
	role    atomic.Value // NodeRole
	open    atomic.Bool

	// MVCC in-flight sequence watermark tracker (prevents Snapshot vs Commit race without locking fsync!)
	nextSeq    atomic.Uint64
	inFlightMu sync.Mutex
	inFlight   map[uint64]struct{}

	// Striped key locks (4096 mutexes acquired in strictly ascending stripe order -> deadlock-free)
	keyLocks [numKeyLockStripes]sync.Mutex

	// Sharded bounded commitLog for fast MVCC write-write conflict detection
	commitLog      [numCommitLogShards]commitLogShard
	commitLogCount atomic.Int64
	activeTxCount  atomic.Int32

	// Replication LSN tracking: replMu is held ONLY for nanoseconds during LSN allocation
	// and contiguous watermark advancement — NEVER across pebble.Sync fsync — so Pebble's
	// native lock-free WAL Group Commit coalesces concurrent durable commits at full speed.
	replEnabled  atomic.Bool
	lastLSN      atomic.Uint64 // highest CONTIGUOUSLY durable LSN (1..lastLSN all committed or aborted)
	replMu       sync.Mutex
	nextAllocLSN uint64
	replDone     map[uint64]bool
	onReplHook   func(lsn uint64, recBytes []byte) error
}

var (
	globalEngineMu sync.RWMutex
	globalEngine   *Engine

	activeManagersMu sync.Mutex
	activeCM         *CollectionManager
	activeTM         *TransactionManager
)

func registerCollectionManager(cm *CollectionManager) {
	activeManagersMu.Lock()
	activeCM = cm
	activeManagersMu.Unlock()
}

func registerTransactionManager(tm *TransactionManager) {
	activeManagersMu.Lock()
	activeTM = tm
	activeManagersMu.Unlock()
}

// GetEngine returns the currently initialized global Engine (or nil if closed).
func GetEngine() *Engine {
	globalEngineMu.RLock()
	defer globalEngineMu.RUnlock()
	return globalEngine
}

// InitEngine initializes the single-Pebble v2 engine with full durability and MVCC tracking.
func InitEngine(opts EngineOptions) error {
	globalEngineMu.Lock()
	defer globalEngineMu.Unlock()

	if globalEngine != nil && globalEngine.open.Load() {
		if err := closeEngineLocked(); err != nil {
			return fmt.Errorf("failed to close previous engine instance: %w", err)
		}
	}

	if opts.Role == "" {
		opts.Role = RolePrimary
	}
	pOpts := storage.PebbleOptions{
		DataDir:           opts.DataDir,
		CacheSizeBytes:    opts.CacheSizeBytes,
		MemTableSizeBytes: opts.MemTableSizeBytes,
		MaxOpenFiles:      opts.MaxOpenFiles,
		MinFreeDiskBytes:  opts.MinFreeDiskBytes,
	}
	engStorage, err := storage.OpenPebble(pOpts)
	if err != nil {
		return err
	}

	e := &Engine{
		opts:       opts,
		storage:    engStorage,
		inFlight:   make(map[uint64]struct{}, 64),
		replDone:   make(map[uint64]bool, 64),
		onReplHook: opts.OnReplCommit,
	}
	e.role.Store(opts.Role)
	e.replEnabled.Store(opts.ReplicationEnabled || opts.WALArchiveDir != "")
	for i := range e.commitLog {
		e.commitLog[i].entries = make(map[string]uint64)
	}

	// Restore persisted last_lsn from MetaRepl and (on primary) the highest NSRepl record so
	// LSNs and MVCC sequences never regress even after an abrupt crash during concurrent commits.
	var persistedLSN uint64
	lastLSNKey := storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn"))
	if raw, found, gErr := engStorage.Get(context.Background(), lastLSNKey); gErr == nil && found && len(raw) == 8 {
		persistedLSN = binary.BigEndian.Uint64(raw)
	}
	if opts.Role != RoleReplica {
		if it, itErr := engStorage.NewIter(context.Background(), storage.IterOptions{
			LowerBound: storage.EncodeReplKey(1),
			UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
		}); itErr == nil {
			if it.Last() && it.Valid() {
				if maxReplLSN, ok := storage.DecodeReplLSN(it.Key()); ok && maxReplLSN > persistedLSN {
					persistedLSN = maxReplLSN
				}
			}
			_ = it.Close()
		}
	}
	e.lastLSN.Store(persistedLSN)
	e.nextAllocLSN = persistedLSN + 1
	e.nextSeq.Store(persistedLSN + 1)

	e.open.Store(true)
	globalEngine = e
	slog.Info("LunaDB v2 Pebble StorageEngine initialized",
		"data_dir", opts.DataDir,
		"role", opts.Role,
		"cluster_id", engStorage.ClusterID(),
		"last_lsn", e.lastLSN.Load(),
	)
	return nil
}

// CloseEngine aborts all open transactions (releasing Pebble snapshots cleanly) and closes Pebble.
func CloseEngine() error {
	globalEngineMu.Lock()
	defer globalEngineMu.Unlock()
	return closeEngineLocked()
}

func closeEngineLocked() error {
	if globalEngine == nil {
		return nil
	}
	// Abort all active transactions BEFORE closing Pebble so zero Pebble snapshots leak!
	activeManagersMu.Lock()
	tm := activeTM
	activeManagersMu.Unlock()
	if tm != nil {
		tm.abortAllActiveWithEngine(globalEngine)
	}

	e := globalEngine
	globalEngine = nil
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.open.Swap(false) {
		return nil
	}
	if e.storage != nil {
		// Persist monotonic last_lsn checkpoint cleanly on shutdown (if writable).
		if lsn := e.lastLSN.Load(); lsn > 0 && !e.IsReplica() {
			var lsnBuf [8]byte
			binary.BigEndian.PutUint64(lsnBuf[:], lsn)
			b := e.storage.NewBatch(false)
			_ = b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:])
			_ = b.Commit(context.Background(), storage.SyncDurable)
			_ = b.Close()
		}
		err := e.storage.Close()
		e.storage = nil
		return err
	}
	return nil
}

// Storage returns the underlying StorageEngine safely.
func (e *Engine) Storage() (storage.StorageEngine, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.open.Load() || e.storage == nil {
		return nil, ErrEngineClosed
	}
	return e.storage, nil
}

func (e *Engine) DataDir() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.opts.DataDir
}

func (e *Engine) ClusterID() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.storage == nil {
		return ""
	}
	return e.storage.ClusterID()
}

func (e *Engine) Role() NodeRole {
	if r, ok := e.role.Load().(NodeRole); ok {
		return r
	}
	return RolePrimary
}

func (e *Engine) IsReplica() bool {
	return e.Role() == RoleReplica
}

func (e *Engine) SetRole(role NodeRole) {
	e.role.Store(role)
}

func (e *Engine) LastLSN() uint64 {
	return e.lastLSN.Load()
}

// ResetLSNToBase aligns the engine's contiguous LSN state to a restored checkpoint's BaseLSN
// and removes any stray out-of-order NSRepl keys above baseLSN from the restored snapshot.
func (e *Engine) ResetLSNToBase(baseLSN uint64) error {
	s, err := e.Storage()
	if err != nil {
		return err
	}
	b := s.NewBatch(false)
	defer b.Close()
	var lsnBuf [8]byte
	binary.BigEndian.PutUint64(lsnBuf[:], baseLSN)
	if err := b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:]); err != nil {
		return err
	}
	if err := b.DeleteRange(storage.EncodeReplKey(baseLSN+1), storage.PrefixUpperBound([]byte{storage.NSRepl})); err != nil {
		return err
	}
	if err := b.Commit(context.Background(), storage.SyncDurable); err != nil {
		return err
	}
	e.replMu.Lock()
	e.lastLSN.Store(baseLSN)
	e.nextAllocLSN = baseLSN + 1
	clear(e.replDone)
	e.replMu.Unlock()
	if baseLSN >= e.nextSeq.Load() {
		e.nextSeq.Store(baseLSN + 1)
	}
	return nil
}

func (e *Engine) allocReplLSN() uint64 {
	e.replMu.Lock()
	lsn := e.nextAllocLSN
	if lsn == 0 {
		lsn = e.lastLSN.Load() + 1
	}
	e.nextAllocLSN = lsn + 1
	e.replMu.Unlock()
	return lsn
}

func (e *Engine) completeReplLSN(lsn uint64) (advanced bool, newLastLSN uint64, hook func(uint64, []byte) error) {
	e.replMu.Lock()
	e.replDone[lsn] = true
	prev := e.lastLSN.Load()
	cur := prev
	for e.replDone[cur+1] {
		delete(e.replDone, cur+1)
		cur++
	}
	if cur > prev {
		e.lastLSN.Store(cur)
		advanced = true
	}
	newLastLSN = cur
	hook = e.onReplHook
	e.replMu.Unlock()
	return advanced, newLastLSN, hook
}

func (e *Engine) SetReplicationEnabled(enabled bool) {
	e.replEnabled.Store(enabled)
}

func (e *Engine) SetReplCommitHook(fn func(lsn uint64, recBytes []byte) error) {
	e.replMu.Lock()
	e.onReplHook = fn
	e.replMu.Unlock()
}

func (e *Engine) Stats() storage.EngineStats {
	s, err := e.Storage()
	if err != nil {
		return storage.EngineStats{}
	}
	return s.Stats()
}

func (e *Engine) CheckWritable() error {
	if !e.open.Load() {
		return ErrEngineClosed
	}
	if e.IsReplica() {
		return ErrReadOnlyReplica
	}
	s, err := e.Storage()
	if err != nil {
		return err
	}
	return s.CheckDiskSpace()
}

// =========================================================================
// MVCC IN-FLIGHT SEQUENCE TRACKER & STRIPED KEY LOCKS
// =========================================================================

// BeginInFlightCommit allocates a monotonically increasing commit sequence and marks it in-flight.
func (e *Engine) BeginInFlightCommit() uint64 {
	e.inFlightMu.Lock()
	seq := e.nextSeq.Add(1)
	e.inFlight[seq] = struct{}{}
	e.inFlightMu.Unlock()
	return seq
}

// EndInFlightCommit removes a finished commit sequence from the in-flight set.
func (e *Engine) EndInFlightCommit(seq uint64) {
	e.inFlightMu.Lock()
	delete(e.inFlight, seq)
	e.inFlightMu.Unlock()
}

// CaptureSnapshotAndStartSeq atomically acquires a Pebble Snapshot and the conservative startSeq watermark
// (minInFlight - 1), guaranteeing 0 missed write-write conflicts with concurrent in-flight commits.
func (e *Engine) CaptureSnapshotAndStartSeq(ctx context.Context) (storage.Snapshot, uint64, error) {
	s, err := e.Storage()
	if err != nil {
		return nil, 0, err
	}
	snap, err := s.NewSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	e.inFlightMu.Lock()
	minSeq := e.nextSeq.Load() + 1
	for seq := range e.inFlight {
		if seq < minSeq {
			minSeq = seq
		}
	}
	e.inFlightMu.Unlock()
	var startSeq uint64
	if minSeq > 0 {
		startSeq = minSeq - 1
	}
	return snap, startSeq, nil
}

func hashKeyStripe(key []byte) uint32 {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & (numKeyLockStripes - 1)
}

// LockKeys acquires striped mutexes for all provided keys in strictly ascending stripe order (deadlock-free).
func (e *Engine) LockKeys(keys [][]byte) func() {
	if len(keys) == 0 {
		return func() {}
	}
	if len(keys) == 1 {
		idx := hashKeyStripe(keys[0])
		e.keyLocks[idx].Lock()
		return func() { e.keyLocks[idx].Unlock() }
	}
	stripes := make([]uint32, len(keys))
	for i, k := range keys {
		stripes[i] = hashKeyStripe(k)
	}
	sort.Slice(stripes, func(i, j int) bool { return stripes[i] < stripes[j] })
	uniq := stripes[:0]
	for i, st := range stripes {
		if i == 0 || st != stripes[i-1] {
			uniq = append(uniq, st)
		}
	}
	for _, st := range uniq {
		e.keyLocks[st].Lock()
	}
	return func() {
		for i := len(uniq) - 1; i >= 0; i-- {
			e.keyLocks[uniq[i]].Unlock()
		}
	}
}

func (e *Engine) commitLogShardFor(key string) *commitLogShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &e.commitLog[h.Sum32()&(numCommitLogShards-1)]
}

// RecordCommitLog updates the bounded MVCC commit log for written document keys (skipped when 0 active TXs).
func (e *Engine) RecordCommitLog(docKeys []string, seq uint64) {
	if e.activeTxCount.Load() <= 0 || len(docKeys) == 0 {
		return
	}
	for _, k := range docKeys {
		sh := e.commitLogShardFor(k)
		sh.mu.Lock()
		prev, existed := sh.entries[k]
		if !existed || seq > prev {
			sh.entries[k] = seq
			if !existed {
				e.commitLogCount.Add(1)
			}
		}
		sh.mu.Unlock()
	}
}

// LastCommitSeqFor returns the most recent recorded commit sequence for a document key (0 if none).
func (e *Engine) LastCommitSeqFor(docKey string) uint64 {
	sh := e.commitLogShardFor(docKey)
	sh.mu.RLock()
	seq := sh.entries[docKey]
	sh.mu.RUnlock()
	return seq
}

// PruneCommitLog evicts entries older than minActiveStartSeq (or clears completely when no TXs are active).
func (e *Engine) PruneCommitLog(minActiveStartSeq uint64, hasActiveTx bool) int {
	pruned := 0
	for i := range e.commitLog {
		sh := &e.commitLog[i]
		sh.mu.Lock()
		if !hasActiveTx {
			pruned += len(sh.entries)
			clear(sh.entries)
		} else {
			for k, seq := range sh.entries {
				if seq <= minActiveStartSeq {
					delete(sh.entries, k)
					pruned++
				}
			}
		}
		sh.mu.Unlock()
	}
	if pruned > 0 {
		e.commitLogCount.Add(-int64(pruned))
	}
	return pruned
}

// CommitLogSize returns the approximate count of entries in the MVCC commit log.
func (e *Engine) CommitLogSize() int64 {
	return e.commitLogCount.Load()
}

// =========================================================================
// TRACKED WRITE BATCH (ATOMIC PEBBLE + REPLICATION LSN STAGING)
// =========================================================================

// TrackedBatch wraps storage.WriteBatch and, when replication/PITR is enabled,
// atomically appends a ReplRecord ([0x05][LSN]) and last_lsn ([0x04]['r']["last_lsn"])
// into the exact same durable Pebble commit.
type TrackedBatch struct {
	engine  *Engine
	batch   storage.WriteBatch
	track   bool
	replOps []ReplOp
}

// NewTrackedBatch creates a WriteBatch wired into Engine's replication/PITR staging.
func (e *Engine) NewTrackedBatch(indexed bool) (*TrackedBatch, error) {
	s, err := e.Storage()
	if err != nil {
		return nil, err
	}
	track := e.replEnabled.Load()
	return &TrackedBatch{
		engine: e,
		batch:  s.NewBatch(indexed),
		track:  track,
	}, nil
}

func (tb *TrackedBatch) Set(key, val []byte) error {
	if err := tb.batch.Set(key, val); err != nil {
		return err
	}
	if tb.track {
		kCopy := append([]byte(nil), key...)
		vCopy := append([]byte(nil), val...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpSet, Key: kCopy, Value: vCopy})
	}
	return nil
}

func (tb *TrackedBatch) Delete(key []byte) error {
	if err := tb.batch.Delete(key); err != nil {
		return err
	}
	if tb.track {
		kCopy := append([]byte(nil), key...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpDelete, Key: kCopy})
	}
	return nil
}

func (tb *TrackedBatch) DeleteRange(start, end []byte) error {
	if err := tb.batch.DeleteRange(start, end); err != nil {
		return err
	}
	if tb.track {
		sCopy := append([]byte(nil), start...)
		eCopy := append([]byte(nil), end...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpDeleteRange, Key: sCopy, Value: eCopy})
	}
	return nil
}

func (tb *TrackedBatch) Get(key []byte) ([]byte, bool, error) {
	return tb.batch.Get(key)
}

func (tb *TrackedBatch) Count() int { return tb.batch.Count() }

// Commit commits the batch atomically with Pebble SyncDurable.
// LSN allocation and contiguous watermark advancement take replMu for nanoseconds only,
// NEVER across pebble.Sync, allowing Pebble's native WAL Group Commit to coalesce
// concurrent durable commits across all worker goroutines!
func (tb *TrackedBatch) Commit(ctx context.Context) error {
	if !tb.track || len(tb.replOps) == 0 {
		return tb.batch.Commit(ctx, storage.SyncDurable)
	}

	lsn := tb.engine.allocReplLSN()
	rec := ReplRecord{
		LSN:           lsn,
		TimestampNano: time.Now().UTC().UnixNano(),
		Ops:           tb.replOps,
	}
	recBytes := EncodeReplRecord(rec)
	if err := tb.batch.Set(storage.EncodeReplKey(lsn), recBytes); err != nil {
		tb.engine.completeReplLSN(lsn)
		return err
	}

	// Execute durable Pebble WAL commit OUTSIDE replMu so Pebble's lock-free group commit pipeline works at full speed!
	if err := tb.batch.Commit(ctx, storage.SyncDurable); err != nil {
		tb.engine.completeReplLSN(lsn)
		return err
	}

	_, newLastLSN, hook := tb.engine.completeReplLSN(lsn)
	if hook != nil {
		notifyLSN := lsn
		if newLastLSN > notifyLSN {
			notifyLSN = newLastLSN
		}
		if err := hook(notifyLSN, recBytes); err != nil {
			slog.Warn("Replication commit hook returned error (commit already durable locally)", "lsn", notifyLSN, "error", err)
		}
	}
	return nil
}

func (tb *TrackedBatch) Close() error {
	return tb.batch.Close()
}

// ApplyReplRecord applies a received ReplRecord idempotently on a replica (or during PITR replay).
func (e *Engine) ApplyReplRecord(ctx context.Context, raw []byte) (ReplRecord, error) {
	rec, err := DecodeReplRecord(raw)
	if err != nil {
		return ReplRecord{}, err
	}
	s, err := e.Storage()
	if err != nil {
		return ReplRecord{}, err
	}
	b := s.NewBatch(false)
	defer b.Close()

	for _, op := range rec.Ops {
		switch op.Kind {
		case ReplOpSet:
			if err := b.Set(op.Key, op.Value); err != nil {
				return ReplRecord{}, err
			}
		case ReplOpDelete:
			if err := b.Delete(op.Key); err != nil {
				return ReplRecord{}, err
			}
		case ReplOpDeleteRange:
			if err := b.DeleteRange(op.Key, op.Value); err != nil {
				return ReplRecord{}, err
			}
		}
	}
	var lsnBuf [8]byte
	binary.BigEndian.PutUint64(lsnBuf[:], rec.LSN)
	if err := b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:]); err != nil {
		return ReplRecord{}, err
	}
	if err := b.Commit(ctx, storage.SyncDurable); err != nil {
		return ReplRecord{}, err
	}
	e.replMu.Lock()
	e.lastLSN.Store(rec.LSN)
	if rec.LSN+1 > e.nextAllocLSN {
		e.nextAllocLSN = rec.LSN + 1
	}
	e.replMu.Unlock()
	if rec.LSN >= e.nextSeq.Load() {
		e.nextSeq.Store(rec.LSN + 1)
	}
	return rec, nil
}
