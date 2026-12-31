package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/objstore"
	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

const (
	numKeyLockStripes   = 4096
	numCommitLogShards  = 64
	maxCommitLogEntries = 1000000
)

// EngineOptions configures the single-Pebble LunaDB v2.1 engine.
type EngineOptions struct {
	DataDir             string
	CacheSizeBytes      int64
	DocCacheBytes       int64 // 0 = auto from MemoryProfile, < 0 = force off, > 0 = explicit budget
	MemTableSizeBytes   uint64
	MaxOpenFiles        int
	MinFreeDiskBytes    uint64
	MemoryProfile       string
	Role                NodeRole
	ReplicationEnabled  bool
	ReplicaWALArchive   bool
	LeaseRequired       bool
	WALArchiveDir       string
	ObjectStore         *objstore.Client
	BackupEncryptionKey []byte
	OnReplPreCommit     func() error
	OnReplCommit        func(lsn uint64, recBytes []byte) error
}

// RuntimeQuota defines dynamically hot-reloadable resource limits set via /admin/quota.
type RuntimeQuota struct {
	MaxDiskBytes     int64 `json:"max_disk_bytes"`
	MaxConns         int   `json:"max_conns"`
	MaxOpsPerSec     int64 `json:"max_ops_per_sec"`
	MaxQueryMemoryMB int64 `json:"max_query_memory_mb"`
	MaxWatchStreams  int   `json:"max_watch_streams,omitempty"`
	ReadOnly         bool  `json:"read_only"`
	GoMemLimitBytes  int64 `json:"gomemlimit_bytes,omitempty"`
	GoMaxProcs       int   `json:"gomaxprocs,omitempty"`
}

type suspendedState struct {
	reason    string
	retryable bool
}

type leaseState struct {
	term      uint64
	leaseID   string
	expiresAt time.Time
}

// ReplOpKind identifies physical storage mutations recorded in a ReplRecord.
type ReplOpKind byte

const (
	ReplOpSet         ReplOpKind = 1
	ReplOpDelete      ReplOpKind = 2
	ReplOpDeleteRange ReplOpKind = 3
	// ReplOpMerge replicates associative int64 lane Merge deltas (NSFullText 0x06/'s') atomically with MetaRepl/last_lsn.
	ReplOpMerge ReplOpKind = 4
	// ReplOpCDCMeta carries optional Change Stream operation metadata (insert vs update + field diff)
	// inside ReplRecord without writing extra keys to Pebble or breaking replica/PITR apply.
	ReplOpCDCMeta ReplOpKind = 0x7F
)

// CDCOpMeta encodes Change Stream metadata attached to a document write inside ReplRecord.
type CDCOpMeta struct {
	IsUpdate      bool           `bson:"u"`
	UpdatedFields map[string]any `bson:"uf,omitempty"`
	RemovedFields []string       `bson:"rf,omitempty"`
}

// ReplOp is a single physical Pebble batch mutation replicated by LSN.
type ReplOp struct {
	Kind  ReplOpKind
	Key   []byte
	Value []byte // Value for Set, EndKey for DeleteRange, nil for Delete
}

// ReplRecord represents an atomic committed batch serialized in NSRepl (0x05) and PITR .lwal archives.
// Format v0x02 embeds Term and PrevCRC32C inside the CRC32C-authenticated header.
type ReplRecord struct {
	Term          uint64
	LSN           uint64
	TimestampNano int64
	PrevCRC32C    uint32
	CRC32C        uint32
	Ops           []ReplOp
}

const (
	replMagic           = "LREP"
	replFormatVersionV2 = byte(0x02)
	replHeaderSizeV2    = 41
)

// EncodeReplRecord serializes a ReplRecord in v0x02 format (41-byte header + CRC32C over header metadata + ops).
func EncodeReplRecord(rec ReplRecord) []byte {
	raw, _ := EncodeReplRecordWithCRC(rec)
	return raw
}

// EncodeReplRecordWithCRC serializes rec in v0x02 format and returns both the encoded bytes and its CRC32C digest.
func EncodeReplRecordWithCRC(rec ReplRecord) ([]byte, uint32) {
	term := rec.Term
	if term == 0 {
		term = 1
	}
	bodySize := 0
	for _, op := range rec.Ops {
		bodySize += 1 + 4 + len(op.Key) + 4 + len(op.Value)
	}
	out := make([]byte, replHeaderSizeV2+bodySize)
	copy(out[0:4], replMagic)
	out[4] = replFormatVersionV2
	binary.LittleEndian.PutUint64(out[5:13], term)
	binary.LittleEndian.PutUint64(out[13:21], rec.LSN)
	binary.LittleEndian.PutUint64(out[21:29], uint64(rec.TimestampNano))
	binary.LittleEndian.PutUint32(out[29:33], rec.PrevCRC32C)
	binary.LittleEndian.PutUint32(out[37:41], uint32(len(rec.Ops)))

	pos := replHeaderSizeV2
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
	// Authenticate header metadata [5:33] (Term, LSN, TimestampNano, PrevCRC32C) AND body [37:] (OpCount + Ops).
	crc := storage.ChecksumCRC32CChain(out[5:33], out[37:])
	binary.LittleEndian.PutUint32(out[33:37], crc)
	return out, crc
}

func decodeReplOpsBody(raw []byte, pos int, opCount int) ([]ReplOp, error) {
	if opCount < 0 || opCount > 1_000_000 {
		return nil, fmt.Errorf("%w: unreasonable replication op count %d", ErrCorruptedData, opCount)
	}
	ops := make([]ReplOp, 0, opCount)
	for i := 0; i < opCount; i++ {
		if pos+9 > len(raw) {
			return nil, fmt.Errorf("%w: truncated replication op header", ErrCorruptedData)
		}
		kind := ReplOpKind(raw[pos])
		pos++
		kLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if kLen < 0 || pos+kLen+4 > len(raw) {
			return nil, fmt.Errorf("%w: truncated replication op key", ErrCorruptedData)
		}
		keyCopy := make([]byte, kLen)
		copy(keyCopy, raw[pos:pos+kLen])
		pos += kLen
		vLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if vLen < 0 || pos+vLen > len(raw) {
			return nil, fmt.Errorf("%w: truncated replication op value", ErrCorruptedData)
		}
		var valCopy []byte
		if vLen > 0 {
			valCopy = make([]byte, vLen)
			copy(valCopy, raw[pos:pos+vLen])
			pos += vLen
		}
		ops = append(ops, ReplOp{Kind: kind, Key: keyCopy, Value: valCopy})
	}
	return ops, nil
}

// DecodeReplRecord validates the header magic and CRC32C and decodes a v0x02 ReplRecord.
func DecodeReplRecord(raw []byte) (ReplRecord, error) {
	if len(raw) < replHeaderSizeV2 {
		return ReplRecord{}, fmt.Errorf("%w: truncated replication record (%d bytes)", ErrCorruptedData, len(raw))
	}
	if string(raw[0:4]) != replMagic {
		return ReplRecord{}, fmt.Errorf("%w: invalid replication record magic", ErrCorruptedData)
	}

	switch raw[4] {
	case replFormatVersionV2:
		expectedCRC := binary.LittleEndian.Uint32(raw[33:37])
		actualCRC := storage.ChecksumCRC32CChain(raw[5:33], raw[37:])
		if actualCRC != expectedCRC {
			return ReplRecord{}, fmt.Errorf("%w: v2 replication record CRC32C mismatch", ErrCorruptedData)
		}
		term := binary.LittleEndian.Uint64(raw[5:13])
		if term == 0 {
			term = 1
		}
		opCount := int(binary.LittleEndian.Uint32(raw[37:41]))
		ops, err := decodeReplOpsBody(raw, replHeaderSizeV2, opCount)
		if err != nil {
			return ReplRecord{}, err
		}
		return ReplRecord{
			Term:          term,
			LSN:           binary.LittleEndian.Uint64(raw[13:21]),
			TimestampNano: int64(binary.LittleEndian.Uint64(raw[21:29])),
			PrevCRC32C:    binary.LittleEndian.Uint32(raw[29:33]),
			CRC32C:        expectedCRC,
			Ops:           ops,
		}, nil

	default:
		return ReplRecord{}, fmt.Errorf("%w: unsupported replication record version 0x%02x", ErrCorruptedData, raw[4])
	}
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

	// Checkpoint quiesce barrier & replication LSN commit serialization:
	// ckptMu (RLock on Commit, Lock on CheckpointConsistent) guarantees BaseLSN matches hardlinked SSTables 1:1.
	// replCommitMu serializes LSN + PrevCRC32C assignment across durable replicated commits so failed commits
	// never advance lastLSN, corrupt lastEncodedReplCRC, or leave out-of-order LSN holes.
	ckptMu             sync.RWMutex
	replCommitMu       sync.Mutex
	replEnabled        atomic.Bool
	replicaWALArchive  atomic.Bool
	lastLSN            atomic.Uint64 // highest CONTIGUOUSLY durable LSN (1..lastLSN all committed)
	replMu             sync.Mutex
	assignedLSN        uint64 // highest LSN published to Pebble memtable (protected by replMu)
	lastEncodedReplCRC uint32
	lastAppliedReplCRC uint32
	onReplPreHook      func() error
	onReplHook         func(lsn uint64, recBytes []byte) error

	// S3/R2 object storage, encryption key, and latest verified backup LSN anchor for WAL retention pruning
	objStore            *objstore.Client
	backupEncKey        []byte
	latestBackupBaseLSN atomic.Uint64

	// v2.1 Open Core runtime control state: quotas, burst-safe disk tracking, suspension, and HA lease fencing.
	quotaPtr            atomic.Pointer[RuntimeQuota]
	suspendedPtr        atomic.Pointer[suspendedState]
	leaseRequired       atomic.Bool
	leaseMu             sync.RWMutex
	lease               leaseState
	hadValidLease       atomic.Bool
	fenceSweepDone      atomic.Bool
	diskUsageMu         sync.Mutex
	lastDiskUsageSample time.Time
	cachedDiskBytes     atomic.Int64
	liveWriteDeltaBytes atomic.Int64

	// Lock-free token bucket for MaxOpsPerSec enforcement
	rateMu         sync.Mutex
	rateTokens     float64
	rateLastRefill time.Time

	// Change Streams / CDC O(1) rotating broadcast channel and active watcher telemetry
	watchNotifyMu  sync.Mutex
	watchNotifyCh  chan struct{}
	activeWatchers atomic.Int64
	watchEventsOut atomic.Uint64

	// Bounded MVCC-consistent hot-page cache for NSVector (0x07) HNSW graph traversal
	vecCache *vecPageCache

	// Bounded 64-shard lazy S3-FIFO hot document cache for NSData (0x01) point reads & MGET
	docCache *docHotCache

	// Bounded analytical scan semaphore isolating OLTP queries from heavy GROUP BY / aggregation storms
	analyticalScanSem atomic.Pointer[chan struct{}]
	analyticalActive  atomic.Int32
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
		MemoryProfile:     opts.MemoryProfile,
	}
	engStorage, err := storage.OpenPebble(pOpts)
	if err != nil {
		return err
	}

	analyticalLimit := storage.ComputeAnalyticalConcurrency(opts.MemoryProfile, runtime.GOMAXPROCS(0))
	semCh := make(chan struct{}, analyticalLimit)
	docCacheBytes := opts.DocCacheBytes
	if docCacheBytes == 0 {
		docCacheBytes = docCacheBudgetForProfile(opts.MemoryProfile)
	} else if docCacheBytes < 0 {
		docCacheBytes = 0
	}
	e := &Engine{
		opts:          opts,
		storage:       engStorage,
		inFlight:      make(map[uint64]struct{}, 64),
		onReplPreHook: opts.OnReplPreCommit,
		onReplHook:    opts.OnReplCommit,
		objStore:      opts.ObjectStore,
		backupEncKey:  append([]byte(nil), opts.BackupEncryptionKey...),
		vecCache:      newVecPageCache(opts.CacheSizeBytes),
		docCache:      newDocHotCache(docCacheBytes),
	}
	e.analyticalScanSem.Store(&semCh)
	e.role.Store(opts.Role)
	e.replEnabled.Store(opts.ReplicationEnabled || opts.WALArchiveDir != "" || opts.ObjectStore != nil)
	e.replicaWALArchive.Store(opts.ReplicaWALArchive)
	e.leaseRequired.Store(opts.LeaseRequired)
	e.quotaPtr.Store(&RuntimeQuota{})
	e.rateLastRefill = time.Now()
	for i := range e.commitLog {
		e.commitLog[i].entries = make(map[string]uint64)
	}
	e.RefreshDiskBytes()

	// Restore persisted last_lsn from MetaRepl and (on primary) the highest NSRepl record so
	// LSNs and MVCC sequences never regress even after an abrupt crash during concurrent commits.
	var persistedLSN uint64
	lastLSNKey := storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn"))
	if raw, found, gErr := engStorage.Get(context.Background(), lastLSNKey); gErr == nil && found && len(raw) == 8 {
		persistedLSN = binary.BigEndian.Uint64(raw)
	}
	if it, itErr := engStorage.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(1),
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	}); itErr == nil {
		if it.Last() && it.Valid() {
			if maxReplLSN, ok := storage.DecodeReplLSN(it.Key()); ok {
				if opts.Role != RoleReplica && maxReplLSN > persistedLSN {
					persistedLSN = maxReplLSN
				}
				if maxReplLSN == persistedLSN {
					if lastRec, decErr := DecodeReplRecord(it.Value()); decErr == nil {
						e.lastEncodedReplCRC = lastRec.CRC32C
						e.lastAppliedReplCRC = lastRec.CRC32C
					}
				}
			}
		}
		_ = it.Close()
	}
	e.lastLSN.Store(persistedLSN)
	e.assignedLSN = persistedLSN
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
	e.ckptMu.Lock()
	defer e.ckptMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.open.Swap(false) {
		return nil
	}
	e.BroadcastWatchers()
	var err error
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
		err = e.storage.Close()
		e.storage = nil
	}
	// Close and clear caches strictly AFTER closing Pebble storage so concurrent readers
	// cannot re-insert stale entries into an orphaned cache during shutdown fsync.
	e.vecCache.Close()
	e.docCache.Close()
	return err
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
	e.mu.Lock()
	e.opts.Role = role
	e.mu.Unlock()
	e.role.Store(role)
}

// Options returns a snapshot copy of the Engine's configuration options safely under e.mu.
func (e *Engine) Options() EngineOptions {
	e.mu.RLock()
	cp := e.opts
	e.mu.RUnlock()
	return cp
}

func (e *Engine) LastLSN() uint64 {
	return e.lastLSN.Load()
}

// ResetLSNToBase aligns the engine's contiguous LSN state to a restored checkpoint's BaseLSN
// and removes any stray out-of-order NSRepl keys above baseLSN from the restored snapshot.
// SetReplicaWALArchive enables or disables archiving replicated WAL records on a replica for cloud-side PITR.
func (e *Engine) SetReplicaWALArchive(enabled bool) {
	if e == nil {
		return
	}
	e.replicaWALArchive.Store(enabled)
}

// ReplicaWALArchive reports whether replica-side WAL archiving is enabled.
func (e *Engine) ReplicaWALArchive() bool {
	if e == nil {
		return false
	}
	return e.replicaWALArchive.Load()
}

func (e *Engine) ResetLSNToBase(baseLSN uint64) error {
	e.ckptMu.Lock()
	defer e.ckptMu.Unlock()
	e.replCommitMu.Lock()
	defer e.replCommitMu.Unlock()

	s, err := e.Storage()
	if err != nil {
		return err
	}
	var baseCRC uint32
	if baseLSN > 0 {
		if rawRec, found, gErr := s.Get(context.Background(), storage.EncodeReplKey(baseLSN)); gErr == nil && found {
			if rec, decErr := DecodeReplRecord(rawRec); decErr == nil {
				baseCRC = rec.CRC32C
			}
		}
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
	e.vecCache.BeginWrite()
	e.vecCache.Clear()
	err = b.Commit(context.Background(), storage.SyncDurable)
	e.vecCache.Clear()
	e.vecCache.EndWrite()
	if err != nil {
		return err
	}
	e.replMu.Lock()
	e.lastLSN.Store(baseLSN)
	e.assignedLSN = baseLSN
	e.lastEncodedReplCRC = baseCRC
	e.lastAppliedReplCRC = baseCRC
	e.replMu.Unlock()
	if baseLSN >= e.nextSeq.Load() {
		e.nextSeq.Store(baseLSN + 1)
	}
	e.docCache.Clear()
	return nil
}

// CheckpointConsistent briefly quiesces concurrent commits while taking a hardlink Pebble Checkpoint,
// guaranteeing that the returned EngineMetadata and BaseLSN match the physical checkpoint 1:1.
func (e *Engine) CheckpointConsistent(ctx context.Context, destDir string) (*storage.CheckpointResult, storage.EngineMetadata, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.ckptMu.Lock()
	defer e.ckptMu.Unlock()

	s, err := e.Storage()
	if err != nil {
		return nil, storage.EngineMetadata{}, 0, err
	}
	meta := e.Metadata()
	baseLSN := e.LastLSN()
	res, err := s.Checkpoint(ctx, destDir)
	if err != nil {
		return nil, storage.EngineMetadata{}, 0, err
	}
	return res, meta, baseLSN, nil
}

// ObjectStore returns the configured zero-dependency S3/R2 client (or nil if local-only).
func (e *Engine) ObjectStore() *objstore.Client {
	e.mu.RLock()
	c := e.objStore
	e.mu.RUnlock()
	return c
}

// WALArchiveDir returns the configured local PITR WAL archive directory (empty if disabled).
func (e *Engine) WALArchiveDir() string {
	e.mu.RLock()
	d := e.opts.WALArchiveDir
	e.mu.RUnlock()
	return d
}

// WatchNotifyChan returns a channel closed as soon as the next commit, replica apply, suspend, or close occurs.
func (e *Engine) WatchNotifyChan() <-chan struct{} {
	e.watchNotifyMu.Lock()
	ch := e.watchNotifyCh
	if ch == nil {
		ch = make(chan struct{})
		e.watchNotifyCh = ch
	}
	e.watchNotifyMu.Unlock()
	return ch
}

// BroadcastWatchers wakes all waiting Change Stream cursors in O(1) without allocating when idle.
func (e *Engine) BroadcastWatchers() {
	e.watchNotifyMu.Lock()
	if e.watchNotifyCh != nil {
		close(e.watchNotifyCh)
		e.watchNotifyCh = nil
	}
	e.watchNotifyMu.Unlock()
}

// TryAcquireWatchStream reserves a Change Stream slot, enforcing RuntimeQuota.MaxWatchStreams when > 0.
func (e *Engine) TryAcquireWatchStream() error {
	if err := e.CheckActive(); err != nil {
		return err
	}
	for {
		cur := e.activeWatchers.Load()
		q := e.GetQuota()
		if q.MaxWatchStreams > 0 && int(cur) >= q.MaxWatchStreams {
			return &QuotaExceededError{
				Resource: "watch_streams",
				Reason:   "maximum concurrent change streams reached for active plan",
				Current:  cur,
				Limit:    int64(q.MaxWatchStreams),
			}
		}
		if e.activeWatchers.CompareAndSwap(cur, cur+1) {
			return nil
		}
	}
}

// ReleaseWatchStream releases a previously acquired Change Stream slot.
func (e *Engine) ReleaseWatchStream() {
	if e.activeWatchers.Add(-1) < 0 {
		e.activeWatchers.Store(0)
	}
}

// ActiveWatchers returns the number of active Change Stream subscribers on this node.
func (e *Engine) ActiveWatchers() int {
	n := e.activeWatchers.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

// AddWatchEventsOut increments the total number of real CDC change events delivered to watchers (excluding heartbeats).
func (e *Engine) AddWatchEventsOut(n uint64) {
	if n > 0 {
		e.watchEventsOut.Add(n)
	}
}

// WatchEventsOut returns the cumulative count of delivered CDC change events (excluding idle heartbeats).
func (e *Engine) WatchEventsOut() uint64 {
	return e.watchEventsOut.Load()
}

// WaitWatchersDrained waits up to timeout for active watchers to flush WatchFrameEnd and release their slots.
func (e *Engine) WaitWatchersDrained(timeout time.Duration) {
	if e.ActiveWatchers() == 0 || timeout <= 0 {
		return
	}
	deadline := time.Now().Add(timeout)
	for e.ActiveWatchers() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
}

// BackupEncryptionKey returns a defensive copy of the 32-byte AES-256-GCM backup encryption key (nil if disabled).
func (e *Engine) BackupEncryptionKey() []byte {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(e.backupEncKey) == 0 {
		return nil
	}
	return append([]byte(nil), e.backupEncKey...)
}

// SetLatestVerifiedBackupLSN updates the highest base LSN backed up and verified (used as WAL retention pruning ceiling).
func (e *Engine) SetLatestVerifiedBackupLSN(lsn uint64) {
	for {
		cur := e.latestBackupBaseLSN.Load()
		if lsn <= cur {
			return
		}
		if e.latestBackupBaseLSN.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

// LatestVerifiedBackupLSN returns the latest verified backup base LSN (0 if no backup has completed).
func (e *Engine) LatestVerifiedBackupLSN() uint64 {
	return e.latestBackupBaseLSN.Load()
}

func (e *Engine) SetReplicationEnabled(enabled bool) {
	e.mu.Lock()
	e.opts.ReplicationEnabled = enabled
	e.mu.Unlock()
	e.replEnabled.Store(enabled)
}

func (e *Engine) SetReplPreCommitHook(fn func() error) {
	e.mu.Lock()
	e.opts.OnReplPreCommit = fn
	e.mu.Unlock()
	e.replMu.Lock()
	e.onReplPreHook = fn
	e.replMu.Unlock()
}

func (e *Engine) SetReplCommitHook(fn func(lsn uint64, recBytes []byte) error) {
	e.mu.Lock()
	e.opts.OnReplCommit = fn
	e.mu.Unlock()
	e.replMu.Lock()
	e.onReplHook = fn
	e.replMu.Unlock()
}

// LeaseSnapshot captures the engine's lease fencing state for lossless reopen/rollback.
type LeaseSnapshot struct {
	Term           uint64
	LeaseID        string
	ExpiresAt      time.Time
	HadValidLease  bool
	FenceSweepDone bool
}

// SnapshotLease returns the current lease state when a lease has been set (!expiresAt.IsZero()).
func (e *Engine) SnapshotLease() (LeaseSnapshot, bool) {
	if e == nil {
		return LeaseSnapshot{}, false
	}
	e.leaseMu.RLock()
	st := e.lease
	e.leaseMu.RUnlock()
	if st.expiresAt.IsZero() {
		return LeaseSnapshot{}, false
	}
	return LeaseSnapshot{
		Term:           st.term,
		LeaseID:        st.leaseID,
		ExpiresAt:      st.expiresAt,
		HadValidLease:  e.hadValidLease.Load(),
		FenceSweepDone: e.fenceSweepDone.Load(),
	}, true
}

// RestoreLease restores a previously captured lease state when !snap.ExpiresAt.IsZero().
func (e *Engine) RestoreLease(snap LeaseSnapshot) {
	if e == nil || snap.ExpiresAt.IsZero() {
		return
	}
	e.leaseMu.Lock()
	e.lease = leaseState{
		term:      snap.Term,
		leaseID:   snap.LeaseID,
		expiresAt: snap.ExpiresAt,
	}
	e.leaseMu.Unlock()
	e.hadValidLease.Store(snap.HadValidLease)
	e.fenceSweepDone.Store(snap.FenceSweepDone)
}

func (e *Engine) Stats() storage.EngineStats {
	s, err := e.Storage()
	if err != nil {
		return storage.EngineStats{}
	}
	return s.Stats()
}

// Metadata returns the current persisted storage EngineMetadata (including Term, ClusterID, BranchLSN).
func (e *Engine) Metadata() storage.EngineMetadata {
	s, err := e.Storage()
	if err != nil {
		return storage.EngineMetadata{Term: 1}
	}
	return s.Metadata()
}

// Term returns the current replication/failover timeline term (>= 1).
func (e *Engine) Term() uint64 {
	return e.Metadata().Term
}

// SetLeaseRequired enables or disables mandatory HA primary lease verification.
func (e *Engine) SetLeaseRequired(req bool) {
	e.mu.Lock()
	e.opts.LeaseRequired = req
	e.mu.Unlock()
	e.leaseRequired.Store(req)
}

// IsLeaseRequired reports whether primary writes require an active lease.
func (e *Engine) IsLeaseRequired() bool {
	return e.leaseRequired.Load()
}

// LeasePrimaryEarlyFenceGuard is subtracted from primary lease TTLs (> 1s) so a partitioned primary
// deterministically self-fences using Go's monotonic clock 500ms BEFORE nominal control-plane expiry.
const LeasePrimaryEarlyFenceGuard = 500 * time.Millisecond

func effectivePrimaryLeaseTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	if ttl > time.Second {
		return ttl - LeasePrimaryEarlyFenceGuard
	}
	return ttl
}

// RenewLease validates term monotonicity and extends the primary fencing lease.
func (e *Engine) RenewLease(term uint64, leaseID string, ttl time.Duration) error {
	if !e.open.Load() {
		return ErrEngineClosed
	}
	e.leaseMu.Lock()
	defer e.leaseMu.Unlock()
	curTerm := e.Term()
	if term < curTerm {
		return fmt.Errorf("stale lease term %d < current term %d", term, curTerm)
	}
	if term > curTerm {
		s, err := e.Storage()
		if err != nil {
			return err
		}
		if err := s.UpdateTerm(term); err != nil {
			return err
		}
	}
	effTTL := effectivePrimaryLeaseTTL(ttl)
	e.lease = leaseState{
		term:      term,
		leaseID:   leaseID,
		expiresAt: time.Now().Add(effTTL),
	}
	e.hadValidLease.Store(true)
	e.fenceSweepDone.Store(false)
	return nil
}

// Promote atomically advances the node's timeline to newTerm (> currentTerm), switches role to Primary
// without process restart, and arms the primary lease.
func (e *Engine) Promote(newTerm uint64, leaseID string, leaseTTL time.Duration) error {
	if !e.open.Load() {
		return ErrEngineClosed
	}
	e.leaseMu.Lock()
	curTerm := e.Term()
	if newTerm <= curTerm {
		e.leaseMu.Unlock()
		return fmt.Errorf("promote requires new_term (%d) > current term (%d)", newTerm, curTerm)
	}
	s, err := e.Storage()
	if err != nil {
		e.leaseMu.Unlock()
		return err
	}
	if err := s.UpdateTerm(newTerm); err != nil {
		e.leaseMu.Unlock()
		return err
	}
	effTTL := effectivePrimaryLeaseTTL(leaseTTL)
	e.lease = leaseState{
		term:      newTerm,
		leaseID:   leaseID,
		expiresAt: time.Now().Add(effTTL),
	}
	e.leaseMu.Unlock()
	e.SetRole(RolePrimary)
	e.hadValidLease.Store(true)
	e.fenceSweepDone.Store(false)
	return nil
}

// ConsumeSelfFenceTransition reports true once per transition from an active primary lease into IsFenced() == true,
// allowing the TCP server to immediately abort in-flight TXs and sweep open client connections.
func (e *Engine) ConsumeSelfFenceTransition() bool {
	if e == nil || !e.hadValidLease.Load() || !e.IsFenced() {
		return false
	}
	return e.fenceSweepDone.CompareAndSwap(false, true)
}

// WaitForLSN blocks up to timeout (or ctx cancellation) until LastLSN() >= minLSN,
// waking in O(1) via WatchNotifyChan() on every local commit or replica WAL apply.
func (e *Engine) WaitForLSN(ctx context.Context, minLSN uint64, timeout time.Duration) bool {
	if minLSN == 0 || e.LastLSN() >= minLSN {
		return true
	}
	if timeout <= 0 || !e.open.Load() {
		return e.LastLSN() >= minLSN
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		if !e.open.Load() {
			return e.LastLSN() >= minLSN
		}
		if susp, _, _ := e.IsSuspended(); susp {
			return e.LastLSN() >= minLSN
		}
		notifyCh := e.WatchNotifyChan()
		if e.LastLSN() >= minLSN {
			return true
		}
		if ctx != nil {
			select {
			case <-notifyCh:
				if e.LastLSN() >= minLSN {
					return true
				}
			case <-timer.C:
				return e.LastLSN() >= minLSN
			case <-ctx.Done():
				return e.LastLSN() >= minLSN
			}
		} else {
			select {
			case <-notifyCh:
				if e.LastLSN() >= minLSN {
					return true
				}
			case <-timer.C:
				return e.LastLSN() >= minLSN
			}
		}
	}
}

// IsFenced reports whether this primary node has self-fenced due to an expired or mismatched lease.
func (e *Engine) IsFenced() bool {
	if !e.leaseRequired.Load() || e.IsReplica() {
		return false
	}
	curTerm := e.Term()
	e.leaseMu.RLock()
	st := e.lease
	e.leaseMu.RUnlock()
	if st.expiresAt.IsZero() || st.term != curTerm || time.Now().After(st.expiresAt) {
		return true
	}
	return false
}

// DocCache returns the engine's sharded S3-FIFO hot document cache (nil when disabled, e.g. Free/low profile).
func (e *Engine) DocCache() *docHotCache {
	if e == nil {
		return nil
	}
	return e.docCache
}

// VecCache returns the engine's bounded MVCC-aware vector page cache (or nil if unavailable).
func (e *Engine) VecCache() *vecPageCache {
	if e == nil {
		return nil
	}
	return e.vecCache
}

// MemoryProfile returns the normalized memory profile configured on the engine.
func (e *Engine) MemoryProfile() string {
	if e == nil {
		return "balanced"
	}
	return storage.NormalizeMemoryProfile(e.opts.MemoryProfile)
}

// AnalyticalScanConcurrency returns the maximum number of concurrent heavy analytical queries allowed.
func (e *Engine) AnalyticalScanConcurrency() int {
	if e == nil {
		return 0
	}
	chPtr := e.analyticalScanSem.Load()
	if chPtr == nil {
		return 0
	}
	return cap(*chPtr)
}

// AnalyticalScanInFlight returns the number of analytical scans currently holding a semaphore slot.
func (e *Engine) AnalyticalScanInFlight() int {
	if e == nil {
		return 0
	}
	return int(e.analyticalActive.Load())
}

// ResizeAnalyticalScanSem dynamically updates the analytical scan concurrency limit when GoMaxProcs or profile changes.
func (e *Engine) ResizeAnalyticalScanSem(effCPUs int) {
	if e == nil {
		return
	}
	limit := storage.ComputeAnalyticalConcurrency(e.opts.MemoryProfile, effCPUs)
	if old := e.analyticalScanSem.Load(); old != nil && cap(*old) == limit {
		return
	}
	newCh := make(chan struct{}, limit)
	e.analyticalScanSem.Store(&newCh)
}

// AcquireAnalyticalScan acquires a slot in the engine's AnalyticalScanSem, honoring ctx cancellation
// without blocking or leaking tokens. OLTP reads/writes and BM25/HNSW bypass this semaphore.
func (e *Engine) AcquireAnalyticalScan(ctx context.Context) (func(), error) {
	if e == nil {
		return func() {}, nil
	}
	chPtr := e.analyticalScanSem.Load()
	if chPtr == nil {
		return func() {}, nil
	}
	sem := *chPtr
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case sem <- struct{}{}:
		e.analyticalActive.Add(1)
		var once sync.Once
		return func() {
			once.Do(func() {
				e.analyticalActive.Add(-1)
				<-sem
			})
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// SetQuota atomically hot-reloads runtime resource quotas (including live GOMEMLIMIT/GOMAXPROCS adjustments when supplied).
func (e *Engine) SetQuota(q RuntimeQuota) {
	cp := q
	e.quotaPtr.Store(&cp)
	if cp.GoMemLimitBytes > 0 {
		debug.SetMemoryLimit(cp.GoMemLimitBytes)
	}
	if cp.GoMaxProcs > 0 {
		runtime.GOMAXPROCS(cp.GoMaxProcs)
		e.ResizeAnalyticalScanSem(cp.GoMaxProcs)
	}
	e.rateMu.Lock()
	if cp.MaxOpsPerSec > 0 {
		e.rateTokens = float64(cp.MaxOpsPerSec)
		e.rateLastRefill = time.Now()
	}
	e.rateMu.Unlock()
}

// GetQuota returns the active RuntimeQuota snapshot.
func (e *Engine) GetQuota() RuntimeQuota {
	if p := e.quotaPtr.Load(); p != nil {
		return *p
	}
	return RuntimeQuota{}
}

// Suspend transitions the engine into suspended state ("admin"/"maintenance"/"billing" -> retryable=false, "scale_to_zero"/"draining" -> retryable=true).
func (e *Engine) Suspend(reason string) {
	norm := reason
	if norm == "" {
		norm = "scale_to_zero"
	}
	retryable := norm == "scale_to_zero" || norm == "draining"
	e.suspendedPtr.Store(&suspendedState{
		reason:    norm,
		retryable: retryable,
	})
	e.BroadcastWatchers()
}

// Resume clears the suspended state immediately.
func (e *Engine) Resume() {
	e.suspendedPtr.Store(nil)
}

// IsSuspended returns (suspended, reason, retryable).
func (e *Engine) IsSuspended() (bool, string, bool) {
	if st := e.suspendedPtr.Load(); st != nil {
		return true, st.reason, st.retryable
	}
	return false, "", false
}

// CheckActive verifies the engine is open and not suspended.
func (e *Engine) CheckActive() error {
	if !e.open.Load() {
		return ErrEngineClosed
	}
	if st := e.suspendedPtr.Load(); st != nil {
		obs.Global.SuspendedRejections.Add(1)
		return &TenantSuspendedError{Reason: st.reason, Retryable: st.retryable}
	}
	return nil
}

// CheckReadable verifies the engine is open, not suspended, and (if acting as primary with lease fencing enabled)
// has not self-fenced due to an expired or superseded lease (preventing stale reads on partitioned primaries).
func (e *Engine) CheckReadable() error {
	if err := e.CheckActive(); err != nil {
		return err
	}
	if !e.IsReplica() && e.IsFenced() {
		obs.Global.FencedRejections.Add(1)
		return ErrFencedPrimary
	}
	return nil
}

// CheckRateLimit enforces RuntimeQuota.MaxOpsPerSec via a token bucket.
func (e *Engine) CheckRateLimit() error {
	q := e.GetQuota()
	if q.MaxOpsPerSec <= 0 {
		return nil
	}
	now := time.Now()
	rate := float64(q.MaxOpsPerSec)
	burst := rate
	if burst < 1 {
		burst = 1
	}

	e.rateMu.Lock()
	elapsed := now.Sub(e.rateLastRefill).Seconds()
	if elapsed > 0 {
		e.rateTokens += elapsed * rate
		if e.rateTokens > burst {
			e.rateTokens = burst
		}
		e.rateLastRefill = now
	}
	if e.rateTokens < 1.0 {
		e.rateMu.Unlock()
		obs.Global.RateLimitRejections.Add(1)
		return ErrRateLimited
	}
	e.rateTokens -= 1.0
	e.rateMu.Unlock()
	return nil
}

// RefreshDiskBytes forces an immediate sample of SSTable + MemTable usage and resets liveWriteDeltaBytes.
func (e *Engine) RefreshDiskBytes() int64 {
	s, err := e.Storage()
	if err != nil {
		return e.cachedDiskBytes.Load()
	}
	e.diskUsageMu.Lock()
	st := s.Stats()
	total := st.DiskBytes + int64(st.MemTableBytes)
	e.cachedDiskBytes.Store(total)
	e.liveWriteDeltaBytes.Store(0)
	e.lastDiskUsageSample = time.Now()
	e.diskUsageMu.Unlock()
	return total
}

// EffectiveDiskBytes returns cachedDiskBytes + liveWriteDeltaBytes, refreshing from Pebble at most every 1s
// so bursts into MemTable between refreshes are accounted immediately with zero blind spot.
func (e *Engine) EffectiveDiskBytes() int64 {
	e.diskUsageMu.Lock()
	needRefresh := time.Since(e.lastDiskUsageSample) >= time.Second
	e.diskUsageMu.Unlock()
	if needRefresh {
		e.RefreshDiskBytes()
	}
	delta := e.liveWriteDeltaBytes.Load()
	if delta < 0 {
		delta = 0
	}
	return e.cachedDiskBytes.Load() + delta
}

func (e *Engine) addLiveWriteDelta(delta int64) {
	if delta > 0 {
		e.liveWriteDeltaBytes.Add(delta)
		obs.Global.LogicalBytesWritten.Add(uint64(delta))
	}
}

// CheckWritable verifies the node can execute mutations (including space-freeing deletes/compactions).
// Does NOT enforce MaxDiskBytes or full growth MinFreeDiskBytes so tenants at disk full can delete records/collections and compact!
func (e *Engine) CheckWritable() error {
	if err := e.CheckActive(); err != nil {
		return err
	}
	if e.IsReplica() {
		return ErrReadOnlyReplica
	}
	if e.IsFenced() {
		obs.Global.FencedRejections.Add(1)
		return ErrFencedPrimary
	}
	q := e.GetQuota()
	if q.ReadOnly {
		obs.Global.QuotaRejections.Add(1)
		return &QuotaExceededError{Resource: "write_access", Reason: "read_only_enforced"}
	}
	if _, err := e.Storage(); err != nil {
		return err
	}
	return nil
}

// CheckQuotaForGrowth verifies CheckWritable(), OS MinFreeDiskBytes safety cushion, AND RuntimeQuota.MaxDiskBytes on space-growing writes.
func (e *Engine) CheckQuotaForGrowth() error {
	if err := e.CheckWritable(); err != nil {
		return err
	}
	s, err := e.Storage()
	if err != nil {
		return err
	}
	if err := s.CheckDiskSpace(); err != nil {
		return err
	}
	q := e.GetQuota()
	if q.MaxDiskBytes > 0 {
		cur := e.EffectiveDiskBytes()
		if cur >= q.MaxDiskBytes {
			obs.Global.QuotaRejections.Add(1)
			return &QuotaExceededError{
				Resource: "disk",
				Reason:   "max_disk_bytes_exceeded",
				Current:  cur,
				Limit:    q.MaxDiskBytes,
			}
		}
	}
	return nil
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

// CaptureSnapshotAndStartSeq atomically computes the conservative startSeq watermark (minInFlight - 1)
// BEFORE acquiring the Pebble Snapshot, guaranteeing that any write not visible in snap has commitSeq > startSeq.
func (e *Engine) CaptureSnapshotAndStartSeq(ctx context.Context) (storage.Snapshot, uint64, error) {
	s, err := e.Storage()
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
	snap, err := s.NewSnapshot(ctx)
	if err != nil {
		return nil, 0, err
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

// LockAllStripes acquires all 4096 key-lock stripes in strictly ascending order (deadlock-free with LockKeys)
// to form an exact, microsecond-scale DDL quiesce barrier around index catalog state transitions.
func (e *Engine) LockAllStripes() func() {
	for i := 0; i < numKeyLockStripes; i++ {
		e.keyLocks[i].Lock()
	}
	return func() {
		for i := numKeyLockStripes - 1; i >= 0; i-- {
			e.keyLocks[i].Unlock()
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
	if !hasActiveTx && e.activeTxCount.Load() > 0 {
		return 0
	}
	pruned := 0
	for i := range e.commitLog {
		sh := &e.commitLog[i]
		sh.mu.Lock()
		if !hasActiveTx {
			if e.activeTxCount.Load() > 0 {
				sh.mu.Unlock()
				continue
			}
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
	engine        *Engine
	batch         storage.WriteBatch
	track               bool
	skipFencing         bool
	committedLocally    bool
	replOps             []ReplOp
	assignedLSN   uint64
	pendingMerges       map[string][]int64
	pendingRollupMerges map[string]*rollupMergeState
	vecWrites           map[string][]byte // nil slice means deleted/evicted
	vecClearCols        []uint32
	vecClearIndexes     [][2]uint32
	vecClearAll         bool
	docKeys             []string
	docClearCols        []uint32
	docClearAll         bool
}

// SetSkipFencing exempts internal local recovery/system batches from primary lease fencing checks.
func (tb *TrackedBatch) SetSkipFencing(skip bool) {
	if tb != nil {
		tb.skipFencing = skip
	}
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

func (tb *TrackedBatch) recordVecSet(key, val []byte) {
	if len(key) < 10 || key[0] != storage.NSVector || !isCacheableVecTag(key) {
		return
	}
	if tb.vecWrites == nil {
		tb.vecWrites = make(map[string][]byte, 32)
	}
	tag := key[9]
	// Eagerly cache compact core/doc-map entries on commit; tag 'r' (exact float32) is invalidate-only
	// so bulk ingestion never floods the 'r' sub-budget and hot reads populate it lazily.
	if tag == 'r' {
		tb.vecWrites[string(key)] = nil
		return
	}
	maxVal := maxVecValBytesForTag(tag)
	if maxVal > 0 && len(val) <= maxVal {
		cp := make([]byte, len(val))
		copy(cp, val)
		tb.vecWrites[string(key)] = cp
	} else {
		tb.vecWrites[string(key)] = nil
	}
}

func (tb *TrackedBatch) recordVecDelete(key []byte) {
	if len(key) < 10 || key[0] != storage.NSVector || !isCacheableVecTag(key) {
		return
	}
	if tb.vecWrites == nil {
		tb.vecWrites = make(map[string][]byte, 16)
	}
	tb.vecWrites[string(key)] = nil
}

func (tb *TrackedBatch) recordDocTouch(key []byte) {
	if tb.engine == nil || tb.engine.docCache == nil || tb.docClearAll || len(key) < 6 || key[0] != storage.NSData {
		return
	}
	tb.docKeys = append(tb.docKeys, string(key))
}

func (tb *TrackedBatch) invalidateDocCache() {
	if tb.engine == nil || tb.engine.docCache == nil {
		return
	}
	if tb.docClearAll {
		tb.engine.docCache.Clear()
		return
	}
	for _, colID := range tb.docClearCols {
		tb.engine.docCache.InvalidateCollection(colID)
	}
	for _, dk := range tb.docKeys {
		tb.engine.docCache.InvalidateKeyString(dk)
	}
}

func (tb *TrackedBatch) Set(key, val []byte) error {
	if err := tb.batch.Set(key, val); err != nil {
		return err
	}
	tb.recordVecSet(key, val)
	tb.recordDocTouch(key)
	if tb.track {
		kCopy := append([]byte(nil), key...)
		vCopy := append([]byte(nil), val...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpSet, Key: kCopy, Value: vCopy})
	}
	return nil
}

type rollupMergeState struct {
	count int64
	lanes []rollupMetricLane
}

func (tb *TrackedBatch) Merge(key, val []byte) error {
	// Coalesce associative int64 BM25 statistics merges ([0x06][colID][idxID]['s']...) per batch
	// so bulk SetMany / CreateIndexEx commits write 1 Merge per unique stats key instead of N!
	if len(key) >= 10 && key[0] == storage.NSFullText && key[9] == 's' && len(val) > 0 && len(val)%8 == 0 && len(val) <= 64 {
		if tb.pendingMerges == nil {
			tb.pendingMerges = make(map[string][]int64, 32)
		}
		lanes := len(val) / 8
		kStr := string(key)
		acc := tb.pendingMerges[kStr]
		if len(acc) < lanes {
			grown := make([]int64, lanes)
			copy(grown, acc)
			acc = grown
		}
		for i := 0; i < lanes; i++ {
			acc[i] += int64(binary.LittleEndian.Uint64(val[i*8 : (i+1)*8]))
		}
		tb.pendingMerges[kStr] = acc
		return nil
	}
	// Coalesce associative int128 micro-unit rollup merges ([0x08][colID][rollupID]['r']...) per batch!
	if len(key) >= 10 && key[0] == storage.NSRollup && key[9] == 'r' && len(val) >= 8 && (len(val)-8)%24 == 0 && len(val) <= 8+MaxRollupMetrics*24 {
		if tb.pendingRollupMerges == nil {
			tb.pendingRollupMerges = make(map[string]*rollupMergeState, 16)
		}
		kStr := string(key)
		st := tb.pendingRollupMerges[kStr]
		if st == nil {
			st = &rollupMergeState{}
			tb.pendingRollupMerges[kStr] = st
		}
		st.count += int64(binary.LittleEndian.Uint64(val[0:8]))
		n := (len(val) - 8) / 24
		if len(st.lanes) < n {
			grown := make([]rollupMetricLane, n)
			copy(grown, st.lanes)
			st.lanes = grown
		}
		for i := 0; i < n; i++ {
			off := 8 + i*24
			st.lanes[i].nonNull += int64(binary.LittleEndian.Uint64(val[off : off+8]))
			opLo := binary.LittleEndian.Uint64(val[off+8 : off+16])
			opHi := int64(binary.LittleEndian.Uint64(val[off+16 : off+24]))
			st.lanes[i].sumLo, st.lanes[i].sumHi = addInt128(st.lanes[i].sumLo, st.lanes[i].sumHi, opLo, opHi)
		}
		return nil
	}
	if err := tb.batch.Merge(key, val); err != nil {
		return err
	}
	if tb.track {
		kCopy := append([]byte(nil), key...)
		vCopy := append([]byte(nil), val...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpMerge, Key: kCopy, Value: vCopy})
	}
	return nil
}

func (tb *TrackedBatch) flushPendingMerges() error {
	if len(tb.pendingMerges) > 0 {
		keys := make([]string, 0, len(tb.pendingMerges))
		for k := range tb.pendingMerges {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, kStr := range keys {
			acc := tb.pendingMerges[kStr]
			nonZero := false
			for _, v := range acc {
				if v != 0 {
					nonZero = true
					break
				}
			}
			if !nonZero {
				continue
			}
			valBytes := make([]byte, len(acc)*8)
			for i, v := range acc {
				binary.LittleEndian.PutUint64(valBytes[i*8:(i+1)*8], uint64(v))
			}
			kBytes := []byte(kStr)
			if err := tb.batch.Merge(kBytes, valBytes); err != nil {
				return err
			}
			if tb.track {
				tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpMerge, Key: kBytes, Value: valBytes})
			}
		}
		clear(tb.pendingMerges)
	}
	if len(tb.pendingRollupMerges) > 0 {
		keys := make([]string, 0, len(tb.pendingRollupMerges))
		for k := range tb.pendingRollupMerges {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, kStr := range keys {
			st := tb.pendingRollupMerges[kStr]
			if st == nil || isZeroRollupDelta(st.count, st.lanes) {
				continue
			}
			valBytes := encodeRollupDelta(st.count, st.lanes)
			kBytes := []byte(kStr)
			if err := tb.batch.Merge(kBytes, valBytes); err != nil {
				return err
			}
			if tb.track {
				tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpMerge, Key: kBytes, Value: valBytes})
			}
		}
		clear(tb.pendingRollupMerges)
	}
	return nil
}

func (tb *TrackedBatch) invalidatePreCommitVecCache() {
	if tb.engine == nil || tb.engine.vecCache == nil {
		return
	}
	if tb.vecClearAll {
		tb.engine.vecCache.Clear()
		return
	}
	for _, colID := range tb.vecClearCols {
		tb.engine.vecCache.InvalidateCollection(colID)
	}
	for _, pair := range tb.vecClearIndexes {
		tb.engine.vecCache.InvalidateIndex(pair[0], pair[1])
	}
	for k := range tb.vecWrites {
		tb.engine.vecCache.DeleteKeyString(k)
	}
}

func (tb *TrackedBatch) applyPostCommitVecCache() {
	if tb.engine == nil || tb.engine.vecCache == nil {
		return
	}
	if tb.vecClearAll || len(tb.vecClearCols) > 0 || len(tb.vecClearIndexes) > 0 {
		tb.invalidatePreCommitVecCache()
		return
	}
	if len(tb.vecWrites) == 0 {
		return
	}
	cacheSeq := tb.engine.nextSeq.Add(1)
	for k, v := range tb.vecWrites {
		if v != nil {
			tb.engine.vecCache.PutOwnedString(k, v, cacheSeq)
		}
	}
}

func (tb *TrackedBatch) Delete(key []byte) error {
	if len(tb.pendingMerges) > 0 {
		delete(tb.pendingMerges, string(key))
	}
	if len(tb.pendingRollupMerges) > 0 {
		delete(tb.pendingRollupMerges, string(key))
	}
	if err := tb.batch.Delete(key); err != nil {
		return err
	}
	tb.recordVecDelete(key)
	tb.recordDocTouch(key)
	if tb.track {
		kCopy := append([]byte(nil), key...)
		tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpDelete, Key: kCopy})
	}
	return nil
}

func (tb *TrackedBatch) DeleteRange(start, end []byte) error {
	if len(tb.pendingMerges) > 0 {
		for k := range tb.pendingMerges {
			kb := []byte(k)
			if bytes.Compare(kb, start) >= 0 && (len(end) == 0 || bytes.Compare(kb, end) < 0) {
				delete(tb.pendingMerges, k)
			}
		}
	}
	if len(tb.pendingRollupMerges) > 0 {
		for k := range tb.pendingRollupMerges {
			kb := []byte(k)
			if bytes.Compare(kb, start) >= 0 && (len(end) == 0 || bytes.Compare(kb, end) < 0) {
				delete(tb.pendingRollupMerges, k)
			}
		}
	}
	if tb.engine != nil && tb.engine.vecCache != nil && !tb.vecClearAll && (len(start) == 0 || start[0] <= storage.NSVector) && (len(end) == 0 || end[0] >= storage.NSVector) {
		if colID, idxID, ok := parseExactVectorIndexRange(start, end); ok {
			tb.vecClearIndexes = append(tb.vecClearIndexes, [2]uint32{colID, idxID})
		} else if colID, ok := parseExactVectorCollectionRange(start, end); ok {
			tb.vecClearCols = append(tb.vecClearCols, colID)
		} else {
			tb.vecClearAll = true
		}
	}
	if tb.engine != nil && tb.engine.docCache != nil && !tb.docClearAll && (len(start) == 0 || start[0] <= storage.NSData) && (len(end) == 0 || end[0] >= storage.NSData) {
		if colID, ok := parseExactCollectionDataRange(start, end); ok {
			tb.docClearCols = append(tb.docClearCols, colID)
		} else {
			tb.docClearAll = true
		}
	}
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

// IsTracking reports whether this batch records physical & CDC operations to NSRepl.
func (tb *TrackedBatch) IsTracking() bool { return tb != nil && tb.track }

// RecordCDCMeta appends optional Change Stream metadata (insert vs update + field diff) to the ReplRecord
// without mutating Pebble's primary/index namespaces.
func (tb *TrackedBatch) RecordCDCMeta(docKey []byte, isUpdate bool, diff *UpdateDiff) {
	if tb == nil || !tb.track || len(docKey) == 0 {
		return
	}
	meta := CDCOpMeta{IsUpdate: isUpdate}
	if isUpdate && diff != nil {
		if len(diff.UpdatedFields) > 0 {
			meta.UpdatedFields = diff.UpdatedFields
		}
		if len(diff.RemovedFields) > 0 {
			meta.RemovedFields = diff.RemovedFields
		}
	}
	raw, err := bson.Marshal(meta)
	if err != nil {
		return
	}
	kCopy := append([]byte(nil), docKey...)
	tb.replOps = append(tb.replOps, ReplOp{Kind: ReplOpCDCMeta, Key: kCopy, Value: raw})
}
// AssignedLSN returns the durable replication LSN assigned when this batch committed (or engine LastLSN if non-tracked).
func (tb *TrackedBatch) AssignedLSN() uint64 { return tb.assignedLSN }

// CommittedLocally reports whether this batch was durably committed to local Pebble storage,
// even if a post-commit replication hook subsequently returned an error.
func (tb *TrackedBatch) CommittedLocally() bool { return tb != nil && tb.committedLocally }

// Commit commits the batch atomically with Pebble SyncDurable.
// When replication/PITR is enabled, LSN + PrevCRC32C assignment and durable Pebble commit are serialized
// so failed commits never advance lastLSN, corrupt PrevCRC32C, or leave LSN gaps.
func (tb *TrackedBatch) Commit(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := tb.flushPendingMerges(); err != nil {
		return err
	}
	estBytes := int64(tb.batch.EstimatedBytes())

	// Deadlock-free fail-closed synchronous replication quorum pre-check BEFORE acquiring ckptMu/replCommitMu
	// or assigning any LSN / writing any bytes to Pebble.
	if tb.track && len(tb.replOps) > 0 && !tb.skipFencing && !tb.engine.IsReplica() {
		tb.engine.replMu.Lock()
		preHook := tb.engine.onReplPreHook
		tb.engine.replMu.Unlock()
		if preHook != nil {
			if err := preHook(); err != nil {
				return err
			}
		}
	}

	tb.engine.ckptMu.RLock()
	if !tb.track || len(tb.replOps) == 0 {
		if !tb.skipFencing && !tb.engine.IsReplica() && tb.engine.IsFenced() {
			tb.engine.ckptMu.RUnlock()
			obs.Global.FencedRejections.Add(1)
			return ErrFencedPrimary
		}
		tb.engine.vecCache.BeginWrite()
		tb.invalidatePreCommitVecCache()
		tb.engine.docCache.BeginWrite()
		tb.invalidateDocCache()
		err := tb.batch.Commit(ctx, storage.SyncDurable)
		tb.invalidateDocCache()
		tb.engine.docCache.EndWrite()
		if err != nil {
			tb.invalidatePreCommitVecCache()
			tb.engine.vecCache.EndWrite()
			tb.engine.ckptMu.RUnlock()
			return err
		}
		tb.applyPostCommitVecCache()
		tb.engine.vecCache.EndWrite()
		curLSN := tb.engine.lastLSN.Load()
		tb.engine.ckptMu.RUnlock()
		tb.assignedLSN = curLSN
		tb.committedLocally = true
		tb.engine.addLiveWriteDelta(estBytes)
		return nil
	}

	tb.engine.replCommitMu.Lock()
	if !tb.skipFencing && !tb.engine.IsReplica() && tb.engine.IsFenced() {
		tb.engine.replCommitMu.Unlock()
		tb.engine.ckptMu.RUnlock()
		obs.Global.FencedRejections.Add(1)
		return ErrFencedPrimary
	}
	term := tb.engine.Term()
	nowNano := time.Now().UTC().UnixNano()
	tb.engine.replMu.Lock()
	lsn := tb.engine.assignedLSN + 1
	prevCRC := tb.engine.lastEncodedReplCRC
	tb.engine.replMu.Unlock()

	recBytes, crc := EncodeReplRecordWithCRC(ReplRecord{
		Term:          term,
		LSN:           lsn,
		TimestampNano: nowNano,
		PrevCRC32C:    prevCRC,
		Ops:           tb.replOps,
	})
	if err := tb.batch.Set(storage.EncodeReplKey(lsn), recBytes); err != nil {
		tb.engine.replCommitMu.Unlock()
		tb.engine.ckptMu.RUnlock()
		return err
	}
	var lsnBuf [8]byte
	binary.BigEndian.PutUint64(lsnBuf[:], lsn)
	if err := tb.batch.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:]); err != nil {
		tb.engine.replCommitMu.Unlock()
		tb.engine.ckptMu.RUnlock()
		return err
	}

	tb.engine.vecCache.BeginWrite()
	tb.invalidatePreCommitVecCache()
	tb.engine.docCache.BeginWrite()
	tb.invalidateDocCache()
	if err := tb.batch.CommitNoSyncWait(ctx); err != nil {
		tb.invalidateDocCache()
		tb.engine.docCache.EndWrite()
		tb.invalidatePreCommitVecCache()
		tb.engine.vecCache.EndWrite()
		tb.engine.replCommitMu.Unlock()
		tb.engine.ckptMu.RUnlock()
		return err
	}
	tb.applyPostCommitVecCache()
	tb.engine.vecCache.EndWrite()
	tb.invalidateDocCache()
	tb.engine.docCache.EndWrite()

	tb.engine.replMu.Lock()
	tb.engine.assignedLSN = lsn
	tb.engine.lastEncodedReplCRC = crc
	tb.engine.lastAppliedReplCRC = crc
	hook := tb.engine.onReplHook
	tb.engine.replMu.Unlock()

	// Release replCommitMu BEFORE waiting on WAL fdatasync so concurrent writes coalesce
	// inside Pebble's native WAL group-commit pipeline while holding ckptMu.RLock().
	tb.engine.replCommitMu.Unlock()

	if err := tb.batch.SyncWait(); err != nil {
		tb.engine.ckptMu.RUnlock()
		return err
	}
	tb.committedLocally = true
	for {
		cur := tb.engine.lastLSN.Load()
		if lsn <= cur || tb.engine.lastLSN.CompareAndSwap(cur, lsn) {
			break
		}
	}
	tb.assignedLSN = lsn
	tb.engine.addLiveWriteDelta(estBytes + int64(len(recBytes)) + 24)
	tb.engine.ckptMu.RUnlock()
	tb.engine.BroadcastWatchers()

	if hook != nil {
		if err := hook(lsn, recBytes); err != nil {
			slog.Warn("Replication commit hook returned error (commit already durable locally)", "lsn", lsn, "error", err)
			return err
		}
	}
	return nil
}

func (tb *TrackedBatch) Close() error {
	return tb.batch.Close()
}

// ApplyReplRecord applies a received ReplRecord on a live replica, strictly enforcing timeline Term
// and PrevCRC32C chain continuity (returning ErrReplDivergence to trigger clean snapshot resync on mismatch).
func (e *Engine) ApplyReplRecord(ctx context.Context, raw []byte) (ReplRecord, error) {
	recs, err := e.applyReplRecordsInternal(ctx, [][]byte{raw}, false)
	if err != nil {
		return ReplRecord{}, err
	}
	return recs[0], nil
}

// ApplyReplRecordsBatch atomically validates and applies a contiguous slice of ReplRecords on a live replica,
// coalescing point mutations (Set/Merge/Delete) into a single SyncDurable Pebble commit while splitting on
// ReplOpDeleteRange boundaries so semantics match sequential record application exactly.
func (e *Engine) ApplyReplRecordsBatch(ctx context.Context, rawRecords [][]byte) ([]ReplRecord, error) {
	return e.applyReplRecordsInternal(ctx, rawRecords, false)
}

// ApplyReplRecordPITR applies an archived ReplRecord during PITR WAL replay, allowing monotonic Term advancement
// across historical failovers while still enforcing PrevCRC32C chain integrity.
func (e *Engine) ApplyReplRecordPITR(ctx context.Context, raw []byte) (ReplRecord, error) {
	recs, err := e.applyReplRecordsInternal(ctx, [][]byte{raw}, true)
	if err != nil {
		return ReplRecord{}, err
	}
	return recs[0], nil
}

func replRecordHasDeleteRange(rec ReplRecord) bool {
	for _, op := range rec.Ops {
		if op.Kind == ReplOpDeleteRange {
			return true
		}
	}
	return false
}

func (e *Engine) applyReplRecordsInternal(ctx context.Context, rawRecords [][]byte, allowTermAdvance bool) ([]ReplRecord, error) {
	if len(rawRecords) == 0 {
		return nil, nil
	}
	recs := make([]ReplRecord, len(rawRecords))
	for i, raw := range rawRecords {
		rec, err := DecodeReplRecord(raw)
		if err != nil {
			return nil, err
		}
		recs[i] = rec
	}

	e.ckptMu.RLock()
	defer e.ckptMu.RUnlock()
	e.replCommitMu.Lock()
	defer e.replCommitMu.Unlock()

	s, err := e.Storage()
	if err != nil {
		return nil, err
	}

	simTerm := e.Term()
	e.replMu.Lock()
	expectedLSN := e.lastLSN.Load()
	expectedCRC := e.lastAppliedReplCRC
	e.replMu.Unlock()

	// Validate every record in the batch up front before mutating storage or Term.
	for _, rec := range recs {
		if rec.Term > 0 {
			if rec.Term < simTerm {
				return nil, fmt.Errorf("%w: record term %d < local term %d (LSN %d)", ErrReplDivergence, rec.Term, simTerm, rec.LSN)
			}
			if rec.Term > simTerm {
				if !allowTermAdvance {
					return nil, fmt.Errorf("%w: record term %d > replica local term %d without base snapshot resync", ErrReplDivergence, rec.Term, simTerm)
				}
				simTerm = rec.Term
			}
		}
		// Strict idempotency guard (Mandatory Refinement #2): because ReplOpMerge (+1/-1) is non-idempotent if applied twice,
		// strictly reject any record with rec.LSN <= expectedLSN (and MetaRepl/last_lsn commits in the exact same atomic batch below!).
		if rec.LSN <= expectedLSN {
			return nil, fmt.Errorf("%w: duplicate or already-applied replication LSN %d (current lastLSN %d)", ErrReplDivergence, rec.LSN, expectedLSN)
		}
		if rec.LSN != expectedLSN+1 {
			return nil, fmt.Errorf("%w: non-contiguous replication LSN %d (expected %d)", ErrReplDivergence, rec.LSN, expectedLSN+1)
		}
		if expectedCRC != 0 && rec.PrevCRC32C != 0 && rec.PrevCRC32C != expectedCRC {
			return nil, fmt.Errorf("%w: PrevCRC32C mismatch at LSN %d (expected 0x%08x, got 0x%08x)", ErrReplDivergence, rec.LSN, expectedCRC, rec.PrevCRC32C)
		}
		expectedLSN = rec.LSN
		expectedCRC = rec.CRC32C
	}

	commitChunk := func(startIdx, endIdx int) error {
		firstRec := recs[startIdx]
		lastRec := recs[endIdx-1]
		if allowTermAdvance && firstRec.Term > e.Term() {
			if err := s.UpdateTerm(firstRec.Term); err != nil {
				return err
			}
		}

		b := s.NewBatch(false)
		defer b.Close()

		var touchedVecKeys [][]byte
		var clearVecCols []uint32
		var clearVecIndexes [][2]uint32
		clearVecAll := false
		var touchedDocKeys [][]byte
		var clearDocCols []uint32
		clearDocAll := false
		for i := startIdx; i < endIdx; i++ {
			for _, op := range recs[i].Ops {
				switch op.Kind {
				case ReplOpSet:
					if len(op.Key) >= 10 && op.Key[0] == storage.NSVector {
						touchedVecKeys = append(touchedVecKeys, op.Key)
					} else if e.docCache != nil && len(op.Key) >= 6 && op.Key[0] == storage.NSData {
						touchedDocKeys = append(touchedDocKeys, op.Key)
					}
					if err := b.Set(op.Key, op.Value); err != nil {
						return err
					}
				case ReplOpMerge:
					if err := b.Merge(op.Key, op.Value); err != nil {
						return err
					}
				case ReplOpDelete:
					if len(op.Key) >= 10 && op.Key[0] == storage.NSVector {
						touchedVecKeys = append(touchedVecKeys, op.Key)
					} else if e.docCache != nil && len(op.Key) >= 6 && op.Key[0] == storage.NSData {
						touchedDocKeys = append(touchedDocKeys, op.Key)
					}
					if err := b.Delete(op.Key); err != nil {
						return err
					}
				case ReplOpDeleteRange:
					if e.vecCache != nil && !clearVecAll && (len(op.Key) == 0 || op.Key[0] <= storage.NSVector) && (len(op.Value) == 0 || op.Value[0] >= storage.NSVector) {
						if colID, idxID, ok := parseExactVectorIndexRange(op.Key, op.Value); ok {
							clearVecIndexes = append(clearVecIndexes, [2]uint32{colID, idxID})
						} else if colID, ok := parseExactVectorCollectionRange(op.Key, op.Value); ok {
							clearVecCols = append(clearVecCols, colID)
						} else {
							clearVecAll = true
						}
					}
					if e.docCache != nil && !clearDocAll && (len(op.Key) == 0 || op.Key[0] <= storage.NSData) && (len(op.Value) == 0 || op.Value[0] >= storage.NSData) {
						if colID, ok := parseExactCollectionDataRange(op.Key, op.Value); ok {
							clearDocCols = append(clearDocCols, colID)
						} else {
							clearDocAll = true
						}
					}
					if err := b.DeleteRange(op.Key, op.Value); err != nil {
						return err
					}
				}
			}
		}

		invalidateReplVecCache := func() {
			if e.vecCache == nil {
				return
			}
			if clearVecAll {
				e.vecCache.Clear()
				return
			}
			for _, colID := range clearVecCols {
				e.vecCache.InvalidateCollection(colID)
			}
			for _, pair := range clearVecIndexes {
				e.vecCache.InvalidateIndex(pair[0], pair[1])
			}
			for _, vk := range touchedVecKeys {
				e.vecCache.DeleteKey(vk)
			}
		}
		invalidateReplDocCache := func() {
			if e.docCache == nil {
				return
			}
			if clearDocAll {
				e.docCache.Clear()
				return
			}
			for _, colID := range clearDocCols {
				e.docCache.InvalidateCollection(colID)
			}
			for _, dk := range touchedDocKeys {
				e.docCache.InvalidateKey(dk)
			}
		}
		e.vecCache.BeginWrite()
		invalidateReplVecCache()
		e.docCache.BeginWrite()
		invalidateReplDocCache()
		// Persist a bounded hot window of ReplRecords in NSRepl (0x05) on live replicas so that if this replica is
		// promoted to a new Term primary, Change Stream consumers resuming from pre-failover Term N-1 resume_tokens
		// and sibling replicas catching up incrementally find contiguous WAL records without data loss or gaps.
		if !allowTermAdvance && e.replEnabled.Load() {
			for i := startIdx; i < endIdx; i++ {
				if err := b.Set(storage.EncodeReplKey(recs[i].LSN), rawRecords[i]); err != nil {
					invalidateReplDocCache()
					e.docCache.EndWrite()
					invalidateReplVecCache()
					e.vecCache.EndWrite()
					return err
				}
			}
			const replicaHotWindowRecords uint64 = 4096
			if !e.replicaWALArchive.Load() && lastRec.LSN > replicaHotWindowRecords && (lastRec.LSN/128 > firstRec.LSN/128 || lastRec.LSN%128 == 0) {
				pruneEnd := lastRec.LSN - replicaHotWindowRecords
				if err := b.DeleteRange(storage.EncodeReplKey(1), storage.EncodeReplKey(pruneEnd+1)); err != nil {
					invalidateReplDocCache()
					e.docCache.EndWrite()
					invalidateReplVecCache()
					e.vecCache.EndWrite()
					return err
				}
			}
		}
		var lsnBuf [8]byte
		binary.BigEndian.PutUint64(lsnBuf[:], lastRec.LSN)
		if err := b.Set(storage.EncodeMetaKey(storage.MetaRepl, []byte("last_lsn")), lsnBuf[:]); err != nil {
			invalidateReplDocCache()
			e.docCache.EndWrite()
			invalidateReplVecCache()
			e.vecCache.EndWrite()
			return err
		}
		if err := b.Commit(ctx, storage.SyncDurable); err != nil {
			invalidateReplDocCache()
			e.docCache.EndWrite()
			invalidateReplVecCache()
			e.vecCache.EndWrite()
			return err
		}
		// Advance nextSeq strictly BEFORE releasing vecCache/docCache write barriers so any snapshot
		// opened before this commit (readSeq <= old nextSeq) cannot poison vecPageCache with stale bytes,
		// including after demotion or ResetLSNToBase where nextSeq may already exceed lastRec.LSN.
		for {
			cur := e.nextSeq.Load()
			target := cur + 1
			if lastRec.LSN+1 > target {
				target = lastRec.LSN + 1
			}
			if e.nextSeq.CompareAndSwap(cur, target) {
				break
			}
		}
		e.replMu.Lock()
		e.lastLSN.Store(lastRec.LSN)
		e.assignedLSN = lastRec.LSN
		e.lastAppliedReplCRC = lastRec.CRC32C
		e.lastEncodedReplCRC = lastRec.CRC32C
		e.replMu.Unlock()
		invalidateReplDocCache()
		e.docCache.EndWrite()
		invalidateReplVecCache()
		e.vecCache.EndWrite()
		return nil
	}

	curTerm := e.Term()
	chunkStart := 0
	for i := 0; i < len(recs); i++ {
		mustIsolate := replRecordHasDeleteRange(recs[i]) || (allowTermAdvance && recs[i].Term > curTerm)
		if mustIsolate {
			if i > chunkStart {
				if err := commitChunk(chunkStart, i); err != nil {
					return nil, err
				}
			}
			if err := commitChunk(i, i+1); err != nil {
				return nil, err
			}
			curTerm = recs[i].Term
			chunkStart = i + 1
		}
	}
	if chunkStart < len(recs) {
		if err := commitChunk(chunkStart, len(recs)); err != nil {
			return nil, err
		}
	}
	e.BroadcastWatchers()
	return recs, nil
}
