package storage

import (
	"context"
	"errors"
	"time"
)

// Namespace tags partitioning the single ordered Pebble keyspace.
const (
	NSData    byte = 0x01 // [0x01][colID 4B BE][docID] -> RecordEnvelope (22B header + CRC32C + RawBSON)
	NSIndex   byte = 0x02 // [0x02][colID 4B BE][idxID 4B BE][tuple...][docID?] -> []byte / UniqueVal / CoveringVal
	NSIndexCI byte = 0x03 // [0x03][colID 4B BE][idxID 4B BE][0x02][foldedStr][0x00][docID] -> []byte{}
	NSMeta     byte = 0x04 // [0x04][subTag 1B][key...] -> Catalog / Stats / Sequences / EngineMeta / ReplState
	NSRepl     byte = 0x05 // [0x05][LSN 8B BE] -> ReplRecord (atomic replication/PITR staging)
	NSFullText byte = 0x06 // [0x06][colID 4B BE][idxID 4B BE]['p'|'s']... -> BM25 postings & Merge stats
	NSVector   byte = 0x07 // [0x07][colID 4B BE][idxID 4B BE]['m'|'d'|'i'|'q'|'r'|'g']... -> Pebble-paged HNSW graph
	NSRollup   byte = 0x08 // [0x08][colID 4B BE][rollupID 4B BE]['r'][encodedGroupTuple] | ['b'][docID] -> Merge lanes / backfill markers
)

// Metadata sub-tags under NSMeta (0x04).
const (
	MetaCatalog  byte = 'c' // [0x04]['c'][colName] -> CollectionMeta BSON
	MetaStats    byte = 's' // [0x04]['s'][colID 4B BE][idxID 4B BE] -> IndexStats BSON
	MetaSequence byte = 'q' // [0x04]['q'][seqName] -> uint32/uint64 BE
	MetaEngine   byte = 'm' // [0x04]['m']["engine_meta"] -> EngineMeta BSON
	MetaRepl     byte = 'r' // [0x04]['r'][key] -> last_lsn / repl_state
)

// Sentinel errors returned by StorageEngine implementations.
var (
	ErrNotFound           = errors.New("storage: key not found")
	ErrEngineClosed       = errors.New("storage: engine is closed")
	ErrDiskFull      = errors.New("storage: free disk space below configured safety watermark")
	ErrCorruptedData = errors.New("storage: checksum verification failed (corrupted record)")
)

// SyncMode controls durability guarantees on batch commits.
type SyncMode uint8

const (
	// SyncDurable forces a physical WAL fsync before returning ACK to the caller.
	SyncDurable SyncMode = iota
	// SyncNoSync defers fsync to background flushing (reserved strictly for explicit tests/ephemeral scratch).
	SyncNoSync
)

// IterOptions configures bounded ordered iteration over the keyspace.
type IterOptions struct {
	LowerBound      []byte // Inclusive lower bound
	UpperBound      []byte // Exclusive upper bound
	UsePrefixFilter bool   // Enables Prefix Bloom Filter on SeekPrefixGE
}

// Iterator provides ordered forward and backward traversal over a key range.
type Iterator interface {
	First() bool
	Last() bool
	SeekGE(key []byte) bool
	SeekPrefixGE(key []byte) bool
	SeekLT(key []byte) bool
	Next() bool
	Prev() bool
	Valid() bool
	Key() []byte
	Value() []byte
	Error() error
	Close() error
}

// Snapshot provides an isolated, non-blocking point-in-time read view.
type Snapshot interface {
	Get(ctx context.Context, key []byte) ([]byte, bool, error)
	// View invokes fn directly on Pebble's block-cache/memtable value slice without heap-allocating a copy.
	// The slice passed to fn is valid strictly for the duration of fn and MUST NOT be mutated or retained.
	View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error)
	NewIter(ctx context.Context, opts IterOptions) (Iterator, error)
	Close() error
}

// WriteBatch groups multiple mutations into a single atomic, durable commit.
type WriteBatch interface {
	Set(key, value []byte) error
	Merge(key, value []byte) error
	Delete(key []byte) error
	DeleteRange(start, end []byte) error
	// Get reads uncommitted writes inside an indexed batch (or underlying DB if not in batch).
	Get(key []byte) ([]byte, bool, error)
	Count() int
	EstimatedBytes() int
	Commit(ctx context.Context, sync SyncMode) error
	// CommitNoSyncWait publishes a durable WAL write to the memtable without waiting for fsync;
	// callers MUST invoke SyncWait (or Close) before exposing durability or reusing buffers.
	CommitNoSyncWait(ctx context.Context) error
	// SyncWait blocks until the WAL fsync queued by CommitNoSyncWait completes durably.
	SyncWait() error
	Close() error
}

// CheckpointResult summarizes an ephemeral consistent checkpoint created by StorageEngine.Checkpoint.
type CheckpointResult struct {
	DirPath   string
	FileCount int
	SizeBytes int64
	CreatedAt time.Time
}

// EngineStats exposes runtime operational telemetry for metrics and health endpoints.
type EngineStats struct {
	DiskBytes           int64
	MemTableBytes       uint64
	CacheSizeBytes      int64
	CacheMaxBytes       int64
	CacheHits           int64
	CacheMisses         int64
	CacheHitRatio       float64
	L0Files             int64
	CompactionsActive   int64
	CompactionsTotal    int64
	WriteStallCount     int64
	ReadAmp             int
	FreeDiskBytes       uint64
	MinFreeDiskBytes    uint64
	DiskSpaceConstrained bool
}

// EngineMetadata is persisted in data/system_metadata.json (v2/v2.1 format).
type EngineMetadata struct {
	FormatVersion   int       `json:"format_version"`
	Engine          string    `json:"engine"`
	ClusterID       string    `json:"cluster_id"`
	Term            uint64    `json:"term,omitempty"`
	ParentClusterID string    `json:"parent_cluster_id,omitempty"`
	BranchLSN       uint64    `json:"branch_lsn,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// BranchReinitSpec is an optional JSON marker placed at DataDir/.reinit_branch after cloning a filesystem snapshot.
type BranchReinitSpec struct {
	NewClusterID    string `json:"new_cluster_id,omitempty"`
	ParentClusterID string `json:"parent_cluster_id,omitempty"`
	BranchLSN       uint64 `json:"branch_lsn,omitempty"`
}

// StorageEngine decouples LunaDB's store, MVCC, indexing, and query layers from the underlying LSM engine.
type StorageEngine interface {
	DataDir() string
	ClusterID() string
	Metadata() EngineMetadata
	UpdateTerm(newTerm uint64) error
	Get(ctx context.Context, key []byte) ([]byte, bool, error)
	View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error)
	NewSnapshot(ctx context.Context) (Snapshot, error)
	NewBatch(indexed bool) WriteBatch
	NewIter(ctx context.Context, opts IterOptions) (Iterator, error)
	Checkpoint(ctx context.Context, destDir string) (*CheckpointResult, error)
	CompactRange(ctx context.Context, start, end []byte) error
	EstimateDiskUsage(ctx context.Context, start, end []byte) (uint64, error)
	Flush(ctx context.Context) error
	CheckDiskSpace() error
	Stats() EngineStats
	Close() error
}
