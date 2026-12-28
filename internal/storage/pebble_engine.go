package storage

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
)

// AtomicWriteFile writes data to a temporary file in the same directory, fsyncs the file,
// atomically renames it into path, and fsyncs the parent directory.
func AtomicWriteFile(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	if err := SyncParentDir(path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// PebbleOptions configures the v2 Pebble storage engine.
type PebbleOptions struct {
	DataDir           string
	CacheSizeBytes    int64
	MemTableSizeBytes uint64
	MaxOpenFiles      int
	MinFreeDiskBytes  uint64
	MemoryProfile     string
	ReadOnly          bool
}

var (
	activeMemoryProfileMu sync.RWMutex
	activeMemoryProfile   = "balanced"
)

// NormalizeMemoryProfile canonicalizes a LUNADB_MEMORY_PROFILE string strictly to "low", "balanced", or "high".
func NormalizeMemoryProfile(profile string) string {
	switch strings.ToLower(strings.TrimSpace(profile)) {
	case "low":
		return "low"
	case "high":
		return "high"
	default:
		return "balanced"
	}
}

// IsLowMemoryProfile reports whether profile corresponds to constrained "low" containers.
func IsLowMemoryProfile(profile string) bool {
	return NormalizeMemoryProfile(profile) == "low"
}

// SetActiveMemoryProfile records the active process memory profile for profile-aware archival helpers.
func SetActiveMemoryProfile(profile string) {
	norm := NormalizeMemoryProfile(profile)
	activeMemoryProfileMu.Lock()
	activeMemoryProfile = norm
	activeMemoryProfileMu.Unlock()
}

// ActiveMemoryProfile returns the current process memory profile.
func ActiveMemoryProfile() string {
	activeMemoryProfileMu.RLock()
	p := activeMemoryProfile
	activeMemoryProfileMu.RUnlock()
	return p
}

// ComputeCompactionConcurrency computes (min, max) Pebble background compaction workers bounded by
// effCPUs (runtime.GOMAXPROCS(0)) and LUNADB_MEMORY_PROFILE to prevent CFS CPU throttling on small cgroups.
func ComputeCompactionConcurrency(profile string, effCPUs int) (int, int) {
	if effCPUs < 1 {
		effCPUs = 1
	}
	switch NormalizeMemoryProfile(profile) {
	case "low":
		return 1, 1
	case "balanced":
		maxC := min(2, effCPUs)
		if maxC < 1 {
			maxC = 1
		}
		return 1, maxC
	default: // "high"
		maxC := min(2, effCPUs)
		if maxC < 1 {
			maxC = 1
		}
		return 1, maxC
	}
}

// ComputeParallelScanWorkers bounds parallel query/aggregation/scan workers to effCPUs and profile.
// In "low" profile it strictly returns 1 to avoid CFS throttling on 0.25 vCPU containers.
func ComputeParallelScanWorkers(profile string, effCPUs int) int {
	if effCPUs < 1 {
		effCPUs = 1
	}
	switch NormalizeMemoryProfile(profile) {
	case "low":
		return 1
	case "balanced":
		return min(4, effCPUs)
	default:
		return min(16, effCPUs)
	}
}

// ComputeAnalyticalConcurrency bounds concurrent heavy analytical queries (GROUP BY / Hash Join)
// strictly to min(profileCap, max(1, effCPUs)) so OLTP traffic retains CPU headroom:
//   - "low" (Free 0.25 vCPU):       1
//   - "balanced" (Pro 1.0 vCPU):    min(2, effCPUs) -> 1
//   - "high" (Business 2.0 vCPU):   min(4, effCPUs) -> 2
func ComputeAnalyticalConcurrency(memoryProfile string, effCPUs int) int {
	if effCPUs < 1 {
		effCPUs = 1
	}
	switch NormalizeMemoryProfile(memoryProfile) {
	case "low":
		return 1
	case "balanced":
		return min(2, effCPUs)
	default: // "high"
		return min(4, effCPUs)
	}
}

// ZstdEncoderOptions returns strictly memory-bounded zstd encoder options.
// PITR WAL archiving and "low" containers always use concurrency=1, lower-mem mode, and 1 MiB window
// so compression cannot spike heap into cgroup OOMKill.
func ZstdEncoderOptions(profile string, isPITR bool) []zstd.EOption {
	if isPITR || IsLowMemoryProfile(profile) {
		return []zstd.EOption{
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderConcurrency(1),
			zstd.WithLowerEncoderMem(true),
			zstd.WithWindowSize(1 << 20),
		}
	}
	conc := min(2, max(1, runtime.GOMAXPROCS(0)))
	return []zstd.EOption{
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(conc),
		zstd.WithLowerEncoderMem(true),
		zstd.WithWindowSize(2 << 20),
	}
}

// ZstdDecoderOptions returns memory-bounded zstd decoder options (concurrency=1, lowmem=true).
func ZstdDecoderOptions() []zstd.DOption {
	return []zstd.DOption{
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
	}
}

// DefaultPebbleOptions returns production defaults matching v2_architecture_blueprint.md.
func DefaultPebbleOptions(dataDir string) PebbleOptions {
	return PebbleOptions{
		DataDir:           dataDir,
		CacheSizeBytes:    256 << 20, // 256 MB Clock-Pro block cache
		MemTableSizeBytes: 64 << 20,  // 64 MB memtable
		MaxOpenFiles:      1000,
		MinFreeDiskBytes:  512 << 20, // 512 MB anti-ENOSPC safety watermark
	}
}

type pebbleEngine struct {
	mu               sync.RWMutex
	db               *pebble.DB
	cache            *pebble.Cache
	dataDir          string
	pebbleDir        string
	metaMu           sync.RWMutex
	meta             EngineMetadata
	minFreeDiskBytes uint64
	closed           atomic.Bool

	// Cached disk-space watermark check to avoid calling statfs on every tiny write while bounding burst drift to <= 256 KiB.
	diskCheckMu         sync.Mutex
	lastDiskCheck       time.Time
	lastFreeBytes       uint64
	diskConstrained     atomic.Bool
	writeOpsCounter     atomic.Uint64
	bytesSinceDiskCheck atomic.Uint64
}

// OpenPebble opens or creates a v2 Pebble storage engine in opts.DataDir.
// Detects incompatible legacy v1 bbolt directories and returns ErrIncompatibleFormat without touching them.
func OpenPebble(opts PebbleOptions) (StorageEngine, error) {
	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, errors.New("storage: DataDir cannot be empty")
	}
	if opts.CacheSizeBytes <= 0 {
		opts.CacheSizeBytes = 256 << 20
	}
	if opts.MemTableSizeBytes == 0 {
		opts.MemTableSizeBytes = 64 << 20
	}
	if opts.MaxOpenFiles <= 0 {
		opts.MaxOpenFiles = 1000
	}

	if err := os.MkdirAll(opts.DataDir, 0750); err != nil {
		return nil, fmt.Errorf("storage: failed to create data dir '%s': %w", opts.DataDir, err)
	}

	metaPath := filepath.Join(opts.DataDir, "system_metadata.json")
	pebbleDir := filepath.Join(opts.DataDir, "pebble")
	var meta EngineMetadata

	if metaBytes, err := os.ReadFile(metaPath); err == nil {
		if err := json.Unmarshal(metaBytes, &meta); err != nil {
			return nil, fmt.Errorf("storage: corrupted system_metadata.json: %w", err)
		}
		if meta.FormatVersion < 2 || meta.Engine != "pebble" {
			return nil, fmt.Errorf(
				"storage: unsupported format_version=%d engine=%q in '%s'",
				meta.FormatVersion, meta.Engine, metaPath,
			)
		}
		if meta.ClusterID == "" {
			meta.ClusterID = uuid.New().String()
		}
		if meta.Term < 1 {
			return nil, fmt.Errorf("storage: invalid timeline term %d in '%s' (must be >= 1)", meta.Term, metaPath)
		}
	} else if os.IsNotExist(err) {
		meta = EngineMetadata{
			FormatVersion: 2,
			Engine:        "pebble",
			ClusterID:     uuid.New().String(),
			Term:          1,
			CreatedAt:     time.Now().UTC(),
		}
		if !opts.ReadOnly {
			metaBytes, mErr := json.MarshalIndent(meta, "", "  ")
			if mErr != nil {
				return nil, mErr
			}
			if wErr := AtomicWriteFile(metaPath, metaBytes, 0640); wErr != nil {
				return nil, fmt.Errorf("storage: failed to write system_metadata.json: %w", wErr)
			}
		}
	} else {
		return nil, fmt.Errorf("storage: failed to read system_metadata.json: %w", err)
	}

	// Clean up any orphan ephemeral checkpoint directories (DataDir/tmp/ckpt_*) left by an abrupt crash.
	if !opts.ReadOnly {
		if orphanCkpts, _ := filepath.Glob(filepath.Join(opts.DataDir, "tmp", "ckpt_*")); len(orphanCkpts) > 0 {
			for _, p := range orphanCkpts {
				_ = os.RemoveAll(p)
			}
		}
	}

	if err := os.MkdirAll(pebbleDir, 0750); err != nil {
		return nil, fmt.Errorf("storage: failed to create pebble dir: %w", err)
	}

	SetActiveMemoryProfile(opts.MemoryProfile)
	normProfile := NormalizeMemoryProfile(opts.MemoryProfile)
	cache := pebble.NewCache(opts.CacheSizeBytes)
	minCompactions, maxCompactions := ComputeCompactionConcurrency(normProfile, runtime.GOMAXPROCS(0))
	bytesPerSync := 2 << 20
	if normProfile == "low" {
		bytesPerSync = 1 << 20
	}
	pOpts := &pebble.Options{
		Cache:                       cache,
		Comparer:                    NewLunaDBComparer(),
		Merger:                      NewLunaDBMerger(),
		MemTableSize:                opts.MemTableSizeBytes,
		MemTableStopWritesThreshold: 4,
		L0CompactionThreshold:       4,
		L0CompactionFileThreshold:   64,
		L0StopWritesThreshold:       20,
		BytesPerSync:                bytesPerSync,
		WALBytesPerSync:             0,
		MaxOpenFiles:                opts.MaxOpenFiles,
		FormatMajorVersion:          pebble.FormatTableFormatV6,
		CompactionConcurrencyRange:  func() (int, int) { return minCompactions, maxCompactions },
		ReadOnly:                    opts.ReadOnly,
		Logger:                      pebbleSlogLogger{},
	}
	pOpts.Experimental.TombstoneDenseCompactionThreshold = 0.10
	pOpts.Experimental.ReadCompactionRate = 16 << 20
	pOpts.Experimental.EnableDeleteOnlyCompactionExcises = func() bool { return true }

	for i := range pOpts.Levels {
		pOpts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		pOpts.Levels[i].FilterType = pebble.TableFilter
		if i < 5 {
			pOpts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.SnappyCompression }
		} else {
			pOpts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.ZstdCompression }
		}
	}
	if normProfile == "balanced" || normProfile == "high" {
		pOpts.TargetFileSizes[0] = 4 << 20
	}

	db, err := pebble.Open(pebbleDir, pOpts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("storage: pebble.Open failed in '%s': %w", pebbleDir, err)
	}

	// Post-clone branch hygiene: if DataDir/.reinit_branch exists, atomically purge inherited replication WAL/state,
	// rotate cluster_id, record parent_cluster_id + branch_lsn, reset term=1, and remove the marker.
	reinitPath := filepath.Join(opts.DataDir, ".reinit_branch")
	if !opts.ReadOnly {
		if rawMarker, rErr := os.ReadFile(reinitPath); rErr == nil {
			var spec BranchReinitSpec
			trimmed := strings.TrimSpace(string(rawMarker))
			if trimmed != "" {
				if uErr := json.Unmarshal([]byte(trimmed), &spec); uErr != nil {
					_ = db.Close()
					cache.Unref()
					return nil, fmt.Errorf("storage: malformed .reinit_branch JSON: %w", uErr)
				}
			}
			parentID := strings.TrimSpace(spec.ParentClusterID)
			if parentID == "" {
				parentID = meta.ClusterID
			}
			newID := strings.TrimSpace(spec.NewClusterID)
			if newID == "" || newID == parentID {
				newID = uuid.New().String()
			}

			// Purge inherited NSRepl (0x05) and MetaRepl (0x04/'r') atomically with durable WAL sync.
			purgeBatch := db.NewBatch()
			replStart := []byte{NSRepl}
			replEnd := PrefixUpperBound(replStart)
			metaReplStart, metaReplEnd := MetaSubRange(MetaRepl)
			if dErr := purgeBatch.DeleteRange(replStart, replEnd, nil); dErr != nil {
				_ = purgeBatch.Close()
				_ = db.Close()
				cache.Unref()
				return nil, fmt.Errorf("storage: branch hygiene failed clearing NSRepl: %w", dErr)
			}
			if dErr := purgeBatch.DeleteRange(metaReplStart, metaReplEnd, nil); dErr != nil {
				_ = purgeBatch.Close()
				_ = db.Close()
				cache.Unref()
				return nil, fmt.Errorf("storage: branch hygiene failed clearing MetaRepl: %w", dErr)
			}
			if cErr := purgeBatch.Commit(pebble.Sync); cErr != nil {
				_ = purgeBatch.Close()
				_ = db.Close()
				cache.Unref()
				return nil, fmt.Errorf("storage: branch hygiene commit failed: %w", cErr)
			}
			_ = purgeBatch.Close()

			meta.ParentClusterID = parentID
			meta.ClusterID = newID
			meta.BranchLSN = spec.BranchLSN
			meta.Term = 1
			meta.CreatedAt = time.Now().UTC()

			metaBytes, mErr := json.MarshalIndent(meta, "", "  ")
			if mErr != nil {
				_ = db.Close()
				cache.Unref()
				return nil, mErr
			}
			if wErr := AtomicWriteFile(metaPath, metaBytes, 0640); wErr != nil {
				_ = db.Close()
				cache.Unref()
				return nil, fmt.Errorf("storage: branch hygiene failed updating system_metadata.json: %w", wErr)
			}
			if rmErr := os.Remove(reinitPath); rmErr != nil {
				_ = db.Close()
				cache.Unref()
				return nil, fmt.Errorf("storage: branch hygiene failed removing .reinit_branch: %w", rmErr)
			}
			_ = SyncDir(opts.DataDir)
			slog.Info("Branch clone hygiene (.reinit_branch) applied cleanly",
				"new_cluster_id", meta.ClusterID,
				"parent_cluster_id", meta.ParentClusterID,
				"branch_lsn", meta.BranchLSN,
			)
		}
	}

	_ = SyncDir(opts.DataDir)

	eng := &pebbleEngine{
		db:               db,
		cache:            cache,
		dataDir:          opts.DataDir,
		pebbleDir:        pebbleDir,
		meta:             meta,
		minFreeDiskBytes: opts.MinFreeDiskBytes,
	}
	eng.refreshDiskSpace(true)
	return eng, nil
}

type pebbleSlogLogger struct{}

func (pebbleSlogLogger) Infof(format string, args ...any) {
	slog.Debug(fmt.Sprintf("[pebble] "+format, args...))
}

func (pebbleSlogLogger) Errorf(format string, args ...any) {
	slog.Error(fmt.Sprintf("[pebble] "+format, args...))
}

func (pebbleSlogLogger) Fatalf(format string, args ...any) {
	slog.Error(fmt.Sprintf("[pebble FATAL] "+format, args...))
}

func (e *pebbleEngine) DataDir() string { return e.dataDir }

func (e *pebbleEngine) ClusterID() string {
	e.metaMu.RLock()
	id := e.meta.ClusterID
	e.metaMu.RUnlock()
	return id
}

func (e *pebbleEngine) Metadata() EngineMetadata {
	e.metaMu.RLock()
	m := e.meta
	e.metaMu.RUnlock()
	return m
}

func (e *pebbleEngine) UpdateTerm(newTerm uint64) error {
	if e.closed.Load() {
		return ErrEngineClosed
	}
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if newTerm < e.meta.Term {
		return fmt.Errorf("storage: cannot decrease term from %d to %d", e.meta.Term, newTerm)
	}
	updated := e.meta
	updated.Term = newTerm
	metaBytes, err := json.MarshalIndent(updated, "", "  ")
	if err != nil {
		return err
	}
	metaPath := filepath.Join(e.dataDir, "system_metadata.json")
	if err := AtomicWriteFile(metaPath, metaBytes, 0640); err != nil {
		return err
	}
	e.meta = updated
	return nil
}

func (e *pebbleEngine) refreshDiskSpace(force bool) uint64 {
	if e.minFreeDiskBytes == 0 {
		return math.MaxUint64
	}
	e.diskCheckMu.Lock()
	defer e.diskCheckMu.Unlock()
	if !force && time.Since(e.lastDiskCheck) < 250*time.Millisecond {
		return e.lastFreeBytes
	}
	free, err := FreeDiskBytes(e.dataDir)
	if err == nil {
		e.lastFreeBytes = free
		e.lastDiskCheck = time.Now()
		e.bytesSinceDiskCheck.Store(0)
		e.diskConstrained.Store(free < e.minFreeDiskBytes)
	}
	return e.lastFreeBytes
}

func (e *pebbleEngine) CheckDiskSpace() error {
	if e.closed.Load() {
		return ErrEngineClosed
	}
	if e.minFreeDiskBytes == 0 {
		return nil
	}
	if e.diskConstrained.Load() {
		// Re-check immediately in case admin freed disk space.
		free := e.refreshDiskSpace(true)
		if free < e.minFreeDiskBytes {
			return fmt.Errorf("%w: free=%d bytes < min=%d bytes", ErrDiskFull, free, e.minFreeDiskBytes)
		}
		return nil
	}
	forceBytes := e.bytesSinceDiskCheck.Load() >= 256*1024
	if forceBytes || e.writeOpsCounter.Add(1)&31 == 0 {
		free := e.refreshDiskSpace(forceBytes)
		if free < e.minFreeDiskBytes {
			return fmt.Errorf("%w: free=%d bytes < min=%d bytes", ErrDiskFull, free, e.minFreeDiskBytes)
		}
	}
	return nil
}

func (e *pebbleEngine) checkDiskSpaceForBatch(batchBytes int, hasGrowth bool) error {
	if e.closed.Load() {
		return ErrEngineClosed
	}
	if e.minFreeDiskBytes == 0 {
		return nil
	}
	if batchBytes > 0 {
		e.bytesSinceDiskCheck.Add(uint64(batchBytes))
	}
	if !hasGrowth {
		// Space-reclaiming Delete / DeleteRange batches are permitted inside the reserved minFreeDiskBytes cushion
		// as long as >= 64 KiB of emergency WAL headroom remains so operators can drop collections and compact.
		const emergencyReclaimFloor = 64 * 1024
		if e.diskConstrained.Load() {
			free := e.refreshDiskSpace(true)
			if free < emergencyReclaimFloor {
				return fmt.Errorf("%w: free=%d bytes < emergency_reclaim_floor=%d bytes", ErrDiskFull, free, emergencyReclaimFloor)
			}
		}
		return nil
	}
	return e.CheckDiskSpace()
}

func (e *pebbleEngine) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return nil, false, ErrEngineClosed
	}
	val, closer, err := e.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	out := make([]byte, len(val))
	copy(out, val)
	_ = closer.Close()
	return out, true, nil
}

func (e *pebbleEngine) View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return false, ErrEngineClosed
	}
	val, closer, err := e.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = closer.Close() }()
	return true, fn(val)
}

func (e *pebbleEngine) NewSnapshot(ctx context.Context) (Snapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return nil, ErrEngineClosed
	}
	return &pebbleSnapshot{snap: e.db.NewSnapshot()}, nil
}

func (e *pebbleEngine) NewBatch(indexed bool) WriteBatch {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return &pebbleBatch{engine: e}
	}
	var b *pebble.Batch
	if indexed {
		b = e.db.NewIndexedBatch()
	} else {
		b = e.db.NewBatch()
	}
	return &pebbleBatch{engine: e, batch: b, indexed: indexed}
}

func (e *pebbleEngine) NewIter(ctx context.Context, opts IterOptions) (Iterator, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return nil, ErrEngineClosed
	}
	it, err := e.db.NewIterWithContext(ctx, &pebble.IterOptions{
		LowerBound:   opts.LowerBound,
		UpperBound:   opts.UpperBound,
		UseL6Filters: opts.UsePrefixFilter,
	})
	if err != nil {
		return nil, err
	}
	return &pebbleIterator{it: it}, nil
}

func (e *pebbleEngine) Checkpoint(ctx context.Context, destDir string) (*CheckpointResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return nil, ErrEngineClosed
	}
	if err := e.db.Checkpoint(destDir, pebble.WithFlushedWAL()); err != nil {
		return nil, err
	}
	var fileCount int
	var totalBytes int64
	_ = filepath.WalkDir(destDir, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, sErr := d.Info(); sErr == nil {
			fileCount++
			totalBytes += info.Size()
		}
		return nil
	})
	return &CheckpointResult{
		DirPath:   destDir,
		FileCount: fileCount,
		SizeBytes: totalBytes,
		CreatedAt: time.Now().UTC(),
	}, nil
}

func (e *pebbleEngine) CompactRange(ctx context.Context, start, end []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return ErrEngineClosed
	}
	return e.db.Compact(ctx, start, end, true)
}

func (e *pebbleEngine) EstimateDiskUsage(ctx context.Context, start, end []byte) (uint64, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return 0, ErrEngineClosed
	}
	return e.db.EstimateDiskUsage(start, end)
}

func (e *pebbleEngine) Flush(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return ErrEngineClosed
	}
	return e.db.Flush()
}

func (e *pebbleEngine) Stats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed.Load() || e.db == nil {
		return EngineStats{}
	}
	m := e.db.Metrics()
	totalLookups := m.BlockCache.Hits + m.BlockCache.Misses
	hitRatio := 0.0
	if totalLookups > 0 {
		hitRatio = float64(m.BlockCache.Hits) / float64(totalLookups)
	}
	freeBytes := e.refreshDiskSpace(false)
	var cacheMax int64
	if e.cache != nil {
		cacheMax = e.cache.MaxSize()
	}
	return EngineStats{
		DiskBytes:            int64(m.DiskSpaceUsage()),
		MemTableBytes:        m.MemTable.Size,
		CacheSizeBytes:       m.BlockCache.Size,
		CacheMaxBytes:        cacheMax,
		CacheHits:            m.BlockCache.Hits,
		CacheMisses:          m.BlockCache.Misses,
		CacheHitRatio:        hitRatio,
		L0Files:              m.Levels[0].TablesCount,
		CompactionsActive:    m.Compact.NumInProgress,
		CompactionsTotal:     m.Compact.Count,
		WriteStallCount:      m.MemTable.Count,
		ReadAmp:              m.ReadAmp(),
		FreeDiskBytes:        freeBytes,
		MinFreeDiskBytes:     e.minFreeDiskBytes,
		DiskSpaceConstrained: e.diskConstrained.Load(),
	}
}

func (e *pebbleEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed.Swap(true) {
		return nil
	}
	var err error
	if e.db != nil {
		err = e.db.Close()
		e.db = nil
	}
	if e.cache != nil {
		e.cache.Unref()
		e.cache = nil
	}
	return err
}

// --- Snapshot wrapper ---

type pebbleSnapshot struct {
	snap   *pebble.Snapshot
	closed atomic.Bool
}

func (s *pebbleSnapshot) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if s.closed.Load() || s.snap == nil {
		return nil, false, ErrEngineClosed
	}
	val, closer, err := s.snap.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	out := make([]byte, len(val))
	copy(out, val)
	_ = closer.Close()
	return out, true, nil
}

func (s *pebbleSnapshot) View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	if s.closed.Load() || s.snap == nil {
		return false, ErrEngineClosed
	}
	val, closer, err := s.snap.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = closer.Close() }()
	return true, fn(val)
}

func (s *pebbleSnapshot) NewIter(ctx context.Context, opts IterOptions) (Iterator, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.closed.Load() || s.snap == nil {
		return nil, ErrEngineClosed
	}
	it, err := s.snap.NewIterWithContext(ctx, &pebble.IterOptions{
		LowerBound:   opts.LowerBound,
		UpperBound:   opts.UpperBound,
		UseL6Filters: opts.UsePrefixFilter,
	})
	if err != nil {
		return nil, err
	}
	return &pebbleIterator{it: it}, nil
}

func (s *pebbleSnapshot) Close() error {
	if s.closed.Swap(true) || s.snap == nil {
		return nil
	}
	return s.snap.Close()
}

// --- WriteBatch wrapper ---

type pebbleBatch struct {
	engine          *pebbleEngine
	batch           *pebble.Batch
	indexed         bool
	hasGrowth       bool
	pendingSyncWait bool
	closed          atomic.Bool
}

func isUserGrowthNamespace(key []byte) bool {
	if len(key) == 0 {
		return false
	}
	return key[0] != NSMeta && key[0] != NSRepl
}

func (b *pebbleBatch) Set(key, value []byte) error {
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	if isUserGrowthNamespace(key) {
		b.hasGrowth = true
	}
	return b.batch.Set(key, value, nil)
}

func (b *pebbleBatch) Merge(key, value []byte) error {
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	if isUserGrowthNamespace(key) {
		b.hasGrowth = true
	}
	return b.batch.Merge(key, value, nil)
}

// --- Associative int64 lane ValueMerger for BM25 Corpus & DocFreq stats (NSFullText 0x06 / 's') ---

type int64LaneValueMerger struct {
	lanes []int64
}

func (m *int64LaneValueMerger) apply(operand []byte) error {
	if len(operand) == 0 {
		return nil
	}
	if len(operand)%8 != 0 || len(operand) > 64 {
		return fmt.Errorf("lunadb.v2 merger: invalid int64 lane operand length %d", len(operand))
	}
	n := len(operand) / 8
	if len(m.lanes) < n {
		grown := make([]int64, n)
		copy(grown, m.lanes)
		m.lanes = grown
	}
	for i := 0; i < n; i++ {
		m.lanes[i] += int64(binary.LittleEndian.Uint64(operand[i*8 : (i+1)*8]))
	}
	return nil
}

func (m *int64LaneValueMerger) MergeNewer(value []byte) error { return m.apply(value) }
func (m *int64LaneValueMerger) MergeOlder(value []byte) error { return m.apply(value) }

func (m *int64LaneValueMerger) Finish(includesBase bool) ([]byte, io.Closer, error) {
	_ = includesBase
	if len(m.lanes) == 0 {
		return nil, nil, nil
	}
	out := make([]byte, len(m.lanes)*8)
	for i, v := range m.lanes {
		binary.LittleEndian.PutUint64(out[i*8:(i+1)*8], uint64(v))
	}
	return out, nil, nil
}

// --- Associative signed 128-bit micro-unit lane ValueMerger for NSRollup (0x08 / 'r') ---

type rollupLaneDelta struct {
	nonNull int64
	sumLo   uint64
	sumHi   int64
}

type rollupLaneValueMerger struct {
	count int64
	lanes []rollupLaneDelta
}

func (m *rollupLaneValueMerger) apply(operand []byte) error {
	if len(operand) == 0 {
		return nil
	}
	if len(operand) < 8 || (len(operand)-8)%24 != 0 || len(operand) > 8+32*24 {
		return fmt.Errorf("lunadb.v2 merger: invalid rollup int128 lane operand length %d", len(operand))
	}
	m.count += int64(binary.LittleEndian.Uint64(operand[0:8]))
	n := (len(operand) - 8) / 24
	if len(m.lanes) < n {
		grown := make([]rollupLaneDelta, n)
		copy(grown, m.lanes)
		m.lanes = grown
	}
	for i := 0; i < n; i++ {
		off := 8 + i*24
		nn := int64(binary.LittleEndian.Uint64(operand[off : off+8]))
		opLo := binary.LittleEndian.Uint64(operand[off+8 : off+16])
		opHi := int64(binary.LittleEndian.Uint64(operand[off+16 : off+24]))
		m.lanes[i].nonNull += nn
		lo, carry := bits.Add64(m.lanes[i].sumLo, opLo, 0)
		m.lanes[i].sumLo = lo
		m.lanes[i].sumHi += opHi + int64(carry)
	}
	return nil
}

func (m *rollupLaneValueMerger) MergeNewer(value []byte) error { return m.apply(value) }
func (m *rollupLaneValueMerger) MergeOlder(value []byte) error { return m.apply(value) }

func (m *rollupLaneValueMerger) Finish(includesBase bool) ([]byte, io.Closer, error) {
	_ = includesBase
	out := make([]byte, 8+len(m.lanes)*24)
	binary.LittleEndian.PutUint64(out[0:8], uint64(m.count))
	for i, l := range m.lanes {
		off := 8 + i*24
		binary.LittleEndian.PutUint64(out[off:off+8], uint64(l.nonNull))
		binary.LittleEndian.PutUint64(out[off+8:off+16], l.sumLo)
		binary.LittleEndian.PutUint64(out[off+16:off+24], uint64(l.sumHi))
	}
	return out, nil, nil
}

// NewLunaDBMerger constructs the associative Pebble Merger preserving DefaultMerger SSTable compatibility
// while atomically summing NSFullText (0x06/'s') int64 stats and NSRollup (0x08/'r') int128 micro-unit lanes.
func NewLunaDBMerger() *pebble.Merger {
	def := pebble.DefaultMerger
	return &pebble.Merger{
		Name: def.Name,
		Merge: func(key, value []byte) (pebble.ValueMerger, error) {
			if len(key) >= 10 && key[0] == NSFullText && key[9] == 's' {
				vm := &int64LaneValueMerger{}
				if err := vm.apply(value); err != nil {
					return nil, err
				}
				return vm, nil
			}
			if len(key) >= 10 && key[0] == NSRollup && key[9] == 'r' {
				vm := &rollupLaneValueMerger{}
				if err := vm.apply(value); err != nil {
					return nil, err
				}
				return vm, nil
			}
			return def.Merge(key, value)
		},
	}
}

func (b *pebbleBatch) Delete(key []byte) error {
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	return b.batch.Delete(key, nil)
}

func (b *pebbleBatch) DeleteRange(start, end []byte) error {
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	return b.batch.DeleteRange(start, end, nil)
}

func (b *pebbleBatch) Get(key []byte) ([]byte, bool, error) {
	if b.batch == nil || b.closed.Load() {
		return nil, false, ErrEngineClosed
	}
	if !b.indexed {
		return b.engine.Get(context.Background(), key)
	}
	val, closer, err := b.batch.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	out := make([]byte, len(val))
	copy(out, val)
	_ = closer.Close()
	return out, true, nil
}

func (b *pebbleBatch) Count() int {
	if b.batch == nil {
		return 0
	}
	return int(b.batch.Count())
}

func (b *pebbleBatch) EstimatedBytes() int {
	if b.batch == nil {
		return 0
	}
	return b.batch.Len()
}

func (b *pebbleBatch) Commit(ctx context.Context, sync SyncMode) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	if err := b.engine.checkDiskSpaceForBatch(b.batch.Len(), b.hasGrowth); err != nil {
		return err
	}
	wo := pebble.Sync
	if sync == SyncNoSync {
		wo = pebble.NoSync
	}
	if err := b.batch.Commit(wo); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no space left on device") {
			b.engine.diskConstrained.Store(true)
			return fmt.Errorf("%w: %v", ErrDiskFull, err)
		}
		return err
	}
	return nil
}

func (b *pebbleBatch) CommitNoSyncWait(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if b.batch == nil || b.closed.Load() {
		return ErrEngineClosed
	}
	if err := b.engine.checkDiskSpaceForBatch(b.batch.Len(), b.hasGrowth); err != nil {
		return err
	}
	b.engine.mu.RLock()
	defer b.engine.mu.RUnlock()
	if b.engine.closed.Load() || b.engine.db == nil {
		return ErrEngineClosed
	}
	if err := b.engine.db.ApplyNoSyncWait(b.batch, pebble.Sync); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no space left on device") {
			b.engine.diskConstrained.Store(true)
			return fmt.Errorf("%w: %v", ErrDiskFull, err)
		}
		return err
	}
	b.pendingSyncWait = true
	return nil
}

func (b *pebbleBatch) SyncWait() error {
	if !b.pendingSyncWait {
		return nil
	}
	b.pendingSyncWait = false
	if b.batch == nil {
		return nil
	}
	if err := b.batch.SyncWait(); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no space left on device") {
			b.engine.diskConstrained.Store(true)
			return fmt.Errorf("%w: %v", ErrDiskFull, err)
		}
		return err
	}
	return nil
}

func (b *pebbleBatch) Close() error {
	if b.closed.Swap(true) || b.batch == nil {
		return nil
	}
	if b.pendingSyncWait {
		b.pendingSyncWait = false
		_ = b.batch.SyncWait()
	}
	return b.batch.Close()
}

// --- Iterator wrapper ---

type pebbleIterator struct {
	it *pebble.Iterator
}

func (p *pebbleIterator) First() bool                    { return p.it.First() }
func (p *pebbleIterator) Last() bool                     { return p.it.Last() }
func (p *pebbleIterator) SeekGE(key []byte) bool         { return p.it.SeekGE(key) }
func (p *pebbleIterator) SeekPrefixGE(key []byte) bool   { return p.it.SeekPrefixGE(key) }
func (p *pebbleIterator) SeekLT(key []byte) bool         { return p.it.SeekLT(key) }
func (p *pebbleIterator) Next() bool                     { return p.it.Next() }
func (p *pebbleIterator) Prev() bool                     { return p.it.Prev() }
func (p *pebbleIterator) Valid() bool                    { return p.it.Valid() }
func (p *pebbleIterator) Key() []byte                    { return p.it.Key() }
func (p *pebbleIterator) Value() []byte                  { return p.it.Value() }
func (p *pebbleIterator) Error() error                   { return p.it.Error() }
func (p *pebbleIterator) Close() error                   { return p.it.Close() }

// =========================================================================
// TAR.ZST ARCHIVING WITH SHA-256 MANIFEST (FOR CHECKPOINT BACKUPS & REPL)
// =========================================================================

// BackupManifest is embedded inside every .tar.zst backup archive for full pre-restore verification.
type BackupManifest struct {
	FormatVersion int               `json:"format_version"`
	Engine        string            `json:"engine"`
	ClusterID     string            `json:"cluster_id"`
	Term          uint64            `json:"term,omitempty"`
	BaseLSN       uint64            `json:"base_lsn"`
	CreatedAt     time.Time         `json:"created_at"`
	Files         map[string]string `json:"files"` // relative filename -> hex SHA-256
}

const BackupManifestFilename = "backup_manifest.json"

// ArchiveDirTarZstdWithTerm packs srcDir into destArchivePath embedding timeline term and baseLSN in the manifest.
func ArchiveDirTarZstdWithTerm(srcDir, destArchivePath string, clusterID string, term uint64, baseLSN uint64) (*BackupManifest, error) {
	destDir := filepath.Dir(destArchivePath)
	if err := os.MkdirAll(destDir, 0750); err != nil {
		return nil, err
	}
	tmpFile, err := os.CreateTemp(destDir, ".lunadb_backup_*.tar.zst.tmp")
	if err != nil {
		return nil, err
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	manifest, err := StreamDirTarZstdWithTerm(srcDir, tmpFile, clusterID, term, baseLSN)
	if err != nil {
		_ = tmpFile.Close()
		return nil, err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return nil, err
	}
	if err := tmpFile.Close(); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpPath, destArchivePath); err != nil {
		return nil, err
	}
	if err := SyncParentDir(destArchivePath); err != nil {
		return nil, err
	}
	cleanup = false
	return manifest, nil
}

// StreamDirTarZstdWithTerm streams all regular files in srcDir plus backup_manifest.json (with Term) into w.
func StreamDirTarZstdWithTerm(srcDir string, w io.Writer, clusterID string, term uint64, baseLSN uint64) (*BackupManifest, error) {
	if term < 1 {
		return nil, fmt.Errorf("storage: backup stream requires term >= 1, got %d", term)
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	zw, err := zstd.NewWriter(w, ZstdEncoderOptions(ActiveMemoryProfile(), false)...)
	if err != nil {
		return nil, err
	}
	zwClosed := false
	defer func() {
		if !zwClosed {
			_ = zw.Close()
		}
	}()
	tw := tar.NewWriter(zw)
	twClosed := false
	defer func() {
		if !twClosed {
			_ = tw.Close()
		}
	}()

	manifest := &BackupManifest{
		FormatVersion: 2,
		Engine:        "pebble",
		ClusterID:     clusterID,
		Term:          term,
		BaseLSN:       baseLSN,
		CreatedAt:     time.Now().UTC(),
		Files:         make(map[string]string, len(entries)),
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == "LOCK" || name == BackupManifestFilename {
			continue
		}
		fullPath := filepath.Join(srcDir, name)
		info, err := entry.Info()
		if err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return nil, err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		hdr := &tar.Header{
			Name:    name,
			Mode:    0600,
			Size:    info.Size(),
			ModTime: info.ModTime(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return nil, err
		}
		f, err := os.Open(fullPath)
		if err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return nil, err
		}
		h := sha256.New()
		if _, err := io.Copy(io.MultiWriter(tw, h), f); err != nil {
			_ = f.Close()
			_ = tw.Close()
			_ = zw.Close()
			return nil, err
		}
		_ = f.Close()
		manifest.Files[name] = hex.EncodeToString(h.Sum(nil))
	}

	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		_ = tw.Close()
		_ = zw.Close()
		return nil, err
	}
	if err := tw.WriteHeader(&tar.Header{
		Name:    BackupManifestFilename,
		Mode:    0600,
		Size:    int64(len(manifestBytes)),
		ModTime: manifest.CreatedAt,
	}); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		return nil, err
	}
	if _, err := tw.Write(manifestBytes); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		return nil, err
	}
	twClosed = true
	if err := tw.Close(); err != nil {
		zwClosed = true
		_ = zw.Close()
		return nil, err
	}
	zwClosed = true
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return manifest, nil
}

// ExtractAndVerifyTarZstd extracts a .tar.zst backup stream into destDir and verifies every file's SHA-256
// against the embedded BackupManifest, rejecting path traversal or missing/corrupted files.
func ExtractAndVerifyTarZstd(r io.Reader, destDir string) (*BackupManifest, error) {
	if err := os.MkdirAll(destDir, 0750); err != nil {
		return nil, err
	}
	zr, err := zstd.NewReader(r, ZstdDecoderOptions()...)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid zstd stream: %v", ErrCorruptedData, err)
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	actualHashes := make(map[string]string)
	var manifest *BackupManifest

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: corrupted tar stream: %v", ErrCorruptedData, err)
		}
		cleanName := filepath.Base(hdr.Name)
		if cleanName == "" || cleanName == "." || cleanName == ".." || cleanName != hdr.Name || strings.ContainsAny(hdr.Name, `/\:`+"\x00") {
			return nil, fmt.Errorf("%w: unsafe entry path %q in backup archive", ErrCorruptedData, hdr.Name)
		}
		if cleanName == BackupManifestFilename {
			data, err := io.ReadAll(io.LimitReader(tr, 16<<20))
			if err != nil {
				return nil, err
			}
			var m BackupManifest
			if err := json.Unmarshal(data, &m); err != nil {
				return nil, fmt.Errorf("%w: invalid backup manifest JSON: %v", ErrCorruptedData, err)
			}
			manifest = &m
			continue
		}
		if _, dup := actualHashes[cleanName]; dup {
			return nil, fmt.Errorf("%w: duplicate entry '%s' in backup archive", ErrCorruptedData, cleanName)
		}
		outPath := filepath.Join(destDir, cleanName)
		f, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
		if err != nil {
			return nil, err
		}
		h := sha256.New()
		if _, err := io.Copy(io.MultiWriter(f, h), tr); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		actualHashes[cleanName] = hex.EncodeToString(h.Sum(nil))
	}

	if manifest == nil || manifest.FormatVersion != 2 || manifest.Engine != "pebble" {
		return nil, fmt.Errorf("%w: missing or incompatible v2 Pebble backup manifest", ErrCorruptedData)
	}
	if len(manifest.Files) == 0 {
		return nil, fmt.Errorf("%w: backup manifest lists zero files", ErrCorruptedData)
	}
	if len(actualHashes) != len(manifest.Files) {
		return nil, fmt.Errorf("%w: backup file count mismatch (extracted %d, manifest expects %d)", ErrCorruptedData, len(actualHashes), len(manifest.Files))
	}
	for fname, expectedHash := range manifest.Files {
		gotHash, ok := actualHashes[fname]
		if !ok {
			return nil, fmt.Errorf("%w: backup missing expected file '%s'", ErrCorruptedData, fname)
		}
		if gotHash != expectedHash {
			return nil, fmt.Errorf("%w: SHA-256 mismatch for '%s' (expected %s, got %s)", ErrCorruptedData, fname, expectedHash, gotHash)
		}
	}
	if err := SyncDir(destDir); err != nil {
		return nil, err
	}
	return manifest, nil
}
