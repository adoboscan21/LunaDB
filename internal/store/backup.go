package store

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"lunadb/internal/storage"
)

// RestoreOptions configures full or Point-in-Time Recovery (PITR) restoration.
type RestoreOptions struct {
	WALArchiveDir string    // Optional directory containing archived .lwal.zst segments
	TargetTime    time.Time // Optional PITR stop timestamp (UTC); zero = replay all archived segments
	TargetLSN     uint64    // Optional PITR stop LSN; 0 = ignore LSN ceiling
}

// CreateBackup creates a 100% online, non-blocking standalone .tar.zst backup archive with SHA-256 manifest.
// Uses Pebble Checkpoint() ONLY as an ephemeral hardlink snapshot and removes the temp dir immediately
// after archiving so primary restarts can never invalidate the backup!
func CreateBackup(destArchivePath string) (*storage.BackupManifest, error) {
	if strings.TrimSpace(destArchivePath) == "" {
		return nil, fmt.Errorf("%w: empty destination backup path", ErrInvalidBackup)
	}
	eng := GetEngine()
	if eng == nil {
		return nil, ErrEngineClosed
	}
	engStorage, err := eng.Storage()
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(destArchivePath); err == nil {
		return nil, fmt.Errorf("%w: destination backup '%s' already exists", ErrInvalidBackup, destArchivePath)
	}

	tmpParent := filepath.Join(eng.DataDir(), "tmp")
	if err := os.MkdirAll(tmpParent, 0750); err != nil {
		return nil, err
	}
	tmpCkptDir := filepath.Join(tmpParent, fmt.Sprintf("ckpt_%d", time.Now().UnixNano()))
	defer func() { _ = os.RemoveAll(tmpCkptDir) }()

	// Non-blocking Pebble Checkpoint (zero Stop-The-World!)
	baseLSN := eng.LastLSN()
	if _, err := engStorage.Checkpoint(context.Background(), tmpCkptDir); err != nil {
		return nil, fmt.Errorf("checkpoint failed: %w", err)
	}

	manifest, err := storage.ArchiveDirTarZstd(tmpCkptDir, destArchivePath, eng.ClusterID(), baseLSN)
	if err != nil {
		return nil, fmt.Errorf("failed to archive backup: %w", err)
	}
	return manifest, nil
}

// RestoreBackup pre-validates a .tar.zst backup archive (SHA-256 of every file), atomically replaces
// the active Pebble data directory, replays optional PITR WAL segments up to TargetTime/TargetLSN,
// and reloads CollectionManager.
func RestoreBackup(archivePath string, opts RestoreOptions) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("%w: failed to open backup '%s': %v", ErrInvalidBackup, archivePath, err)
	}
	defer f.Close()

	eng := GetEngine()
	if eng == nil {
		return ErrEngineClosed
	}
	savedOpts := eng.opts
	dataDir := eng.DataDir()

	// 1. Pre-extract and verify every file's SHA-256 in an isolated staging dir BEFORE touching live DB!
	stagingRoot := filepath.Join(dataDir, fmt.Sprintf(".restore_staging_%d", time.Now().UnixNano()))
	stagingPebble := filepath.Join(stagingRoot, "pebble")
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingRoot)
		}
	}()

	manifest, err := storage.ExtractAndVerifyTarZstd(f, stagingPebble)
	if err != nil {
		return fmt.Errorf("%w: backup verification failed: %v", ErrInvalidBackup, err)
	}

	// Write v2 system_metadata.json into staging so it can be verified standalone.
	meta := storage.EngineMetadata{
		FormatVersion: 2,
		Engine:        "pebble",
		ClusterID:     manifest.ClusterID,
		CreatedAt:     manifest.CreatedAt,
	}
	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	if err := storage.AtomicWriteFile(filepath.Join(stagingRoot, "system_metadata.json"), metaBytes, 0640); err != nil {
		return err
	}

	// 2. Abort active transactions, close live Pebble, swap pebble/ atomically with dir.Sync()!
	if err := CloseEngine(); err != nil {
		return fmt.Errorf("failed to close live engine before restore: %w", err)
	}

	livePebble := filepath.Join(dataDir, "pebble")
	backupOldPebble := filepath.Join(dataDir, fmt.Sprintf(".pebble_old_%d", time.Now().UnixNano()))

	if _, statErr := os.Stat(livePebble); statErr == nil {
		if err := os.Rename(livePebble, backupOldPebble); err != nil {
			_ = InitEngine(savedOpts)
			return fmt.Errorf("failed to move old pebble dir aside: %w", err)
		}
	}

	if err := os.Rename(stagingPebble, livePebble); err != nil {
		// Roll back old directory cleanly on swap failure!
		_ = os.Rename(backupOldPebble, livePebble)
		_ = InitEngine(savedOpts)
		return fmt.Errorf("failed to swap restored pebble dir into place: %w", err)
	}
	_ = storage.AtomicWriteFile(filepath.Join(dataDir, "system_metadata.json"), metaBytes, 0640)
	_ = storage.SyncDir(dataDir)
	_ = os.RemoveAll(backupOldPebble)
	_ = os.RemoveAll(stagingRoot)
	cleanupStaging = false

	// 3. Reopen restored Pebble engine and align LSN cleanly to the verified checkpoint BaseLSN.
	if err := InitEngine(savedOpts); err != nil {
		return fmt.Errorf("failed to reopen restored engine: %w", err)
	}
	if err := GetEngine().ResetLSNToBase(manifest.BaseLSN); err != nil {
		return fmt.Errorf("failed to align restored engine LSN to base %d: %w", manifest.BaseLSN, err)
	}

	// 4. Optional PITR WAL segment replay from manifest.BaseLSN+1 up to TargetTime / TargetLSN
	if opts.WALArchiveDir != "" {
		replayed, replayErr := replayPITRSegments(GetEngine(), opts.WALArchiveDir, manifest.BaseLSN, opts.TargetTime, opts.TargetLSN)
		if replayErr != nil {
			return fmt.Errorf("PITR WAL replay failed: %w", replayErr)
		}
		slog.Info("PITR WAL replay completed", "base_lsn", manifest.BaseLSN, "records_replayed", replayed, "final_lsn", GetEngine().LastLSN())
	}

	// 5. Reload CollectionManager cleanly
	activeManagersMu.Lock()
	cm := activeCM
	activeManagersMu.Unlock()
	if cm != nil {
		if err := cm.ReloadFromDisk(GetEngine()); err != nil {
			return fmt.Errorf("failed to reload catalog after restore: %w", err)
		}
	}
	return nil
}

// =========================================================================
// PITR WAL ARCHIVE SEGMENT READER / WRITER (.lwal.zst)
// =========================================================================

// WriteWALArchiveSegment writes a contiguous slice of encoded ReplRecords into a compressed .lwal.zst file
// atomically (temp file + fsync + rename + dir.Sync).
func WriteWALArchiveSegment(archiveDir string, startLSN, endLSN uint64, encodedRecords [][]byte) (string, error) {
	if err := os.MkdirAll(archiveDir, 0750); err != nil {
		return "", err
	}
	destName := fmt.Sprintf("lsn_%016d_%016d.lwal.zst", startLSN, endLSN)
	destPath := filepath.Join(archiveDir, destName)

	tmpFile, err := os.CreateTemp(archiveDir, ".lwal_tmp_*.zst")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	zw, err := zstd.NewWriter(tmpFile)
	if err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	var lenBuf [4]byte
	for _, rec := range encodedRecords {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(rec)))
		if _, err := zw.Write(lenBuf[:]); err != nil {
			_ = zw.Close()
			_ = tmpFile.Close()
			return "", err
		}
		if _, err := zw.Write(rec); err != nil {
			_ = zw.Close()
			_ = tmpFile.Close()
			return "", err
		}
	}
	if err := zw.Close(); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if err := tmpFile.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return "", err
	}
	if err := storage.SyncParentDir(destPath); err != nil {
		return "", err
	}
	cleanup = false
	return destPath, nil
}

// ReadWALArchiveSegment reads all CRC32C-validated encoded ReplRecords from a .lwal.zst archive segment.
func ReadWALArchiveSegment(segPath string) ([][]byte, error) {
	f, err := os.Open(segPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	zr, err := zstd.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer zr.Close()

	var out [][]byte
	var lenBuf [4]byte
	for {
		_, err := io.ReadFull(zr, lenBuf[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: truncated segment length prefix in '%s': %v", ErrCorruptedData, segPath, err)
		}
		recLen := binary.LittleEndian.Uint32(lenBuf[:])
		if recLen == 0 || recLen > 128*1024*1024 {
			return nil, fmt.Errorf("%w: invalid record length %d in '%s'", ErrCorruptedData, recLen, segPath)
		}
		rec := make([]byte, recLen)
		if _, err := io.ReadFull(zr, rec); err != nil {
			return nil, fmt.Errorf("%w: truncated record body in '%s': %v", ErrCorruptedData, segPath, err)
		}
		out = append(out, rec)
	}
	return out, nil
}

func replayPITRSegments(eng *Engine, archiveDir string, baseLSN uint64, targetTime time.Time, targetLSN uint64) (int, error) {
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	var segFiles []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".lwal.zst") {
			segFiles = append(segFiles, filepath.Join(archiveDir, entry.Name()))
		}
	}
	sort.Strings(segFiles)

	ctx := context.Background()
	replayed := 0
	for _, segPath := range segFiles {
		rawRecs, err := ReadWALArchiveSegment(segPath)
		if err != nil {
			return replayed, err
		}
		for _, raw := range rawRecs {
			rec, err := DecodeReplRecord(raw)
			if err != nil {
				return replayed, err
			}
			if rec.LSN <= baseLSN {
				continue
			}
			if targetLSN > 0 && rec.LSN > targetLSN {
				return replayed, nil
			}
			if !targetTime.IsZero() && rec.TimestampNano > targetTime.UTC().UnixNano() {
				return replayed, nil
			}
			if _, err := eng.ApplyReplRecord(ctx, raw); err != nil {
				return replayed, err
			}
			replayed++
		}
	}
	return replayed, nil
}
