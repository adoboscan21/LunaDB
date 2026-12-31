package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"lunadb/internal/objstore"
	"lunadb/internal/storage"
)

// RestoreOptions configures full or Point-in-Time Recovery (PITR) restoration from local and/or S3 WAL archives.
type RestoreOptions struct {
	WALArchiveDir    string           // Optional local directory containing archived .lwal.zst[.enc] segments
	ObjectStore      *objstore.Client // Optional S3/R2 client containing archived WAL segments under <prefix>/wal/
	EncryptionKey    []byte           // Optional 32-byte AES-256-GCM key for decrypting .enc backups/segments
	RequireEncrypted bool             // Fail closed if archive lacks LENC header when EncryptionKey is configured
	TargetTime       time.Time        // Optional PITR stop timestamp (UTC); zero = replay all archived segments
	TargetLSN        uint64           // Optional PITR stop LSN; 0 = ignore LSN ceiling
	NewClusterID     string           // Optional new ClusterID for forked PITR restores (purges NSRepl/MetaRepl, sets Term=1)
}

// CreateBackup creates a 100% online, non-blocking standalone .tar.zst backup archive with SHA-256 manifest.
// Uses Pebble Checkpoint() ONLY as an ephemeral hardlink snapshot and removes the temp dir immediately
// after archiving so primary restarts can never invalidate the backup.
// NOTE: CreateBackup always writes an unencrypted .tar.zst (used by local backups without encryption key
// and by internal Primary -> Replica wire snapshot frames). Use CreateEncryptedOrPlainLocalBackup or
// CreateBackupToS3 when optional AES-256-GCM encryption at rest is desired.
func CreateBackup(destArchivePath string) (*storage.BackupManifest, error) {
	return createBackupArchive(destArchivePath, nil, true)
}

// CreateEphemeralSnapshotBackup creates an unencrypted .tar.zst checkpoint archive strictly for
// Primary -> Replica wire bootstrapping WITHOUT advancing LatestVerifiedBackupLSN (so S3 PITR WAL
// retention pruning never treats an ephemeral wire snapshot as a durable base backup).
func CreateEphemeralSnapshotBackup(destArchivePath string) (*storage.BackupManifest, error) {
	return createBackupArchive(destArchivePath, nil, false)
}

// CreateEncryptedOrPlainLocalBackup creates an online local .tar.zst (or LENC AES-256-GCM encrypted) backup.
func CreateEncryptedOrPlainLocalBackup(destArchivePath string, encKey []byte) (*storage.BackupManifest, error) {
	return createBackupArchive(destArchivePath, encKey, true)
}

func createBackupArchive(destArchivePath string, encKey []byte, markVerified bool) (*storage.BackupManifest, error) {
	if strings.TrimSpace(destArchivePath) == "" {
		return nil, fmt.Errorf("%w: empty destination backup path", ErrInvalidBackup)
	}
	eng := GetEngine()
	if eng == nil {
		return nil, ErrEngineClosed
	}
	if _, err := eng.Storage(); err != nil {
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

	_, meta, baseLSN, err := eng.CheckpointConsistent(context.Background(), tmpCkptDir)
	if err != nil {
		return nil, fmt.Errorf("checkpoint failed: %w", err)
	}
	term := meta.Term
	clusterID := meta.ClusterID
	if clusterID == "" {
		clusterID = eng.ClusterID()
	}

	if len(encKey) == 0 {
		manifest, err := storage.ArchiveDirTarZstdWithTerm(tmpCkptDir, destArchivePath, clusterID, term, baseLSN)
		if err != nil {
			return nil, fmt.Errorf("failed to archive backup: %w", err)
		}
		if markVerified {
			eng.SetLatestVerifiedBackupLSN(baseLSN)
		}
		return manifest, nil
	}

	destDir := filepath.Dir(destArchivePath)
	if err := os.MkdirAll(destDir, 0750); err != nil {
		return nil, err
	}
	tmpFile, err := os.CreateTemp(destDir, ".lunadb_enc_backup_*.tmp")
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

	ew, err := objstore.NewEncryptWriter(tmpFile, encKey, objstore.DefaultChunkSz)
	if err != nil {
		_ = tmpFile.Close()
		return nil, err
	}
	manifest, err := storage.StreamDirTarZstdWithTerm(tmpCkptDir, ew, clusterID, term, baseLSN)
	if err != nil {
		_ = ew.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	if err := ew.Close(); err != nil {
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
	if err := storage.SyncParentDir(destArchivePath); err != nil {
		return nil, err
	}
	cleanup = false
	eng.SetLatestVerifiedBackupLSN(baseLSN)
	return manifest, nil
}

// CreateBackupToS3 streams a live Pebble Checkpoint directly into S3/R2/MinIO over an io.Pipe()
// (Checkpoint hardlinks -> StreamDirTarZstdWithTerm -> optional chunked AES-256-GCM -> 5 MiB Multipart Upload)
// with ZERO duplicate .tar.zst archive written to local disk.
func CreateBackupToS3(ctx context.Context, client *objstore.Client, encKey []byte) (string, *storage.BackupManifest, error) {
	if client == nil {
		return "", nil, fmt.Errorf("%w: object storage client is nil", ErrInvalidBackup)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	eng := GetEngine()
	if eng == nil {
		return "", nil, ErrEngineClosed
	}
	if _, err := eng.Storage(); err != nil {
		return "", nil, err
	}

	tmpParent := filepath.Join(eng.DataDir(), "tmp")
	if err := os.MkdirAll(tmpParent, 0750); err != nil {
		return "", nil, err
	}
	now := time.Now().UTC()
	tmpCkptDir := filepath.Join(tmpParent, fmt.Sprintf("ckpt_s3_%d", now.UnixNano()))
	defer func() { _ = os.RemoveAll(tmpCkptDir) }()

	_, meta, baseLSN, err := eng.CheckpointConsistent(ctx, tmpCkptDir)
	if err != nil {
		return "", nil, fmt.Errorf("checkpoint failed: %w", err)
	}
	term := meta.Term
	clusterID := meta.ClusterID
	if clusterID == "" {
		clusterID = eng.ClusterID()
	}

	ext := ".tar.zst"
	if len(encKey) > 0 {
		ext = ".tar.zst.enc"
	}
	relKey := path.Join(
		"backups",
		clusterID,
		fmt.Sprintf("backup_term_%08d_lsn_%016d_%s_%06d%s", term, baseLSN, now.Format("20060102_150405"), now.Nanosecond()/1000, ext),
	)
	s3Key := client.JoinKey(relKey)

	pr, pw := io.Pipe()
	type prodResult struct {
		manifest *storage.BackupManifest
		err      error
	}
	prodCh := make(chan prodResult, 1)

	go func() {
		var dst io.Writer = pw
		var ew io.WriteCloser
		if len(encKey) > 0 {
			var eErr error
			ew, eErr = objstore.NewEncryptWriter(pw, encKey, objstore.DefaultChunkSz)
			if eErr != nil {
				_ = pw.CloseWithError(eErr)
				prodCh <- prodResult{err: eErr}
				return
			}
			dst = ew
		}
		m, sErr := storage.StreamDirTarZstdWithTerm(tmpCkptDir, dst, clusterID, term, baseLSN)
		if sErr != nil {
			if ew != nil {
				_ = ew.Close()
			}
			_ = pw.CloseWithError(sErr)
			prodCh <- prodResult{err: sErr}
			return
		}
		if ew != nil {
			if cErr := ew.Close(); cErr != nil {
				_ = pw.CloseWithError(cErr)
				prodCh <- prodResult{err: cErr}
				return
			}
		}
		_ = pw.Close()
		prodCh <- prodResult{manifest: m}
	}()

	_, upErr := client.UploadStream(ctx, s3Key, pr, objstore.DefaultPartSize)
	_ = pr.Close()
	prRes := <-prodCh
	if upErr != nil {
		return "", nil, fmt.Errorf("S3 backup upload failed: %w", upErr)
	}
	if prRes.err != nil {
		return "", nil, fmt.Errorf("S3 backup stream producer failed: %w", prRes.err)
	}
	eng.SetLatestVerifiedBackupLSN(baseLSN)
	return s3Key, prRes.manifest, nil
}

func wrapOptionalDecryptReader(r io.Reader, encKey []byte, requireEncrypted bool) (io.Reader, error) {
	if len(encKey) == 0 {
		if requireEncrypted {
			return nil, fmt.Errorf("%w: encrypted archive requires a 32-byte AES-256-GCM decryption key", ErrInvalidBackup)
		}
		return r, nil
	}
	var magic [4]byte
	n, err := io.ReadFull(r, magic[:])
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return nil, err
	}
	combined := io.MultiReader(bytes.NewReader(magic[:n]), r)
	if n == 4 && string(magic[:]) == "LENC" {
		return objstore.NewDecryptReader(combined, encKey)
	}
	if requireEncrypted {
		return nil, fmt.Errorf("%w: expected LENC AES-256-GCM header on encrypted stream (plaintext downgrade blocked)", ErrInvalidBackup)
	}
	return combined, nil
}

// RestoreBackup pre-validates a local .tar.zst[.enc] backup archive (SHA-256 of every file), atomically replaces
// the active Pebble data directory, replays optional PITR WAL segments up to TargetTime/TargetLSN,
// and reloads CollectionManager.
func RestoreBackup(archivePath string, opts RestoreOptions) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("%w: failed to open backup '%s': %v", ErrInvalidBackup, archivePath, err)
	}
	defer f.Close()

	encKey := opts.EncryptionKey
	if len(encKey) == 0 {
		if eng := GetEngine(); eng != nil {
			encKey = eng.BackupEncryptionKey()
		}
	}
	opts.EncryptionKey = encKey
	if strings.HasSuffix(strings.ToLower(strings.TrimSpace(archivePath)), ".enc") {
		opts.RequireEncrypted = true
	}
	return RestoreBackupFromReader(context.Background(), f, opts)
}

// RestoreBackupFromS3 streams and verifies a backup directly from S3/R2/MinIO (with optional AES-256-GCM decryption)
// and replays optional S3 and/or local PITR WAL segments up to opts.TargetTime / opts.TargetLSN.
func RestoreBackupFromS3(ctx context.Context, client *objstore.Client, s3Key string, opts RestoreOptions) error {
	if client == nil {
		return fmt.Errorf("%w: S3 object storage client is nil", ErrInvalidBackup)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cleanKey := strings.TrimSpace(strings.TrimPrefix(s3Key, "s3://"))
	if bktPrefix := client.Bucket() + "/"; strings.HasPrefix(cleanKey, bktPrefix) {
		cleanKey = strings.TrimPrefix(cleanKey, bktPrefix)
	}
	rc, _, err := client.GetObject(ctx, cleanKey)
	if err != nil {
		return fmt.Errorf("%w: failed downloading S3 backup '%s': %v", ErrInvalidBackup, cleanKey, err)
	}
	defer rc.Close()

	if opts.ObjectStore == nil && (!opts.TargetTime.IsZero() || opts.TargetLSN > 0) {
		opts.ObjectStore = client
	}
	if len(opts.EncryptionKey) == 0 {
		if eng := GetEngine(); eng != nil {
			opts.EncryptionKey = eng.BackupEncryptionKey()
		}
	}
	if len(opts.EncryptionKey) > 0 || strings.HasSuffix(strings.ToLower(cleanKey), ".enc") {
		opts.RequireEncrypted = true
	}
	return RestoreBackupFromReader(ctx, rc, opts)
}

// RestoreBackupFromReader restores a .tar.zst (or LENC encrypted .tar.zst.enc) stream atomically with PITR replay.
func RestoreBackupFromReader(ctx context.Context, src io.Reader, opts RestoreOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	eng := GetEngine()
	if eng == nil {
		return ErrEngineClosed
	}
	savedOpts := eng.Options()
	savedLeaseRequired := eng.IsLeaseRequired()
	savedLease, hasSavedLease := eng.SnapshotLease()
	savedRole := eng.Role()
	savedReplEnabled := eng.replEnabled.Load()
	savedReplicaWALArchive := eng.ReplicaWALArchive()
	eng.replMu.Lock()
	savedPreHook := eng.onReplPreHook
	savedCommitHook := eng.onReplHook
	eng.replMu.Unlock()
	savedQuota := eng.GetQuota()
	savedSuspended, savedSuspReason, _ := eng.IsSuspended()
	// Defer LeaseRequired arming until after reloadActiveCM finishes so catalog initialization
	// never self-fences during restore or rollback.
	savedOpts.LeaseRequired = false
	savedOpts.Role = savedRole
	savedOpts.ReplicationEnabled = savedReplEnabled
	savedOpts.ReplicaWALArchive = savedReplicaWALArchive
	savedOpts.OnReplPreCommit = savedPreHook
	savedOpts.OnReplCommit = savedCommitHook
	dataDir := eng.DataDir()

	reapplyRuntimeState := func(e *Engine, applyLeaseReq, restoreLease bool) {
		if e == nil {
			return
		}
		e.SetRole(savedRole)
		e.SetReplicationEnabled(savedReplEnabled)
		e.SetReplicaWALArchive(savedReplicaWALArchive)
		e.SetReplPreCommitHook(savedPreHook)
		e.SetReplCommitHook(savedCommitHook)
		e.SetQuota(savedQuota)
		if savedSuspended {
			e.Suspend(savedSuspReason)
		} else {
			e.Resume()
		}
		if restoreLease && hasSavedLease {
			e.RestoreLease(savedLease)
		}
		if applyLeaseReq {
			e.SetLeaseRequired(savedLeaseRequired)
		} else {
			e.SetLeaseRequired(false)
		}
	}

	metaPath := filepath.Join(dataDir, "system_metadata.json")
	oldMetaBytes, oldMetaErr := os.ReadFile(metaPath)
	hadOldMeta := oldMetaErr == nil

	streamReader, err := wrapOptionalDecryptReader(src, opts.EncryptionKey, opts.RequireEncrypted)
	if err != nil {
		return fmt.Errorf("%w: backup decryption init failed: %v", ErrInvalidBackup, err)
	}

	// 1. Pre-extract and verify every file's SHA-256 in an isolated staging dir BEFORE touching live DB!
	stagingRoot := filepath.Join(dataDir, fmt.Sprintf(".restore_staging_%d", time.Now().UnixNano()))
	stagingPebble := filepath.Join(stagingRoot, "pebble")
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingRoot)
		}
	}()

	manifest, err := storage.ExtractAndVerifyTarZstd(streamReader, stagingPebble)
	if err != nil {
		return fmt.Errorf("%w: backup verification failed: %v", ErrInvalidBackup, err)
	}
	if opts.TargetLSN > 0 && manifest.BaseLSN > opts.TargetLSN {
		return fmt.Errorf("%w: base backup LSN (%d) exceeds requested PITR TargetLSN (%d)", ErrInvalidBackup, manifest.BaseLSN, opts.TargetLSN)
	}
	if opts.TargetLSN > manifest.BaseLSN && opts.ObjectStore == nil {
		if strings.TrimSpace(opts.WALArchiveDir) == "" {
			return fmt.Errorf("%w: PITR TargetLSN (%d) > base backup LSN (%d) requires WAL archive source", ErrInvalidBackup, opts.TargetLSN, manifest.BaseLSN)
		}
		if _, stErr := os.Stat(opts.WALArchiveDir); stErr != nil {
			return fmt.Errorf("%w: PITR WAL archive directory unavailable: %v", ErrInvalidBackup, stErr)
		}
	}

	restoredTerm := manifest.Term
	if restoredTerm < 1 {
		return fmt.Errorf("%w: backup manifest has invalid timeline term %d", ErrInvalidBackup, manifest.Term)
	}
	meta := storage.EngineMetadata{
		FormatVersion: 2,
		Engine:        "pebble",
		ClusterID:     manifest.ClusterID,
		Term:          restoredTerm,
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
	hadOldPebble := false
	swappedLive := false
	wroteMeta := false

	reloadActiveCM := func(e *Engine) error {
		if e == nil {
			return ErrEngineClosed
		}
		activeManagersMu.Lock()
		cm := activeCM
		activeManagersMu.Unlock()
		if cm != nil {
			return cm.ReloadFromDisk(e)
		}
		return nil
	}

	reinitPath := filepath.Join(dataDir, ".reinit_branch")
	restoreOldAndReopen := func() {
		_ = os.Remove(reinitPath)
		if GetEngine() != nil {
			_ = CloseEngine()
		}
		if swappedLive {
			_ = os.RemoveAll(livePebble)
			if hadOldPebble {
				_ = os.Rename(backupOldPebble, livePebble)
			}
			swappedLive = false
		}
		if wroteMeta {
			if hadOldMeta {
				_ = storage.AtomicWriteFile(metaPath, oldMetaBytes, 0640)
			} else {
				_ = os.Remove(metaPath)
			}
			wroteMeta = false
		}
		_ = storage.SyncDir(dataDir)
		if reErr := InitEngine(savedOpts); reErr == nil {
			reEng := GetEngine()
			reapplyRuntimeState(reEng, false, true)
			_ = reloadActiveCM(reEng)
			reapplyRuntimeState(reEng, true, true)
		}
	}

	if _, statErr := os.Stat(livePebble); statErr == nil {
		if err := os.Rename(livePebble, backupOldPebble); err != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to move old pebble dir aside: %w", err)
		}
		hadOldPebble = true
	}

	if err := os.Rename(stagingPebble, livePebble); err != nil {
		if hadOldPebble {
			_ = os.Rename(backupOldPebble, livePebble)
		}
		restoreOldAndReopen()
		return fmt.Errorf("failed to swap restored pebble dir into place: %w", err)
	}
	swappedLive = true
	if err := storage.AtomicWriteFile(metaPath, metaBytes, 0640); err != nil {
		restoreOldAndReopen()
		return fmt.Errorf("failed to write restored system_metadata.json: %w", err)
	}
	wroteMeta = true
	_ = storage.SyncDir(dataDir)

	// 3. Reopen restored Pebble engine and align LSN cleanly to the verified checkpoint BaseLSN.
	if err := InitEngine(savedOpts); err != nil {
		restoreOldAndReopen()
		return fmt.Errorf("failed to reopen restored engine: %w", err)
	}
	newEng := GetEngine()
	if newEng == nil {
		restoreOldAndReopen()
		return ErrEngineClosed
	}
	reapplyRuntimeState(newEng, false, true)
	if err := newEng.ResetLSNToBase(manifest.BaseLSN); err != nil {
		restoreOldAndReopen()
		return fmt.Errorf("failed to align restored engine LSN to base %d: %w", manifest.BaseLSN, err)
	}
	newEng.SetLatestVerifiedBackupLSN(manifest.BaseLSN)

	// 4. Optional PITR WAL segment replay from manifest.BaseLSN+1 up to TargetTime / TargetLSN (S3 and/or local)
	if opts.ObjectStore != nil {
		replayedS3, s3Err := replayS3PITRSegments(ctx, newEng, opts.ObjectStore, manifest.ClusterID, manifest.BaseLSN, opts.EncryptionKey, opts.TargetTime, opts.TargetLSN)
		if s3Err != nil {
			restoreOldAndReopen()
			return fmt.Errorf("S3 PITR WAL replay failed: %w", s3Err)
		}
		if replayedS3 > 0 {
			slog.Info("S3 PITR WAL replay completed", "base_lsn", manifest.BaseLSN, "records_replayed", replayedS3, "final_lsn", newEng.LastLSN())
		}
	}
	if opts.WALArchiveDir != "" {
		replayed, replayErr := replayPITRSegments(ctx, newEng, opts.WALArchiveDir, newEng.LastLSN(), opts.EncryptionKey, opts.TargetTime, opts.TargetLSN)
		if replayErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("PITR WAL replay failed: %w", replayErr)
		}
		slog.Info("PITR WAL replay completed", "base_lsn", manifest.BaseLSN, "records_replayed", replayed, "final_lsn", newEng.LastLSN())
	}
	if opts.TargetLSN > 0 && newEng.LastLSN() < opts.TargetLSN {
		restoreOldAndReopen()
		return fmt.Errorf("%w: incomplete PITR WAL chain (replayed up to LSN %d, requested TargetLSN %d)", ErrInvalidBackup, newEng.LastLSN(), opts.TargetLSN)
	}

	// 4b. Optional ClusterID rotation for forked PITR restores (reuses storage.OpenPebble .reinit_branch hygiene
	// to atomically purge NSRepl + MetaRepl with pebble.Sync, set ParentClusterID/BranchLSN/Term=1, and reset LSN=0).
	clusterRotated := false
	if newCID := strings.TrimSpace(opts.NewClusterID); newCID != "" && newCID != manifest.ClusterID {
		restoredLSN := newEng.LastLSN()
		branchSpec := storage.BranchReinitSpec{
			NewClusterID:    newCID,
			ParentClusterID: manifest.ClusterID,
			BranchLSN:       restoredLSN,
		}
		specBytes, sErr := json.Marshal(branchSpec)
		if sErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to encode cluster rotation metadata: %w", sErr)
		}
		if wErr := storage.AtomicWriteFile(reinitPath, specBytes, 0640); wErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to write .reinit_branch for cluster rotation: %w", wErr)
		}
		if cErr := CloseEngine(); cErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to close engine for cluster rotation: %w", cErr)
		}
		if rErr := InitEngine(savedOpts); rErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to reopen engine for cluster rotation: %w", rErr)
		}
		newEng = GetEngine()
		if newEng == nil {
			restoreOldAndReopen()
			return ErrEngineClosed
		}
		reapplyRuntimeState(newEng, false, false)
		if rErr := newEng.ResetLSNToBase(0); rErr != nil {
			restoreOldAndReopen()
			return fmt.Errorf("failed to reset LSN after cluster rotation: %w", rErr)
		}
		newEng.SetLatestVerifiedBackupLSN(0)
		clusterRotated = true
		slog.Info("Rotated cluster identity after restore",
			"parent_cluster_id", manifest.ClusterID,
			"new_cluster_id", newCID,
			"branch_lsn", restoredLSN,
			"term", newEng.Term(),
		)
	}

	// 5. Reload CollectionManager cleanly before retiring backupOldPebble.
	if err := reloadActiveCM(newEng); err != nil {
		restoreOldAndReopen()
		return fmt.Errorf("failed to reload catalog after restore: %w", err)
	}
	reapplyRuntimeState(newEng, true, !clusterRotated)
	if hadOldPebble {
		_ = os.RemoveAll(backupOldPebble)
	}
	_ = os.RemoveAll(stagingRoot)
	cleanupStaging = false
	return nil
}

// =========================================================================
// PITR WAL ARCHIVE SEGMENT READER / WRITER / RETENTION (.lwal.zst[.enc])
// =========================================================================

// EncodeWALArchiveSegmentBytes serializes a slice of encoded ReplRecords into zstd-compressed .lwal.zst bytes
// (optionally wrapped in chunked AES-256-GCM "LENC" when encKey is non-empty).
// Strictly uses low-memory single-threaded zstd (1 MiB window) and guarantees encoder/encryptor Close on all paths.
func EncodeWALArchiveSegmentBytes(encodedRecords [][]byte, encKey []byte) ([]byte, error) {
	var rawBuf bytes.Buffer
	var dst io.Writer = &rawBuf
	var ew io.WriteCloser
	ewClosed := false
	if len(encKey) > 0 {
		var err error
		ew, err = objstore.NewEncryptWriter(&rawBuf, encKey, objstore.DefaultChunkSz)
		if err != nil {
			return nil, err
		}
		defer func() {
			if ew != nil && !ewClosed {
				_ = ew.Close()
			}
		}()
		dst = ew
	}

	zw, err := zstd.NewWriter(dst, storage.ZstdEncoderOptions("low", true)...)
	if err != nil {
		return nil, err
	}
	zwClosed := false
	defer func() {
		if !zwClosed {
			_ = zw.Close()
		}
	}()
	var lenBuf [4]byte
	for _, rec := range encodedRecords {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(rec)))
		if _, err := zw.Write(lenBuf[:]); err != nil {
			return nil, err
		}
		if _, err := zw.Write(rec); err != nil {
			return nil, err
		}
	}
	zwClosed = true
	if err := zw.Close(); err != nil {
		return nil, err
	}
	if ew != nil {
		ewClosed = true
		if err := ew.Close(); err != nil {
			return nil, err
		}
	}
	return rawBuf.Bytes(), nil
}

// WriteWALArchiveSegmentEx writes a .lwal.zst (or .lwal.zst.enc) segment atomically to archiveDir.
func WriteWALArchiveSegmentEx(archiveDir string, term, startLSN, endLSN uint64, encodedRecords [][]byte, encKey []byte) (string, error) {
	if err := os.MkdirAll(archiveDir, 0750); err != nil {
		return "", err
	}
	ext := ".lwal.zst"
	if len(encKey) > 0 {
		ext = ".lwal.zst.enc"
	}
	var destName string
	if term > 0 {
		destName = fmt.Sprintf("term_%08d_lsn_%016d_%016d%s", term, startLSN, endLSN, ext)
	} else {
		destName = fmt.Sprintf("lsn_%016d_%016d%s", startLSN, endLSN, ext)
	}
	destPath := filepath.Join(archiveDir, destName)

	segBytes, err := EncodeWALArchiveSegmentBytes(encodedRecords, encKey)
	if err != nil {
		return "", err
	}
	if err := storage.AtomicWriteFile(destPath, segBytes, 0640); err != nil {
		return "", err
	}
	return destPath, nil
}

// ReadWALArchiveSegment reads all CRC32C-validated encoded ReplRecords from a local .lwal.zst[.enc] segment.
func ReadWALArchiveSegment(segPath string) ([][]byte, error) {
	var encKey []byte
	if eng := GetEngine(); eng != nil {
		encKey = eng.BackupEncryptionKey()
	}
	return ReadWALArchiveSegmentWithKey(segPath, encKey)
}

// ReadWALArchiveSegmentWithKey reads a local .lwal.zst[.enc] segment using optional AES-256-GCM encKey.
func ReadWALArchiveSegmentWithKey(segPath string, encKey []byte) ([][]byte, error) {
	f, err := os.Open(segPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadWALArchiveSegmentFromReader(f, encKey, segPath)
}

// readWALRecordBounded reads exactly recLen bytes incrementally in bounded chunks so a corrupted
// header claiming up to 128 MiB never triggers an upfront multi-megabyte allocation before EOF.
func readWALRecordBounded(r io.Reader, recLen uint32, label string) ([]byte, error) {
	const (
		initialCap = 64 * 1024
		maxStep    = 1024 * 1024
	)
	target := int(recLen)
	initSize := target
	if initSize > initialCap {
		initSize = initialCap
	}
	buf := make([]byte, 0, initSize)
	remaining := target
	var chunk [64 * 1024]byte
	for remaining > 0 {
		step := remaining
		if step > maxStep {
			step = maxStep
		}
		if step <= len(chunk) {
			n, err := io.ReadFull(r, chunk[:step])
			if err != nil {
				return nil, fmt.Errorf("%w: truncated record body in '%s': %v", ErrCorruptedData, label, err)
			}
			buf = append(buf, chunk[:n]...)
			remaining -= n
			continue
		}
		tmp := make([]byte, step)
		n, err := io.ReadFull(r, tmp)
		if err != nil {
			return nil, fmt.Errorf("%w: truncated record body in '%s': %v", ErrCorruptedData, label, err)
		}
		buf = append(buf, tmp[:n]...)
		remaining -= n
	}
	return buf, nil
}

func streamWALArchiveSegmentWithKey(segPath string, encKey []byte, fn func(rec []byte) error) error {
	f, err := os.Open(segPath)
	if err != nil {
		return err
	}
	defer f.Close()
	return streamWALArchiveSegmentFromReader(f, encKey, segPath, fn)
}

func streamWALArchiveSegmentFromReader(src io.Reader, encKey []byte, label string, fn func(rec []byte) error) error {
	reqEnc := strings.HasSuffix(strings.ToLower(strings.TrimSpace(label)), ".enc")
	decSrc, err := wrapOptionalDecryptReader(src, encKey, reqEnc)
	if err != nil {
		return fmt.Errorf("%w: failed decrypting WAL segment '%s': %v", ErrCorruptedData, label, err)
	}
	zr, err := zstd.NewReader(decSrc, storage.ZstdDecoderOptions()...)
	if err != nil {
		return err
	}
	defer zr.Close()

	var lenBuf [4]byte
	for {
		_, err := io.ReadFull(zr, lenBuf[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("%w: truncated segment length prefix in '%s': %v", ErrCorruptedData, label, err)
		}
		recLen := binary.LittleEndian.Uint32(lenBuf[:])
		if recLen == 0 || recLen > 128*1024*1024 {
			return fmt.Errorf("%w: invalid record length %d in '%s'", ErrCorruptedData, recLen, label)
		}
		rec, err := readWALRecordBounded(zr, recLen, label)
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}

// ReadWALArchiveSegmentFromReader decodes a .lwal.zst[.enc] stream from any io.Reader.
func ReadWALArchiveSegmentFromReader(src io.Reader, encKey []byte, label string) ([][]byte, error) {
	var out [][]byte
	if err := streamWALArchiveSegmentFromReader(src, encKey, label, func(rec []byte) error {
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// ParseWALSegmentLSNBounds extracts (startLSN, endLSN, ok) from segment names like:
// ParseWALSegmentMeta parses term, startLSN, and endLSN from a WAL segment filename or S3 key.
// Legacy names without a "term_" prefix return term=0.
func ParseWALSegmentMeta(nameOrKey string) (term, startLSN, endLSN uint64, ok bool) {
	base := path.Base(filepath.ToSlash(nameOrKey))
	var trimmed string
	switch {
	case strings.HasSuffix(base, ".lwal.zst.enc"):
		trimmed = strings.TrimSuffix(base, ".lwal.zst.enc")
	case strings.HasSuffix(base, ".lwal.zst"):
		trimmed = strings.TrimSuffix(base, ".lwal.zst")
	default:
		return 0, 0, 0, false
	}
	if strings.HasPrefix(trimmed, "term_") {
		rest := strings.TrimPrefix(trimmed, "term_")
		if uIdx := strings.IndexByte(rest, '_'); uIdx > 0 {
			if tVal, err := strconv.ParseUint(rest[:uIdx], 10, 64); err == nil {
				term = tVal
			}
		}
	}
	idx := strings.Index(trimmed, "lsn_")
	if idx < 0 {
		return 0, 0, 0, false
	}
	parts := strings.Split(trimmed[idx+4:], "_")
	if len(parts) != 2 {
		return 0, 0, 0, false
	}
	startLSN, err1 := strconv.ParseUint(parts[0], 10, 64)
	endLSN, err2 := strconv.ParseUint(parts[1], 10, 64)
	if err1 != nil || err2 != nil || endLSN < startLSN {
		return 0, 0, 0, false
	}
	return term, startLSN, endLSN, true
}

// ParseWALSegmentLSNBounds extracts (startLSN, endLSN, ok) from:
//   - "lsn_0000000000000001_0000000000000050.lwal.zst"
//   - "term_00000002_lsn_0000000000000051_0000000000000100.lwal.zst.enc"
func ParseWALSegmentLSNBounds(nameOrKey string) (uint64, uint64, bool) {
	_, startLSN, endLSN, ok := ParseWALSegmentMeta(nameOrKey)
	return startLSN, endLSN, ok
}

func isWALSegmentFilename(name string) bool {
	_, _, ok := ParseWALSegmentLSNBounds(name)
	return ok
}

var errStopPITRTarget = errors.New("pitr target reached")

func replaySingleSegmentRecord(ctx context.Context, eng *Engine, raw []byte, baseLSN uint64, targetTime time.Time, targetLSN uint64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	rec, err := DecodeReplRecord(raw)
	if err != nil {
		return false, err
	}
	if rec.LSN <= baseLSN || rec.LSN <= eng.LastLSN() {
		return false, nil
	}
	if targetLSN > 0 && rec.LSN > targetLSN {
		return false, errStopPITRTarget
	}
	if !targetTime.IsZero() && rec.TimestampNano > targetTime.UTC().UnixNano() {
		return false, errStopPITRTarget
	}
	if _, err := eng.ApplyReplRecordPITR(ctx, raw); err != nil {
		return false, err
	}
	return true, nil
}

func replayPITRSegments(ctx context.Context, eng *Engine, archiveDir string, baseLSN uint64, encKey []byte, targetTime time.Time, targetLSN uint64) (int, error) {
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	type segItem struct {
		path     string
		term     uint64
		startLSN uint64
		endLSN   uint64
		modTime  time.Time
	}
	var segs []segItem
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if tVal, sLSN, eLSN, ok := ParseWALSegmentMeta(entry.Name()); ok && eLSN > baseLSN {
			var mt time.Time
			if fi, fErr := entry.Info(); fErr == nil {
				mt = fi.ModTime()
			}
			segs = append(segs, segItem{
				path:     filepath.Join(archiveDir, entry.Name()),
				term:     tVal,
				startLSN: sLSN,
				endLSN:   eLSN,
				modTime:  mt,
			})
		}
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].startLSN != segs[j].startLSN {
			return segs[i].startLSN < segs[j].startLSN
		}
		if segs[i].endLSN != segs[j].endLSN {
			return segs[i].endLSN < segs[j].endLSN
		}
		if segs[i].term != segs[j].term {
			return segs[i].term > segs[j].term // Prefer higher term on identical LSN range
		}
		return segs[i].modTime.After(segs[j].modTime)
	})
	deduped := make([]segItem, 0, len(segs))
	for _, sg := range segs {
		if len(deduped) > 0 && deduped[len(deduped)-1].startLSN == sg.startLSN && deduped[len(deduped)-1].endLSN == sg.endLSN {
			continue
		}
		deduped = append(deduped, sg)
	}
	segs = deduped

	totalReplayed := 0
	for _, sg := range segs {
		if err := ctx.Err(); err != nil {
			return totalReplayed, err
		}
		streamErr := streamWALArchiveSegmentWithKey(sg.path, encKey, func(raw []byte) error {
			applied, rErr := replaySingleSegmentRecord(ctx, eng, raw, eng.LastLSN(), targetTime, targetLSN)
			if applied {
				totalReplayed++
			}
			return rErr
		})
		if errors.Is(streamErr, errStopPITRTarget) {
			return totalReplayed, nil
		}
		if streamErr != nil {
			return totalReplayed, streamErr
		}
	}
	return totalReplayed, nil
}

func replayS3PITRSegments(ctx context.Context, eng *Engine, client *objstore.Client, clusterID string, baseLSN uint64, encKey []byte, targetTime time.Time, targetLSN uint64) (int, error) {
	walPrefix := client.JoinKey(path.Join("wal", clusterID))
	objs, err := client.ListObjectsV2(ctx, walPrefix)
	if err != nil {
		return 0, err
	}
	type s3Seg struct {
		key      string
		term     uint64
		startLSN uint64
		endLSN   uint64
		modTime  time.Time
	}
	var segs []s3Seg
	for _, o := range objs {
		if tVal, sLSN, eLSN, ok := ParseWALSegmentMeta(o.Key); ok && eLSN > baseLSN {
			segs = append(segs, s3Seg{key: o.Key, term: tVal, startLSN: sLSN, endLSN: eLSN, modTime: o.LastModified})
		}
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].startLSN != segs[j].startLSN {
			return segs[i].startLSN < segs[j].startLSN
		}
		if segs[i].endLSN != segs[j].endLSN {
			return segs[i].endLSN < segs[j].endLSN
		}
		if segs[i].term != segs[j].term {
			return segs[i].term > segs[j].term // Prefer higher term on identical LSN range
		}
		return segs[i].modTime.After(segs[j].modTime)
	})
	deduped := make([]s3Seg, 0, len(segs))
	for _, sg := range segs {
		if len(deduped) > 0 && deduped[len(deduped)-1].startLSN == sg.startLSN && deduped[len(deduped)-1].endLSN == sg.endLSN {
			continue
		}
		deduped = append(deduped, sg)
	}
	segs = deduped

	totalReplayed := 0
	for _, sg := range segs {
		if err := ctx.Err(); err != nil {
			return totalReplayed, err
		}
		rc, _, err := client.GetObject(ctx, sg.key)
		if err != nil {
			return totalReplayed, err
		}
		streamErr := streamWALArchiveSegmentFromReader(rc, encKey, sg.key, func(raw []byte) error {
			applied, rErr := replaySingleSegmentRecord(ctx, eng, raw, eng.LastLSN(), targetTime, targetLSN)
			if applied {
				totalReplayed++
			}
			return rErr
		})
		_ = rc.Close()
		if errors.Is(streamErr, errStopPITRTarget) {
			return totalReplayed, nil
		}
		if streamErr != nil {
			return totalReplayed, streamErr
		}
	}
	return totalReplayed, nil
}

// PruneExpiredWALArchives deletes archived WAL segments older than cutoffTime ONLY when their
// endLSN <= maxPrunableEndLSN (latestVerifiedBackupBaseLSN), guaranteeing zero unrecoverable PITR gaps.
func PruneExpiredWALArchives(ctx context.Context, archiveDir string, client *objstore.Client, clusterID string, cutoffTime time.Time, maxPrunableEndLSN uint64) (int, error) {
	if maxPrunableEndLSN == 0 {
		return 0, nil
	}
	pruned := 0

	if archiveDir != "" {
		if entries, err := os.ReadDir(archiveDir); err == nil {
			for _, entry := range entries {
				if entry.IsDir() || !isWALSegmentFilename(entry.Name()) {
					continue
				}
				_, endLSN, ok := ParseWALSegmentLSNBounds(entry.Name())
				if !ok || endLSN > maxPrunableEndLSN {
					continue
				}
				info, iErr := entry.Info()
				if iErr != nil || !info.ModTime().Before(cutoffTime) {
					continue
				}
				if rmErr := os.Remove(filepath.Join(archiveDir, entry.Name())); rmErr == nil {
					pruned++
				}
			}
		}
	}

	if client != nil && clusterID != "" {
		walPrefix := client.JoinKey(path.Join("wal", clusterID))
		objs, err := client.ListObjectsV2(ctx, walPrefix)
		if err != nil {
			return pruned, err
		}
		for _, o := range objs {
			_, endLSN, ok := ParseWALSegmentLSNBounds(o.Key)
			if !ok || endLSN > maxPrunableEndLSN {
				continue
			}
			if o.LastModified.IsZero() || !o.LastModified.Before(cutoffTime) {
				continue
			}
			if dErr := client.DeleteObject(ctx, o.Key); dErr == nil {
				pruned++
			}
		}
	}
	return pruned, nil
}
