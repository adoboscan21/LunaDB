package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRecordEnvelopeCRC32CAndCorruptionDetection(t *testing.T) {
	payload := []byte("{\"hello\":\"world\",\"n\":9007199254740993}")
	now := time.Now().UTC().UnixNano()
	env := EncodeRecordEnvelope(payload, now, 42)

	decPayload, decTime, decSeq, err := DecodeRecordEnvelope(env)
	if err != nil {
		t.Fatalf("DecodeRecordEnvelope failed: %v", err)
	}
	if !bytes.Equal(decPayload, payload) || decTime != now || decSeq != 42 {
		t.Fatalf("decoded mismatch: payload=%q time=%d seq=%d", decPayload, decTime, decSeq)
	}

	// Flip 1 bit in payload -> MUST fail with ErrCorruptedData
	corrupt := append([]byte(nil), env...)
	corrupt[len(corrupt)-1] ^= 0x01
	if _, _, _, err := DecodeRecordEnvelope(corrupt); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData on 1-bit flip, got %v", err)
	}
}

func TestPebbleEngineLifecycleSnapshotCheckpointAndGuards(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultPebbleOptions(dir)
	opts.CacheSizeBytes = 16 << 20
	opts.MemTableSizeBytes = 4 << 20
	opts.MinFreeDiskBytes = 1024 // low watermark for normal test

	eng, err := OpenPebble(opts)
	if err != nil {
		t.Fatalf("OpenPebble failed: %v", err)
	}

	ctx := context.Background()
	k1 := EncodeDocKey(1, "doc_1")
	v1 := EncodeRecordEnvelope([]byte("payload_1"), time.Now().UTC().UnixNano(), 1)
	k2 := EncodeDocKey(1, "doc_2")
	v2 := EncodeRecordEnvelope([]byte("payload_2"), time.Now().UTC().UnixNano(), 2)

	b := eng.NewBatch(true)
	if err := b.Set(k1, v1); err != nil {
		t.Fatalf("batch.Set k1 failed: %v", err)
	}
	if err := b.Set(k2, v2); err != nil {
		t.Fatalf("batch.Set k2 failed: %v", err)
	}
	// Indexed batch RYW before commit
	if got, found, err := b.Get(k1); err != nil || !found || !bytes.Equal(got, v1) {
		t.Fatalf("indexed batch Get failed: found=%v err=%v", found, err)
	}
	if err := b.Commit(ctx, SyncDurable); err != nil {
		t.Fatalf("batch.Commit failed: %v", err)
	}
	_ = b.Close()

	// Take Snapshot before deleting k2 -> Snapshot MUST still see k2 (SI isolation!)
	snap, err := eng.NewSnapshot(ctx)
	if err != nil {
		t.Fatalf("NewSnapshot failed: %v", err)
	}
	defer snap.Close()

	bDel := eng.NewBatch(false)
	_ = bDel.Delete(k2)
	if err := bDel.Commit(ctx, SyncDurable); err != nil {
		t.Fatalf("delete commit failed: %v", err)
	}
	_ = bDel.Close()

	if _, found, err := eng.Get(ctx, k2); err != nil || found {
		t.Fatalf("expected k2 deleted in live DB, got found=%v err=%v", found, err)
	}
	if got, found, err := snap.Get(ctx, k2); err != nil || !found || !bytes.Equal(got, v2) {
		t.Fatalf("expected snapshot to still observe k2, got found=%v err=%v", found, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close failed: %v", err)
	}

	// Test Checkpoint + TarZstd Archive + Verify & Extract
	ckptTmp := filepath.Join(t.TempDir(), "ckpt")
	res, err := eng.Checkpoint(ctx, ckptTmp)
	if err != nil || res.FileCount == 0 {
		t.Fatalf("Checkpoint failed: res=%+v err=%v", res, err)
	}
	archivePath := filepath.Join(t.TempDir(), "backup.tar.zst")
	manifest, err := ArchiveDirTarZstd(ckptTmp, archivePath, eng.ClusterID(), 10)
	if err != nil || manifest.BaseLSN != 10 {
		t.Fatalf("ArchiveDirTarZstd failed: manifest=%+v err=%v", manifest, err)
	}
	_ = os.RemoveAll(ckptTmp)

	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatalf("open archive failed: %v", err)
	}
	extractDir := filepath.Join(t.TempDir(), "extracted")
	extManifest, err := ExtractAndVerifyTarZstd(f, extractDir)
	_ = f.Close()
	if err != nil || extManifest.BaseLSN != 10 {
		t.Fatalf("ExtractAndVerifyTarZstd failed: %v", err)
	}

	// Test DeleteRange O(1)
	start, end := CollectionDataRange(1)
	bRange := eng.NewBatch(false)
	_ = bRange.DeleteRange(start, end)
	if err := bRange.Commit(ctx, SyncDurable); err != nil {
		t.Fatalf("DeleteRange commit failed: %v", err)
	}
	_ = bRange.Close()
	if _, found, _ := eng.Get(ctx, k1); found {
		t.Fatalf("expected k1 deleted by DeleteRange")
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Test ENOSPC watermark guard (set unreachable MinFreeDiskBytes)
	enospcOpts := DefaultPebbleOptions(dir)
	enospcOpts.MinFreeDiskBytes = ^uint64(0) // MaxUint64 -> always constrained
	eng2, err := OpenPebble(enospcOpts)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()
	bFail := eng2.NewBatch(false)
	_ = bFail.Set(k1, v1)
	if err := bFail.Commit(ctx, SyncDurable); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("expected ErrDiskFull when free disk < MinFreeDiskBytes, got %v", err)
	}
	_ = bFail.Close()
}

func TestOpenPebbleRejectsLegacyV1DirectoryCleanly(t *testing.T) {
	legacyDir := t.TempDir()
	// Simulate v1 bbolt system_metadata.json (no engine="pebble", format_version=0)
	metaPath := filepath.Join(legacyDir, "system_metadata.json")
	if err := os.WriteFile(metaPath, []byte(`{"num_shards": 16}`), 0640); err != nil {
		t.Fatal(err)
	}
	_, err := OpenPebble(DefaultPebbleOptions(legacyDir))
	if !errors.Is(err, ErrIncompatibleFormat) {
		t.Fatalf("expected ErrIncompatibleFormat for v1 metadata, got %v", err)
	}
	// Ensure legacy file was untouched
	raw, _ := os.ReadFile(metaPath)
	if string(raw) != `{"num_shards": 16}` {
		t.Fatalf("legacy system_metadata.json was modified!")
	}
}
