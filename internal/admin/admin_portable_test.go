package admin

import (
	"os"
	"path/filepath"
	"testing"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestResolveSafeCheckpointDirBlocksTraversal(t *testing.T) {
	tmpDir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cs := &ControlServer{
		cfg: ControlConfig{
			CheckpointBaseDir: filepath.Join(tmpDir, "tmp"),
		},
	}
	eng := store.GetEngine()

	// Valid auto-generated and relative paths must succeed inside <DataDir>/tmp
	autoDir, err := cs.resolveSafeCheckpointDir(eng, "")
	if err != nil || autoDir == "" {
		t.Fatalf("expected auto-generated checkpoint dir to succeed, got %q err=%v", autoDir, err)
	}
	relDir, err := cs.resolveSafeCheckpointDir(eng, "branch_snap_1")
	if err != nil {
		t.Fatalf("expected clean relative checkpoint dir to succeed, got %v", err)
	}
	_ = os.MkdirAll(relDir, 0750)
	// Existing directory must be rejected
	if _, err := cs.resolveSafeCheckpointDir(eng, "branch_snap_1"); err == nil {
		t.Fatalf("expected existing checkpoint dir to be rejected")
	}

	// Path traversal attempts must all be rejected!
	for _, bad := range []string{".", "..", "../escape", "../../etc/passwd", filepath.Join(tmpDir, "outside")} {
		if got, err := cs.resolveSafeCheckpointDir(eng, bad); err == nil {
			t.Fatalf("expected traversal path %q to be rejected, got %q", bad, got)
		}
	}
}
