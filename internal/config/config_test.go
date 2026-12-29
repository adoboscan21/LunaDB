package config

import (
	"log/slog"
	"testing"
	"time"
)

func TestLoadConfigAndEnvOverrides(t *testing.T) {
	t.Setenv("LUNADB_PORT", "127.0.0.1:15876")
	t.Setenv("LUNADB_WORKER_POOL_SIZE", "abc") // invalid -> must keep default 100
	t.Setenv("LUNADB_LOG_LEVEL", "warn")
	t.Setenv("LUNADB_SHUTDOWN_TIMEOUT", "25s")
	t.Setenv("LUNADB_IDLE_TIMEOUT", "invalid") // invalid -> must keep default 5m
	t.Setenv("LUNADB_CACHE_SIZE_MB", "512")
	t.Setenv("LUNADB_MEMTABLE_SIZE_MB", "128")
	t.Setenv("LUNADB_MIN_FREE_DISK_MB", "0")
	t.Setenv("LUNADB_MAX_QUERY_MEMORY_MB", "96")
	t.Setenv("LUNADB_MAX_QUERY_DURATION", "15s")
	t.Setenv("LUNADB_ROLE", "replica")
	t.Setenv("LUNADB_REPL_ENABLED", "true")
	t.Setenv("LUNADB_REPL_SYNC_MODE", "semi_sync")
	t.Setenv("LUNADB_METRICS_ADDR", "127.0.0.1:9100")

	cfg := LoadConfig()
	if cfg.Port != "127.0.0.1:15876" {
		t.Fatalf("expected overridden port, got %q", cfg.Port)
	}
	if cfg.WorkerPoolSize != 100 {
		t.Fatalf("expected invalid LUNADB_WORKER_POOL_SIZE to keep default 100, got %d", cfg.WorkerPoolSize)
	}
	if cfg.LogLevel != slog.LevelWarn {
		t.Fatalf("expected LogLevel=Warn, got %v", cfg.LogLevel)
	}
	if cfg.ShutdownTimeout != 25*time.Second {
		t.Fatalf("expected ShutdownTimeout=25s, got %v", cfg.ShutdownTimeout)
	}
	if cfg.IdleTimeout != 5*time.Minute {
		t.Fatalf("expected invalid LUNADB_IDLE_TIMEOUT to keep default 5m, got %v", cfg.IdleTimeout)
	}
	if cfg.CacheSizeMB != 512 || cfg.MemTableSizeMB != 128 || cfg.MinFreeDiskMB != 0 {
		t.Fatalf("unexpected storage config: cache=%d memtable=%d minFree=%d", cfg.CacheSizeMB, cfg.MemTableSizeMB, cfg.MinFreeDiskMB)
	}
	if cfg.MaxQueryMemoryMB != 96 || cfg.MaxQueryDuration != 15*time.Second {
		t.Fatalf("unexpected query config: mem=%d dur=%v", cfg.MaxQueryMemoryMB, cfg.MaxQueryDuration)
	}
	if cfg.Role != "replica" || !cfg.ReplEnabled || cfg.ReplSyncMode != "semi_sync" {
		t.Fatalf("unexpected replication config: role=%s enabled=%v mode=%s", cfg.Role, cfg.ReplEnabled, cfg.ReplSyncMode)
	}
	if cfg.MetricsAddr != "127.0.0.1:9100" {
		t.Fatalf("expected MetricsAddr=127.0.0.1:9100, got %q", cfg.MetricsAddr)
	}
}

func TestMemoryProfileAndPreHashedBootstrapPasswords(t *testing.T) {
	validHash := "$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy"
	t.Setenv("LUNADB_ROOT_PASSWORD_HASH", validHash)
	t.Setenv("LUNADB_ADMIN_PASSWORD_HASH", "invalid-prefix")
	t.Setenv("LUNADB_MEMORY_PROFILE", "low")
	t.Setenv("LUNADB_CACHE_SIZE_MB", "24") // Explicit override must win over low profile default (16)

	cfg := LoadConfig()
	if cfg.DefaultRootPasswordHash != validHash {
		t.Fatalf("expected valid root password hash to load, got %q", cfg.DefaultRootPasswordHash)
	}
	if cfg.DefaultAdminPasswordHash != "" {
		t.Fatalf("expected invalid admin password hash to be rejected, got %q", cfg.DefaultAdminPasswordHash)
	}
	if cfg.MemoryProfile != "low" {
		t.Fatalf("expected MemoryProfile=low, got %q", cfg.MemoryProfile)
	}
	if cfg.CacheSizeMB != 24 || cfg.MemTableSizeMB != 8 || cfg.MaxOpenFiles != 256 || cfg.MaxQueryMemoryMB != 16 {
		t.Fatalf("unexpected low profile settings: cache=%d mem=%d files=%d qmem=%d",
			cfg.CacheSizeMB, cfg.MemTableSizeMB, cfg.MaxOpenFiles, cfg.MaxQueryMemoryMB)
	}
}

func TestV33HybridWANAndDualListenerConfig(t *testing.T) {
	t.Setenv("LUNADB_REPL_HOT_WINDOW_MAX_MB", "512")
	t.Setenv("LUNADB_REPL_SNAPSHOT_MAX_MBPS", "12")
	t.Setenv("LUNADB_WAL_ARCHIVE_MAX_MB", "2048")
	t.Setenv("LUNADB_REPLICA_WAL_ARCHIVE", "true")
	t.Setenv("LUNADB_REPL_MAX_BACKOFF", "25s")
	t.Setenv("LUNADB_PROXY_SOCKET", "/run/lunadb/proxy.sock")

	cfg := LoadConfig()
	if cfg.ReplHotWindowMaxMB != 512 || cfg.ReplSnapshotMaxMBps != 12 || cfg.WALArchiveMaxMB != 2048 {
		t.Fatalf("unexpected hybrid WAL config: hotMB=%d snapMBps=%d archMB=%d",
			cfg.ReplHotWindowMaxMB, cfg.ReplSnapshotMaxMBps, cfg.WALArchiveMaxMB)
	}
	if !cfg.ReplicaWALArchive {
		t.Fatal("expected ReplicaWALArchive=true")
	}
	if cfg.ReplMaxBackoff != 25*time.Second {
		t.Fatalf("expected ReplMaxBackoff=25s, got %v", cfg.ReplMaxBackoff)
	}
	if cfg.ProxySocket != "/run/lunadb/proxy.sock" {
		t.Fatalf("expected ProxySocket=/run/lunadb/proxy.sock, got %q", cfg.ProxySocket)
	}
}
