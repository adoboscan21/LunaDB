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
