package config

import (
	"log/slog"
	"testing"
	"time"
)

func TestLoadConfigAndEnvOverrides(t *testing.T) {
	t.Setenv("LUNADB_PORT", "127.0.0.1:15876")
	t.Setenv("LUNADB_NUM_SHARDS", "-5")         // invalid -> must keep default 16
	t.Setenv("LUNADB_WORKER_POOL_SIZE", "abc")  // invalid -> must keep default 100
	t.Setenv("LUNADB_LOG_LEVEL", "warn")
	t.Setenv("LUNADB_SHUTDOWN_TIMEOUT", "25s")
	t.Setenv("LUNADB_IDLE_TIMEOUT", "invalid")  // invalid -> must keep default 5m

	cfg := LoadConfig()
	if cfg.Port != "127.0.0.1:15876" {
		t.Fatalf("expected overridden port, got %q", cfg.Port)
	}
	if cfg.NumShards != 16 {
		t.Fatalf("expected invalid LUNADB_NUM_SHARDS to keep default 16, got %d", cfg.NumShards)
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
}
