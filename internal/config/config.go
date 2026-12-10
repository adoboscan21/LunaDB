package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds application-wide configuration.
type Config struct {
	Port                 string
	ShutdownTimeout      time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	IdleTimeout          time.Duration
	TLSHandshakeTimeout  time.Duration
	WorkerPoolSize       int
	NumShards            int
	DefaultRootPassword  string
	DefaultAdminPassword string
	RestoreFile          string
	LogLevel             slog.Level
}

// NewDefaultConfig creates a Config struct with sensible default values.
func NewDefaultConfig() Config {
	return Config{
		Port:                 ":5876",
		ShutdownTimeout:      10 * time.Second,
		ReadTimeout:          30 * time.Second,
		WriteTimeout:         30 * time.Second,
		IdleTimeout:          5 * time.Minute,
		TLSHandshakeTimeout:  10 * time.Second,
		WorkerPoolSize:       100,
		NumShards:            16,
		DefaultRootPassword:  "rootpass",
		DefaultAdminPassword: "adminpass",
		LogLevel:             slog.LevelInfo,
	}
}

// LoadConfig loads configuration with a clear precedence: Environment > Defaults.
func LoadConfig() Config {
	cfg := NewDefaultConfig()
	applyEnvConfig(&cfg)
	return cfg
}

// ParseLogLevel converts a level name into a slog.Level.
func ParseLogLevel(raw string) (slog.Level, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, true
	case "info":
		return slog.LevelInfo, true
	case "warn", "warning":
		return slog.LevelWarn, true
	case "error":
		return slog.LevelError, true
	default:
		return slog.LevelInfo, false
	}
}

// applyEnvConfig overrides config values from environment variables.
func applyEnvConfig(cfg *Config) {
	if logLevelEnv := os.Getenv("LUNADB_LOG_LEVEL"); logLevelEnv != "" {
		if lvl, ok := ParseLogLevel(logLevelEnv); ok {
			cfg.LogLevel = lvl
		} else {
			slog.Warn("Invalid LUNADB_LOG_LEVEL value, keeping default", "value", logLevelEnv)
		}
	}

	if portEnv := os.Getenv("LUNADB_PORT"); portEnv != "" {
		cfg.Port = portEnv
		slog.Info("Overriding Port from environment", "value", portEnv)
	}

	if numShardsEnv := os.Getenv("LUNADB_NUM_SHARDS"); numShardsEnv != "" {
		if i, err := strconv.Atoi(numShardsEnv); err == nil && i > 0 {
			cfg.NumShards = i
		} else {
			slog.Warn("Invalid positive integer in LUNADB_NUM_SHARDS, keeping default", "value", numShardsEnv, "default", cfg.NumShards)
		}
	}

	if rootPassEnv := os.Getenv("LUNADB_ROOT_PASSWORD"); rootPassEnv != "" {
		cfg.DefaultRootPassword = rootPassEnv
	} else {
		// TODO(security): En despliegues de producción utilice un gestor de secretos (KMS/Vault) o defina LUNADB_ROOT_PASSWORD explícitamente.
		slog.Warn("LUNADB_ROOT_PASSWORD not set; using default bootstrap password for initial setup")
	}

	if adminPassEnv := os.Getenv("LUNADB_ADMIN_PASSWORD"); adminPassEnv != "" {
		cfg.DefaultAdminPassword = adminPassEnv
	} else {
		// TODO(security): En despliegues de producción utilice un gestor de secretos (KMS/Vault) o defina LUNADB_ADMIN_PASSWORD explícitamente.
		slog.Warn("LUNADB_ADMIN_PASSWORD not set; using default bootstrap password for initial setup")
	}

	if workerPoolEnv := os.Getenv("LUNADB_WORKER_POOL_SIZE"); workerPoolEnv != "" {
		if i, err := strconv.Atoi(workerPoolEnv); err == nil && i > 0 {
			cfg.WorkerPoolSize = i
		} else {
			slog.Warn("Invalid positive integer in LUNADB_WORKER_POOL_SIZE, keeping default", "value", workerPoolEnv, "default", cfg.WorkerPoolSize)
		}
	}

	if restoreEnv := os.Getenv("LUNADB_RESTORE_FILE"); restoreEnv != "" {
		cfg.RestoreFile = restoreEnv
		slog.Info("Boot-time restore file configured", "file", restoreEnv)
	}

	overrideDuration("LUNADB_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout)
	overrideDuration("LUNADB_READ_TIMEOUT", &cfg.ReadTimeout)
	overrideDuration("LUNADB_WRITE_TIMEOUT", &cfg.WriteTimeout)
	overrideDuration("LUNADB_IDLE_TIMEOUT", &cfg.IdleTimeout)
	overrideDuration("LUNADB_TLS_HANDSHAKE_TIMEOUT", &cfg.TLSHandshakeTimeout)
}

func overrideDuration(envKey string, target *time.Duration) {
	envVal := os.Getenv(envKey)
	if envVal != "" {
		if d, err := time.ParseDuration(envVal); err == nil && d > 0 {
			*target = d
			slog.Info("Overriding duration from environment", "key", envKey, "value", envVal)
		} else {
			slog.Warn("Invalid positive duration format in env var", "key", envKey, "value", envVal)
		}
	}
}
