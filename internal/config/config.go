package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds application-wide configuration for LunaDB v2.
type Config struct {
	Port                 string
	DataDir              string
	ShutdownTimeout      time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	IdleTimeout          time.Duration
	TLSHandshakeTimeout  time.Duration
	WorkerPoolSize       int
	DefaultRootPassword  string
	DefaultAdminPassword string
	RestoreFile          string
	RestoreTargetTime    string
	RestoreTargetLSN     uint64
	LogLevel             slog.Level

	// Pebble v2 Storage Engine parameters
	CacheSizeMB    int64
	MemTableSizeMB int64
	MaxOpenFiles   int
	MinFreeDiskMB  uint64

	// Query Budget & Observability
	MaxQueryMemoryMB   int64
	MaxQueryDuration   time.Duration
	SlowQueryThreshold time.Duration
	MetricsAddr        string
	LogMaxSizeMB       int64
	LogMaxBackups      int

	// Fast-Auth / Token settings
	AuthCacheTTL time.Duration
	TokenSecret  string

	// Replication & PITR
	Role                   string
	ReplEnabled            bool
	PrimaryAddr            string
	ReplUser               string
	ReplPassword           string
	ReplSyncMode           string
	ReplSyncTimeout        time.Duration
	ReplCertPath           string
	ReplInsecureSkipVerify bool
	WALArchiveDir          string
}

// NewDefaultConfig creates a Config struct with production-sensible default values.
func NewDefaultConfig() Config {
	return Config{
		Port:                 ":5876",
		DataDir:              "data",
		ShutdownTimeout:      10 * time.Second,
		ReadTimeout:          30 * time.Second,
		WriteTimeout:         30 * time.Second,
		IdleTimeout:          5 * time.Minute,
		TLSHandshakeTimeout:  10 * time.Second,
		WorkerPoolSize:       100,
		DefaultRootPassword:  "rootpass",
		DefaultAdminPassword: "adminpass",
		LogLevel:             slog.LevelInfo,

		CacheSizeMB:    256,
		MemTableSizeMB: 64,
		MaxOpenFiles:   1000,
		MinFreeDiskMB:  512,

		MaxQueryMemoryMB:   64,
		MaxQueryDuration:   30 * time.Second,
		SlowQueryThreshold: 100 * time.Millisecond,
		MetricsAddr:        "",
		LogMaxSizeMB:       100,
		LogMaxBackups:      5,

		AuthCacheTTL: 5 * time.Minute,
		TokenSecret:  "",

		Role:            "primary",
		ReplEnabled:     false,
		ReplSyncMode:    "async",
		ReplSyncTimeout: 5 * time.Second,
		ReplCertPath:    "certificates/server.crt",
	}
}

// LoadConfig loads configuration with precedence: Environment > Defaults.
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

	if dataDirEnv := os.Getenv("LUNADB_DATA_DIR"); dataDirEnv != "" {
		cfg.DataDir = dataDirEnv
	}

	if rootPassEnv := os.Getenv("LUNADB_ROOT_PASSWORD"); rootPassEnv != "" {
		cfg.DefaultRootPassword = rootPassEnv
	} else {
		slog.Warn("LUNADB_ROOT_PASSWORD not set; using default bootstrap password for initial setup")
	}

	if adminPassEnv := os.Getenv("LUNADB_ADMIN_PASSWORD"); adminPassEnv != "" {
		cfg.DefaultAdminPassword = adminPassEnv
	} else {
		slog.Warn("LUNADB_ADMIN_PASSWORD not set; using default bootstrap password for initial setup")
	}

	overridePositiveInt("LUNADB_WORKER_POOL_SIZE", &cfg.WorkerPoolSize)
	overridePositiveInt64("LUNADB_CACHE_SIZE_MB", &cfg.CacheSizeMB)
	overridePositiveInt64("LUNADB_MEMTABLE_SIZE_MB", &cfg.MemTableSizeMB)
	overridePositiveInt("LUNADB_MAX_OPEN_FILES", &cfg.MaxOpenFiles)
	overrideNonNegativeUint64("LUNADB_MIN_FREE_DISK_MB", &cfg.MinFreeDiskMB)
	overridePositiveInt64("LUNADB_MAX_QUERY_MEMORY_MB", &cfg.MaxQueryMemoryMB)
	overridePositiveInt64("LUNADB_LOG_MAX_SIZE_MB", &cfg.LogMaxSizeMB)
	overridePositiveInt("LUNADB_LOG_MAX_BACKUPS", &cfg.LogMaxBackups)

	if restoreEnv := os.Getenv("LUNADB_RESTORE_FILE"); restoreEnv != "" {
		cfg.RestoreFile = restoreEnv
		slog.Info("Boot-time restore file configured", "file", restoreEnv)
	}
	if v := os.Getenv("LUNADB_RESTORE_TARGET_TIME"); v != "" {
		cfg.RestoreTargetTime = v
	}
	overrideNonNegativeUint64("LUNADB_RESTORE_TARGET_LSN", &cfg.RestoreTargetLSN)

	if v := os.Getenv("LUNADB_METRICS_ADDR"); v != "" {
		cfg.MetricsAddr = v
	}
	if v := os.Getenv("LUNADB_TOKEN_SECRET"); v != "" {
		cfg.TokenSecret = v
	}

	if roleEnv := strings.ToLower(strings.TrimSpace(os.Getenv("LUNADB_ROLE"))); roleEnv != "" {
		if roleEnv == "primary" || roleEnv == "replica" {
			cfg.Role = roleEnv
		} else {
			slog.Warn("Invalid LUNADB_ROLE, keeping default", "value", roleEnv, "default", cfg.Role)
		}
	}
	overrideBool("LUNADB_REPL_ENABLED", &cfg.ReplEnabled)
	if v := os.Getenv("LUNADB_PRIMARY_ADDR"); v != "" {
		cfg.PrimaryAddr = v
	}
	if v := os.Getenv("LUNADB_REPL_USER"); v != "" {
		cfg.ReplUser = v
	}
	if v := os.Getenv("LUNADB_REPL_PASSWORD"); v != "" {
		cfg.ReplPassword = v
	}
	if modeEnv := strings.ToLower(strings.TrimSpace(os.Getenv("LUNADB_REPL_SYNC_MODE"))); modeEnv != "" {
		if modeEnv == "async" || modeEnv == "semi_sync" {
			cfg.ReplSyncMode = modeEnv
		} else {
			slog.Warn("Invalid LUNADB_REPL_SYNC_MODE, keeping default", "value", modeEnv, "default", cfg.ReplSyncMode)
		}
	}
	if v := os.Getenv("LUNADB_REPL_CERT_PATH"); v != "" {
		cfg.ReplCertPath = v
	}
	overrideBool("LUNADB_REPL_INSECURE_SKIP_VERIFY", &cfg.ReplInsecureSkipVerify)
	if v := os.Getenv("LUNADB_WAL_ARCHIVE_DIR"); v != "" {
		cfg.WALArchiveDir = v
	}

	overrideDuration("LUNADB_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout)
	overrideDuration("LUNADB_READ_TIMEOUT", &cfg.ReadTimeout)
	overrideDuration("LUNADB_WRITE_TIMEOUT", &cfg.WriteTimeout)
	overrideDuration("LUNADB_IDLE_TIMEOUT", &cfg.IdleTimeout)
	overrideDuration("LUNADB_TLS_HANDSHAKE_TIMEOUT", &cfg.TLSHandshakeTimeout)
	overrideDuration("LUNADB_MAX_QUERY_DURATION", &cfg.MaxQueryDuration)
	overrideDuration("LUNADB_SLOW_QUERY_THRESHOLD", &cfg.SlowQueryThreshold)
	overrideDuration("LUNADB_AUTH_CACHE_TTL", &cfg.AuthCacheTTL)
	overrideDuration("LUNADB_REPL_SYNC_TIMEOUT", &cfg.ReplSyncTimeout)
}

func overridePositiveInt(envKey string, target *int) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if i, err := strconv.Atoi(envVal); err == nil && i > 0 {
			*target = i
		} else {
			slog.Warn("Invalid positive integer in env var, keeping default", "key", envKey, "value", envVal, "default", *target)
		}
	}
}

func overridePositiveInt64(envKey string, target *int64) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if i, err := strconv.ParseInt(envVal, 10, 64); err == nil && i > 0 {
			*target = i
		} else {
			slog.Warn("Invalid positive integer in env var, keeping default", "key", envKey, "value", envVal, "default", *target)
		}
	}
}

func overrideNonNegativeUint64(envKey string, target *uint64) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if i, err := strconv.ParseUint(envVal, 10, 64); err == nil {
			*target = i
		} else {
			slog.Warn("Invalid non-negative integer in env var, keeping default", "key", envKey, "value", envVal, "default", *target)
		}
	}
}

func overrideBool(envKey string, target *bool) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if b, err := strconv.ParseBool(strings.TrimSpace(envVal)); err == nil {
			*target = b
		} else {
			slog.Warn("Invalid boolean in env var, keeping default", "key", envKey, "value", envVal, "default", *target)
		}
	}
}

func overrideDuration(envKey string, target *time.Duration) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if d, err := time.ParseDuration(envVal); err == nil && d > 0 {
			*target = d
			slog.Info("Overriding duration from environment", "key", envKey, "value", envVal)
		} else {
			slog.Warn("Invalid positive duration format in env var", "key", envKey, "value", envVal)
		}
	}
}
