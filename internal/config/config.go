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
	Port                     string
	DataDir                  string
	LogDir                   string
	ShutdownTimeout          time.Duration
	ReadTimeout              time.Duration
	WriteTimeout             time.Duration
	IdleTimeout              time.Duration
	TLSHandshakeTimeout      time.Duration
	WorkerPoolSize           int
	DefaultRootPassword      string
	DefaultAdminPassword     string
	DefaultRootPasswordHash  string
	DefaultAdminPasswordHash string
	MemoryProfile            string
	RestoreFile              string
	RestoreTargetTime        string
	RestoreTargetLSN         uint64
	RestoreExitAfter         bool
	RestoreNewClusterID      string
	LogLevel                 slog.Level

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

	// Fast-Auth / Token & Proxy Security settings
	AuthCacheTTL      time.Duration
	TokenSecret       string
	TrustedProxyCIDRs string
	DisableRemoteRoot bool

	// Local Open Core Admin Socket & HA Lease Fencing
	AdminSocket       string
	CheckpointBaseDir string
	LeaseRequired     bool

	// Replication & PITR (Local + S3/R2 Object Storage)
	Role                   string
	ReplEnabled            bool
	PrimaryAddr            string
	ReplUser               string
	ReplPassword           string
	ReplSyncMode           string
	ReplMinSyncReplicas    int
	ReplSyncTimeout        time.Duration
	ReplCertPath           string
	ReplServerName         string
	ReplInsecureSkipVerify bool
	ReplHotWindowRecords   int
	ReplHotWindowMaxMB     int64
	ReplSnapshotMaxMBps    int64
	ReplMaxBackoff         time.Duration
	WALArchiveDir          string
	WALArchiveMaxMB        int64
	ReplicaWALArchive      bool
	WALRetentionHours      int
	ProxySocket            string
	S3Endpoint             string
	S3Region               string
	S3Bucket               string
	S3Prefix               string
	S3AccessKey            string
	S3SecretKey            string
	S3ForcePathStyle       bool
	BackupEncryptionKey    string
	RestoreS3Key           string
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
		MemoryProfile:        "balanced",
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

		Role:              "primary",
		ReplEnabled:       false,
		ReplSyncMode:         "async",
		ReplMinSyncReplicas:  1,
		ReplSyncTimeout:      5 * time.Second,
		ReplCertPath:         "certificates/server.crt",
		ReplHotWindowRecords: 16384,
		ReplHotWindowMaxMB:   32,
		ReplMaxBackoff:       5 * time.Second,
		WALRetentionHours:    168, // 7 days default (0 disables automatic pruning)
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
	if logDirEnv := strings.TrimSpace(os.Getenv("LUNADB_LOG_DIR")); logDirEnv != "" {
		cfg.LogDir = logDirEnv
	}

	if rootHashEnv := strings.TrimSpace(os.Getenv("LUNADB_ROOT_PASSWORD_HASH")); rootHashEnv != "" {
		if strings.HasPrefix(rootHashEnv, "$2a$") || strings.HasPrefix(rootHashEnv, "$2b$") {
			cfg.DefaultRootPasswordHash = rootHashEnv
		} else {
			slog.Warn("Invalid LUNADB_ROOT_PASSWORD_HASH prefix (must start with $2a$ or $2b$); falling back to password")
		}
	}
	if rootPassEnv := os.Getenv("LUNADB_ROOT_PASSWORD"); rootPassEnv != "" {
		cfg.DefaultRootPassword = rootPassEnv
	} else if cfg.DefaultRootPasswordHash == "" {
		slog.Warn("LUNADB_ROOT_PASSWORD not set; using default bootstrap password for initial setup")
	}

	if adminHashEnv := strings.TrimSpace(os.Getenv("LUNADB_ADMIN_PASSWORD_HASH")); adminHashEnv != "" {
		if strings.HasPrefix(adminHashEnv, "$2a$") || strings.HasPrefix(adminHashEnv, "$2b$") {
			cfg.DefaultAdminPasswordHash = adminHashEnv
		} else {
			slog.Warn("Invalid LUNADB_ADMIN_PASSWORD_HASH prefix (must start with $2a$ or $2b$); falling back to password")
		}
	}
	if adminPassEnv := os.Getenv("LUNADB_ADMIN_PASSWORD"); adminPassEnv != "" {
		cfg.DefaultAdminPassword = adminPassEnv
	} else if cfg.DefaultAdminPasswordHash == "" {
		slog.Warn("LUNADB_ADMIN_PASSWORD not set; using default bootstrap password for initial setup")
	}

	// Memory profile preset ("low" | "balanced" | "high") applied BEFORE explicit MiB overrides.
	if profEnv := strings.ToLower(strings.TrimSpace(os.Getenv("LUNADB_MEMORY_PROFILE"))); profEnv != "" {
		switch profEnv {
		case "low":
			cfg.MemoryProfile = "low"
			cfg.CacheSizeMB = 16
			cfg.MemTableSizeMB = 8
			cfg.MaxOpenFiles = 256
			cfg.MaxQueryMemoryMB = 16
			cfg.MinFreeDiskMB = 64
			cfg.ReplHotWindowRecords = 2048
		case "balanced":
			cfg.MemoryProfile = "balanced"
			cfg.CacheSizeMB = 64
			cfg.MemTableSizeMB = 16
			cfg.ReplHotWindowRecords = 16384
		case "high":
			cfg.MemoryProfile = "high"
			cfg.CacheSizeMB = 256
			cfg.MemTableSizeMB = 32
			cfg.ReplHotWindowRecords = 65536
		default:
			slog.Warn("Invalid LUNADB_MEMORY_PROFILE value (allowed: low, balanced, high), keeping balanced", "value", profEnv)
		}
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
	overrideBool("LUNADB_RESTORE_EXIT_AFTER", &cfg.RestoreExitAfter)
	if v := strings.TrimSpace(os.Getenv("LUNADB_RESTORE_NEW_CLUSTER_ID")); v != "" {
		cfg.RestoreNewClusterID = v
	}

	if v := os.Getenv("LUNADB_METRICS_ADDR"); v != "" {
		cfg.MetricsAddr = v
	}
	if v := os.Getenv("LUNADB_TOKEN_SECRET"); v != "" {
		cfg.TokenSecret = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_TRUSTED_PROXY_CIDRS")); v != "" {
		cfg.TrustedProxyCIDRs = v
	}
	overrideBool("LUNADB_DISABLE_REMOTE_ROOT", &cfg.DisableRemoteRoot)
	if v := strings.TrimSpace(os.Getenv("LUNADB_ADMIN_SOCKET")); v != "" {
		cfg.AdminSocket = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_PROXY_SOCKET")); v != "" {
		cfg.ProxySocket = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_CHECKPOINT_BASE_DIR")); v != "" {
		cfg.CheckpointBaseDir = v
	}
	overrideBool("LUNADB_LEASE_REQUIRED", &cfg.LeaseRequired)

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
		if modeEnv == "async" || modeEnv == "semi_sync" || modeEnv == "strict_sync" {
			cfg.ReplSyncMode = modeEnv
		} else {
			slog.Warn("Invalid LUNADB_REPL_SYNC_MODE, keeping default", "value", modeEnv, "default", cfg.ReplSyncMode)
		}
	}
	overridePositiveInt("LUNADB_REPL_MIN_SYNC_REPLICAS", &cfg.ReplMinSyncReplicas)
	overridePositiveInt("LUNADB_REPL_SYNC_MIN_REPLICAS", &cfg.ReplMinSyncReplicas)
	if cfg.ReplMinSyncReplicas < 1 {
		cfg.ReplMinSyncReplicas = 1
	}
	if v := os.Getenv("LUNADB_REPL_CERT_PATH"); v != "" {
		cfg.ReplCertPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_REPL_SERVER_NAME")); v != "" {
		cfg.ReplServerName = v
	}
	overrideBool("LUNADB_REPL_INSECURE_SKIP_VERIFY", &cfg.ReplInsecureSkipVerify)
	overridePositiveInt("LUNADB_REPL_HOT_WINDOW_RECORDS", &cfg.ReplHotWindowRecords)
	overridePositiveInt64("LUNADB_REPL_HOT_WINDOW_MAX_MB", &cfg.ReplHotWindowMaxMB)
	overrideNonNegativeInt64("LUNADB_REPL_SNAPSHOT_MAX_MBPS", &cfg.ReplSnapshotMaxMBps)
	overrideNonNegativeInt64("LUNADB_WAL_ARCHIVE_MAX_MB", &cfg.WALArchiveMaxMB)
	overrideBool("LUNADB_REPLICA_WAL_ARCHIVE", &cfg.ReplicaWALArchive)
	overrideDuration("LUNADB_REPL_MAX_BACKOFF", &cfg.ReplMaxBackoff)
	if cfg.ReplMaxBackoff < 200*time.Millisecond {
		cfg.ReplMaxBackoff = 200 * time.Millisecond
	}
	if cfg.ReplMaxBackoff > 60*time.Second {
		cfg.ReplMaxBackoff = 60 * time.Second
	}
	if v := os.Getenv("LUNADB_WAL_ARCHIVE_DIR"); v != "" {
		cfg.WALArchiveDir = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_WAL_RETENTION_HOURS")); v != "" {
		if hrs, err := strconv.Atoi(v); err == nil && hrs >= 0 {
			cfg.WALRetentionHours = hrs
		} else {
			slog.Warn("Invalid non-negative integer in LUNADB_WAL_RETENTION_HOURS, keeping default", "value", v, "default", cfg.WALRetentionHours)
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_ENDPOINT")); v != "" {
		cfg.S3Endpoint = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_REGION")); v != "" {
		cfg.S3Region = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_BUCKET")); v != "" {
		cfg.S3Bucket = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_PREFIX")); v != "" {
		cfg.S3Prefix = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_ACCESS_KEY")); v != "" {
		cfg.S3AccessKey = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_S3_SECRET_KEY")); v != "" {
		cfg.S3SecretKey = v
	}
	overrideBool("LUNADB_S3_FORCE_PATH_STYLE", &cfg.S3ForcePathStyle)
	if v := strings.TrimSpace(os.Getenv("LUNADB_BACKUP_ENCRYPTION_KEY")); v != "" {
		cfg.BackupEncryptionKey = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_RESTORE_S3_KEY")); v != "" {
		cfg.RestoreS3Key = v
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

func overrideNonNegativeInt64(envKey string, target *int64) {
	if envVal := os.Getenv(envKey); envVal != "" {
		if i, err := strconv.ParseInt(envVal, 10, 64); err == nil && i >= 0 {
			*target = i
		} else {
			slog.Warn("Invalid non-negative integer in env var, keeping default", "key", envKey, "value", envVal, "default", *target)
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
