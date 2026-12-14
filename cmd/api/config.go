package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// APIConfig holds all configuration for the standalone lunadb-api HTTP/2 Edge gateway binary.
type APIConfig struct {
	ListenAddr       string
	TLSCertPath      string
	TLSKeyPath       string
	TLSClientCAPath  string
	TLSDisabled      bool
	TLSReloadPoll    time.Duration
	UpstreamHost     string
	UpstreamPort     int
	UpstreamCAPath   string
	UpstreamSvrName  string
	UpstreamInsecure bool
	PoolSize         int
	DialTimeout      time.Duration
	RequestTimeout   time.Duration
	AcquireTimeout   time.Duration
	ShutdownTimeout  time.Duration
	CORSOrigins      []string
	LogLevel         slog.Level
	LogFile          string
	LogMaxSizeMB     int64
	LogMaxBackups    int

	// Optional Open Core Dynamic Multi-Tenant Resolver settings
	ResolverURL         string
	ResolverToken       string
	LocalHost           string
	MeshCAPath          string
	MeshCertPath        string
	MeshKeyPath         string
	ResolverCacheTTL    time.Duration
	WakeTimeout                 time.Duration
	MaxTenantPools              int
	TenantIdleTTL               time.Duration
	AdminAddr                   string
	TrustEndpointHeader         bool
}

// DefaultAPIConfig returns production-sensible defaults for lunadb-api.
func DefaultAPIConfig() APIConfig {
	return APIConfig{
		ListenAddr:       ":8443",
		TLSCertPath:      "certificates/server.crt",
		TLSKeyPath:       "certificates/server.key",
		TLSDisabled:      false,
		TLSReloadPoll:    5 * time.Second,
		UpstreamHost:     "127.0.0.1",
		UpstreamPort:     5876,
		UpstreamCAPath:   "certificates/server.crt",
		UpstreamSvrName:  "",
		UpstreamInsecure: false,
		PoolSize:         32,
		DialTimeout:      10 * time.Second,
		RequestTimeout:   30 * time.Second,
		AcquireTimeout:   10 * time.Second,
		ShutdownTimeout:  10 * time.Second,
		LogLevel:         slog.LevelInfo,
		LogFile:          "",
		LogMaxSizeMB:     100,
		LogMaxBackups:    5,
		ResolverCacheTTL: 30 * time.Second,
		WakeTimeout:      5 * time.Second,
		MaxTenantPools:   512,
		TenantIdleTTL:    5 * time.Minute,
	}
}

func parseLogLevel(raw string) (slog.Level, bool) {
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

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// LoadAPIConfig resolves configuration with precedence: CLI flags > Environment variables > Defaults.
func LoadAPIConfig(args []string) (APIConfig, error) {
	cfg := DefaultAPIConfig()

	// 1. Environment overrides
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LISTEN_ADDR")); v != "" {
		cfg.ListenAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TLS_CERT")); v != "" {
		cfg.TLSCertPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TLS_KEY")); v != "" {
		cfg.TLSKeyPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TLS_CLIENT_CA")); v != "" {
		cfg.TLSClientCAPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TLS_DISABLED")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.TLSDisabled = b
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_UPSTREAM_HOST")); v != "" {
		cfg.UpstreamHost = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_UPSTREAM_PORT")); v != "" {
		if p, err := strconv.Atoi(v); err == nil && p > 0 && p <= 65535 {
			cfg.UpstreamPort = p
		}
	}
	if v, ok := os.LookupEnv("LUNADB_API_UPSTREAM_CA"); ok {
		cfg.UpstreamCAPath = strings.TrimSpace(v)
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_UPSTREAM_SERVER_NAME")); v != "" {
		cfg.UpstreamSvrName = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_UPSTREAM_INSECURE")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.UpstreamInsecure = b
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_POOL_SIZE")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.PoolSize = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_DIAL_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.DialTimeout = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_REQUEST_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.RequestTimeout = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_ACQUIRE_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.AcquireTimeout = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_SHUTDOWN_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.ShutdownTimeout = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_CORS_ORIGINS")); v != "" {
		cfg.CORSOrigins = splitCSV(v)
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LOG_LEVEL")); v != "" {
		if lvl, ok := parseLogLevel(v); ok {
			cfg.LogLevel = lvl
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LOG_FILE")); v != "" {
		cfg.LogFile = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LOG_MAX_SIZE_MB")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			cfg.LogMaxSizeMB = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LOG_MAX_BACKUPS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.LogMaxBackups = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_RESOLVER_URL")); v != "" {
		cfg.ResolverURL = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_RESOLVER_TOKEN")); v != "" {
		cfg.ResolverToken = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_LOCAL_HOST")); v != "" {
		cfg.LocalHost = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_MESH_CA")); v != "" {
		cfg.MeshCAPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_MESH_CERT")); v != "" {
		cfg.MeshCertPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_MESH_KEY")); v != "" {
		cfg.MeshKeyPath = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_RESOLVER_CACHE_TTL")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.ResolverCacheTTL = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_WAKE_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.WakeTimeout = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_MAX_TENANT_POOLS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxTenantPools = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TENANT_IDLE_TTL")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.TenantIdleTTL = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_ADMIN_ADDR")); v != "" {
		cfg.AdminAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("LUNADB_API_TRUST_ENDPOINT_HEADER")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.TrustEndpointHeader = b
		}
	}

	// 2. CLI Flag overrides
	fs := flag.NewFlagSet("lunadb-api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	listen := fs.String("listen", cfg.ListenAddr, "Listen address for HTTP/2 Edge API")
	tlsCert := fs.String("tls-cert", cfg.TLSCertPath, "TLS certificate file path")
	tlsKey := fs.String("tls-key", cfg.TLSKeyPath, "TLS private key file path")
	tlsClientCA := fs.String("tls-client-ca", cfg.TLSClientCAPath, "Optional client CA PEM file path to enforce inbound mTLS on the API listener")
	tlsDisabled := fs.Bool("tls-disabled", cfg.TLSDisabled, "Disable TLS on the API listener (use behind TLS proxy only)")
	upHost := fs.String("upstream-host", cfg.UpstreamHost, "Upstream lunadb-server hostname or IP")
	upPort := fs.Int("upstream-port", cfg.UpstreamPort, "Upstream lunadb-server TCP/TLS port")
	upCA := fs.String("upstream-ca", cfg.UpstreamCAPath, "CA/server PEM certificate path for verifying upstream lunadb-server")
	upSvrName := fs.String("upstream-server-name", cfg.UpstreamSvrName, "Optional TLS ServerName override for upstream lunadb-server")
	upInsecure := fs.Bool("upstream-insecure", cfg.UpstreamInsecure, "Skip TLS verification on upstream lunadb-server (testing only)")
	poolSize := fs.Int("pool-size", cfg.PoolSize, "Maximum persistent TLS connections to lunadb-server")
	dialTimeout := fs.Duration("dial-timeout", cfg.DialTimeout, "Upstream TCP/TLS dial timeout")
	reqTimeout := fs.Duration("request-timeout", cfg.RequestTimeout, "Upstream request timeout")
	acqTimeout := fs.Duration("acquire-timeout", cfg.AcquireTimeout, "Pool slot acquire timeout")
	shutTimeout := fs.Duration("shutdown-timeout", cfg.ShutdownTimeout, "Graceful shutdown draining timeout")
	corsCSV := fs.String("cors-origins", strings.Join(cfg.CORSOrigins, ","), "Comma-separated allowed CORS origins (or '*')")
	logLvlStr := fs.String("log-level", cfg.LogLevel.String(), "Structured log level (debug|info|warn|error)")
	logFile := fs.String("log-file", cfg.LogFile, "Optional rotating JSON log file path")
	resolverURL := fs.String("resolver-url", cfg.ResolverURL, "Optional multi-tenant route resolver base URL")
	resolverToken := fs.String("resolver-token", cfg.ResolverToken, "Optional Bearer token for route resolver and /internal/invalidate")
	localHost := fs.String("local-host", cfg.LocalHost, "Optional co-located host_id / node_name bypassing :15877 mesh mTLS")
	meshCA := fs.String("mesh-ca", cfg.MeshCAPath, "Optional static Mesh Root CA PEM path for outbound :15877 mTLS")
	meshCert := fs.String("mesh-cert", cfg.MeshCertPath, "Optional static Mesh client certificate PEM path")
	meshKey := fs.String("mesh-key", cfg.MeshKeyPath, "Optional static Mesh client private key PEM path")
	resolverTTL := fs.Duration("resolver-cache-ttl", cfg.ResolverCacheTTL, "Route cache TTL for multi-tenant resolver")
	wakeTimeout := fs.Duration("wake-timeout", cfg.WakeTimeout, "Max wait time for Scale-to-Zero wake-up coalescing")
	maxTenantPools := fs.Int("max-tenant-pools", cfg.MaxTenantPools, "Maximum concurrent tenant UpstreamPools cached")
	tenantIdleTTL := fs.Duration("tenant-idle-ttl", cfg.TenantIdleTTL, "Idle eviction TTL for inactive tenant UpstreamPools")
	adminAddr := fs.String("admin-addr", cfg.AdminAddr, "Optional internal HTTP bind for /internal/invalidate and /metrics")
	trustEpHdr := fs.Bool("trust-endpoint-header", cfg.TrustEndpointHeader, "Trust X-LunaDB-Endpoint header from upstream edge proxy")

	if err := fs.Parse(args); err != nil {
		return APIConfig{}, err
	}

	cfg.ListenAddr = *listen
	cfg.TLSCertPath = *tlsCert
	cfg.TLSKeyPath = *tlsKey
	cfg.TLSClientCAPath = strings.TrimSpace(*tlsClientCA)
	cfg.TLSDisabled = *tlsDisabled
	cfg.UpstreamHost = *upHost
	cfg.UpstreamPort = *upPort
	cfg.UpstreamCAPath = *upCA
	cfg.UpstreamSvrName = *upSvrName
	cfg.UpstreamInsecure = *upInsecure
	cfg.PoolSize = *poolSize
	cfg.DialTimeout = *dialTimeout
	cfg.RequestTimeout = *reqTimeout
	cfg.AcquireTimeout = *acqTimeout
	cfg.ShutdownTimeout = *shutTimeout
	cfg.CORSOrigins = splitCSV(*corsCSV)
	cfg.LogFile = *logFile
	cfg.ResolverURL = strings.TrimSpace(*resolverURL)
	cfg.ResolverToken = strings.TrimSpace(*resolverToken)
	cfg.LocalHost = strings.TrimSpace(*localHost)
	cfg.MeshCAPath = strings.TrimSpace(*meshCA)
	cfg.MeshCertPath = strings.TrimSpace(*meshCert)
	cfg.MeshKeyPath = strings.TrimSpace(*meshKey)
	cfg.ResolverCacheTTL = *resolverTTL
	cfg.WakeTimeout = *wakeTimeout
	cfg.MaxTenantPools = *maxTenantPools
	cfg.TenantIdleTTL = *tenantIdleTTL
	cfg.AdminAddr = strings.TrimSpace(*adminAddr)
	cfg.TrustEndpointHeader = *trustEpHdr

	if lvl, ok := parseLogLevel(*logLvlStr); ok {
		cfg.LogLevel = lvl
	} else {
		return APIConfig{}, fmt.Errorf("invalid log level %q (expected debug|info|warn|error)", *logLvlStr)
	}
	if cfg.UpstreamPort <= 0 || cfg.UpstreamPort > 65535 {
		return APIConfig{}, fmt.Errorf("invalid upstream port %d", cfg.UpstreamPort)
	}
	meshFilesSet := 0
	if cfg.MeshCAPath != "" {
		meshFilesSet++
	}
	if cfg.MeshCertPath != "" {
		meshFilesSet++
	}
	if cfg.MeshKeyPath != "" {
		meshFilesSet++
	}
	if meshFilesSet > 0 && meshFilesSet < 3 {
		return APIConfig{}, fmt.Errorf("partial Mesh mTLS configuration: LUNADB_API_MESH_CA, LUNADB_API_MESH_CERT, and LUNADB_API_MESH_KEY must all be set together or all omitted")
	}
	if cfg.PoolSize <= 0 {
		return APIConfig{}, fmt.Errorf("pool size must be > 0, got %d", cfg.PoolSize)
	}
	return cfg, nil
}
