package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"lunadb/internal/httpapi"
	"lunadb/internal/obs"
)

func rewriteToLoopback(bindAddr, defaultPort string) string {
	addr := strings.TrimSpace(bindAddr)
	if addr == "" {
		return "127.0.0.1:" + defaultPort
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		if strings.HasPrefix(addr, ":") {
			return "127.0.0.1" + addr
		}
		return "127.0.0.1:" + defaultPort
	}
	if port == "" {
		port = defaultPort
	}
	h := strings.Trim(strings.TrimSpace(host), "[]")
	if h == "" || h == "0.0.0.0" || h == "::" {
		return "127.0.0.1:" + port
	}
	return net.JoinHostPort(h, port)
}

func runAPIHealthcheck(args []string) int {
	_ = godotenv.Load()
	cfg, err := LoadAPIConfig(args)
	if err != nil {
		return 1
	}
	scheme := "https"
	if cfg.TLSDisabled {
		scheme = "http"
	}
	target := fmt.Sprintf("%s://%s/v1/health", scheme, rewriteToLoopback(cfg.ListenAddr, "8443"))
	hc := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, // Loopback self-probe inside container
			},
		},
	}
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		return 1
	}
	req.Host = "localhost"
	resp, err := hc.Do(req)
	if err != nil {
		return 1
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return 0
	}
	return 1
}

// run starts the standalone HTTP/2 Edge API gateway and blocks until ctx is canceled.
func run(ctx context.Context, cfg APIConfig) error {
	var logOut io.Writer = os.Stdout
	var rotWriter *obs.RotatingFileWriter
	if cfg.LogFile != "" {
		rw, err := obs.NewRotatingFileWriter(cfg.LogFile, cfg.LogMaxSizeMB<<20, cfg.LogMaxBackups)
		if err != nil {
			return fmt.Errorf("failed to initialize rotating API log '%s': %w", cfg.LogFile, err)
		}
		rotWriter = rw
		defer func() { _ = rotWriter.Close() }()
		logOut = io.MultiWriter(os.Stdout, rotWriter)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	})))

	var tlsCfg *tls.Config
	var tlsReloader *obs.TLSReloader
	if !cfg.TLSDisabled {
		rel, err := obs.NewTLSReloader(cfg.TLSCertPath, cfg.TLSKeyPath, cfg.TLSReloadPoll)
		if err != nil {
			return fmt.Errorf("failed to load API TLS certificates: %w", err)
		}
		tlsReloader = rel
		defer tlsReloader.Close()
		tlsCfg = &tls.Config{
			GetCertificate: tlsReloader.GetCertificate,
			MinVersion:     tls.VersionTLS12,
			NextProtos:     []string{"h2", "http/1.1"},
		}
		if cfg.TLSClientCAPath != "" {
			caPEM, rErr := os.ReadFile(cfg.TLSClientCAPath)
			if rErr != nil {
				return fmt.Errorf("failed to read API client CA '%s': %w", cfg.TLSClientCAPath, rErr)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return fmt.Errorf("failed to parse PEM certificates from API client CA '%s'", cfg.TLSClientCAPath)
			}
			tlsCfg.ClientCAs = pool
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr:        cfg.ListenAddr,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       cfg.RequestTimeout,
		WriteTimeout:      cfg.RequestTimeout + 15*time.Second,
		IdleTimeout:       120 * time.Second,
		ShutdownTimeout:   cfg.ShutdownTimeout,
		CORSOrigins:       cfg.CORSOrigins,
		Upstream: httpapi.UpstreamConfig{
			Host:               cfg.UpstreamHost,
			Port:               cfg.UpstreamPort,
			CACertPath:         cfg.UpstreamCAPath,
			ServerName:         cfg.UpstreamSvrName,
			InsecureSkipVerify: cfg.UpstreamInsecure,
			PoolSize:           cfg.PoolSize,
			DialTimeout:        cfg.DialTimeout,
			RequestTimeout:     cfg.RequestTimeout,
			AcquireTimeout:     cfg.AcquireTimeout,
		},
		Resolver: httpapi.ResolverConfig{
			URL:                 cfg.ResolverURL,
			Token:               cfg.ResolverToken,
			LocalHost:           cfg.LocalHost,
			MeshCAPath:          cfg.MeshCAPath,
			MeshCertPath:        cfg.MeshCertPath,
			MeshKeyPath:         cfg.MeshKeyPath,
			CacheTTL:            cfg.ResolverCacheTTL,
			WakeTimeout:         cfg.WakeTimeout,
			MaxTenantPools:      cfg.MaxTenantPools,
			TenantIdleTTL:       cfg.TenantIdleTTL,
			AdminAddr:           cfg.AdminAddr,
			TrustEndpointHeader: cfg.TrustEndpointHeader,
		},
	})
	if err != nil {
		return err
	}
	if cfg.ResolverURL != "" {
		fmt.Printf("LunaDB HTTP/2 Edge API v3.0.0 listening on %s (multi-tenant resolver=%s, tls=%v)\n",
			gw.Addr(), cfg.ResolverURL, !cfg.TLSDisabled)
	} else {
		fmt.Printf("LunaDB HTTP/2 Edge API v3.0.0 listening on %s (upstream %s:%d, tls=%v)\n",
			gw.Addr(), cfg.UpstreamHost, cfg.UpstreamPort, !cfg.TLSDisabled)
	}

	<-ctx.Done()
	slog.Info("Shutdown signal received; draining HTTP/2 Edge API gateway...")
	return gw.Close()
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(runAPIHealthcheck(os.Args[2:]))
	}
	_ = godotenv.Load()
	cfg, err := LoadAPIConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "lunadb-api configuration error: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		slog.Error("lunadb-api exited with error", "error", err)
		os.Exit(1)
	}
	slog.Info("lunadb-api stopped cleanly.")
}
