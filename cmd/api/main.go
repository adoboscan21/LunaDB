package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"lunadb/internal/httpapi"
	"lunadb/internal/obs"
)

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
	})
	if err != nil {
		return err
	}
	fmt.Printf("LunaDB HTTP/2 Edge API v2.0.0 listening on %s (upstream %s:%d, tls=%v)\n",
		gw.Addr(), cfg.UpstreamHost, cfg.UpstreamPort, !cfg.TLSDisabled)

	<-ctx.Done()
	slog.Info("Shutdown signal received; draining HTTP/2 Edge API gateway...")
	return gw.Close()
}

func main() {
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
