package main

import (
	"context"
	"errors"
	"flag"
	"grok-gateway/internal/api"
	"grok-gateway/internal/config"
	"grok-gateway/internal/proxy"
	"grok-gateway/internal/quota"
	"grok-gateway/internal/store"
	"grok-gateway/internal/syncer"
	"grok-gateway/web"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata"
)

const (
	catalogSyncInterval = 1 * time.Hour
	cleanupInterval     = 24 * time.Hour
	shutdownTimeout     = 15 * time.Second
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe local /healthz endpoint and exit 0 if healthy")
	flag.Parse()
	if *healthcheck {
		os.Exit(runHealthcheck())
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("configuration error", "err", err)
		os.Exit(1)
	}

	if cfg.CLIProxyMgmtSecret == "" {
		logger.Warn("CLIPROXY_MGMT_SECRET is empty; running in degraded mode (upstream quota disabled, catalog uses fallback /v1/models)")
	}

	st, err := store.Open(cfg.DBPath, logger)
	if err != nil {
		logger.Error("failed to initialize sqlite store", "db_path", cfg.DBPath, "err", err)
		os.Exit(1)
	}

	upstream := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL:    cfg.CLIProxyBaseURL,
		CLIProxyAPIKey:     cfg.CLIProxyAPIKey,
		CLIProxyMgmtSecret: cfg.CLIProxyMgmtSecret,
		XAIQuotaURL:        cfg.XAIQuotaURL,
		XAIClientVersion:   cfg.XAIClientVersion,
	})

	lim := quota.NewLimiter(upstream.FetchQuota, time.Now)

	cat := syncer.NewCatalog(syncer.Options{
		CLIProxyBaseURL: cfg.CLIProxyBaseURL,
		CLIProxyAPIKey:  cfg.CLIProxyAPIKey,
		XAICatalogURL:   cfg.XAICatalogURL,
		Upstream:        upstream,
	})

	// Initial non-fatal catalog sync.
	initCtx, initCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := cat.Sync(initCtx); err != nil {
		logger.Warn("initial catalog sync failed; will retry on schedule", "err", err)
	} else {
		logger.Info("catalog synchronized", "models", len(cat.Models()), "source", cat.Status().Source)
	}
	initCancel()

	px, err := proxy.NewHandler(proxy.Options{
		UpstreamBaseURL:       cfg.CLIProxyBaseURL,
		UpstreamAPIKey:        cfg.CLIProxyAPIKey,
		MaxInferenceBodyBytes: cfg.MaxInferenceBodyBytes,
		Authenticator:         st,
		Recorder:              st,
		TokenizeBridge:        upstream,
		Logger:                logger,
	})
	if err != nil {
		logger.Error("failed to initialize reverse proxy", "err", err)
		os.Exit(1)
	}

	srv := api.NewServer(api.Dependencies{
		Config:   cfg,
		Store:    st,
		Catalog:  cat,
		Upstream: upstream,
		Limiter:  lim,
		Proxy:    px,
		WebFS:    web.FS,
		Logger:   logger,
		Now:      time.Now,
	})

	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Intentionally omit ReadTimeout/WriteTimeout so long SSE streams & WebSockets stay open.
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	go runCatalogLoop(bgCtx, cat, logger)
	go runRetentionLoop(bgCtx, st, cfg.LogRetentionDays, logger)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("grok-gateway listening", "addr", cfg.ListenAddr, "upstream", cfg.CLIProxyBaseURL)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("shutdown signal received", "signal", sig.String())
	case srvErr := <-errCh:
		if srvErr != nil {
			logger.Error("http server error", "err", srvErr)
		}
	}

	// Graceful shutdown order: cancel background loops -> drain HTTP -> flush & close SQLite.
	bgCancel()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutCancel()

	if err := httpServer.Shutdown(shutCtx); err != nil {
		logger.Error("http server graceful shutdown error", "err", err)
	}
	if err := st.Close(shutCtx); err != nil {
		logger.Error("sqlite store graceful close error", "err", err)
	}
	logger.Info("grok-gateway exited cleanly")
}

func runCatalogLoop(ctx context.Context, cat *syncer.Catalog, logger *slog.Logger) {
	ticker := time.NewTicker(catalogSyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			if err := cat.Sync(syncCtx); err != nil {
				logger.Warn("scheduled catalog sync failed; retaining cached catalog", "err", err)
			}
			cancel()
		}
	}
}

func runRetentionLoop(ctx context.Context, st *store.Store, retentionDays int, logger *slog.Logger) {
	runOnce := func() {
		cleanCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		deleted, err := st.CleanupExpiredLogs(cleanCtx, retentionDays, time.Now())
		cancel()
		if err != nil {
			logger.Warn("expired log cleanup failed", "err", err)
		} else if deleted > 0 {
			logger.Info("cleaned up expired request logs", "deleted", deleted, "retention_days", retentionDays)
		}
	}

	runOnce()
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

func runHealthcheck() int {
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	if resp.StatusCode == http.StatusOK {
		return 0
	}
	return 1
}
