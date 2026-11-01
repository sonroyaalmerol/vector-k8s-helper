package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sonroyaalmerol/vector-k8s-helper/internal/config"
	"github.com/sonroyaalmerol/vector-k8s-helper/internal/discovery"
	"github.com/sonroyaalmerol/vector-k8s-helper/internal/renderer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func main() {
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}
	logger.Info("configuration loaded",
		"roles", cfg.Roles.String(),
		"scrape_interval", cfg.ScrapeInterval,
		"scrape_timeout", cfg.ScrapeTimeout,
		"cluster_label", cfg.ClusterLabel,
		"node_name", cfg.NodeName,
		"output_path", cfg.OutputPath,
	)

	k8sCfg, err := rest.InClusterConfig()
	if err != nil {
		logger.Error("failed to get in-cluster config", "error", err)
		os.Exit(1)
	}

	client, err := kubernetes.NewForConfig(k8sCfg)
	if err != nil {
		logger.Error("failed to create k8s client", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var ready atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		serveHealth(ctx, cfg.MetricsAddr, logger, &ready)
	})

	if cfg.NodeName != "" {
		cfg.Selectors.PodField = "spec.nodeName=" + cfg.NodeName
	}

	rendCfg := renderer.Config{
		ScrapeIntervalSecs: cfg.ScrapeInterval.Seconds(),
		ScrapeTimeoutSecs:  cfg.ScrapeTimeout.Seconds(),
		HonorLabels:        cfg.HonorLabels,
		ClusterLabel:       cfg.ClusterLabel,
		AdditionalLabels:   cfg.AdditionalLabels,
	}

	seed, err := renderer.RenderEmpty(rendCfg)
	if err != nil {
		logger.Error("failed to render seed config", "error", err)
	} else if err := os.WriteFile(cfg.OutputPath, seed, 0o644); err != nil {
		logger.Error("failed to write seed config", "error", err, "path", cfg.OutputPath)
	} else {
		ready.Store(true)
	}

	w := discovery.NewWatcher(client, cfg, logger)

	wg.Go(func() {
		if err := w.Run(ctx); err != nil && ctx.Err() == nil {
			logger.Error("watcher stopped with error", "error", err)
			stop()
		}
	})

	var lastContent []byte
loop:
	for {
		var targets []discovery.Target
		select {
		case <-ctx.Done():
			break loop
		case targets = <-w.Output():
		}

		logger.Info("targets changed",
			"total", len(targets),
			"by_role", discovery.SummarizeTargets(targets).ByRole,
			"namespaces", discovery.SummarizeTargets(targets).Namespaces,
			"sources", discovery.SummarizeTargets(targets).Sources,
			"sample", discovery.SummarizeTargets(targets).Sample,
		)

		content, err := renderer.Render(targets, rendCfg)
		if err != nil {
			logger.Error("failed to render config", "error", err)
			continue
		}

		if bytes.Equal(content, lastContent) {
			continue
		}
		lastContent = content

		if err := os.WriteFile(cfg.OutputPath, content, 0o644); err != nil {
			logger.Error("failed to write config", "error", err, "path", cfg.OutputPath)
		}
	}

	stop()
	wg.Wait()
	logger.Info("shutting down")
}

// serveHealth gates /ready on a config existing, so Vector cannot exit 78.
func serveHealth(ctx context.Context, addr string, logger *slog.Logger, ready *atomic.Bool) {
	srv := &http.Server{Addr: addr, Handler: healthHandler(ready), ReadHeaderTimeout: 5 * time.Second}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		logger.Info("health server listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server error", "error", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("health server shutdown error", "error", err)
	}
	<-serveDone
}

func healthHandler(ready *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

var buildVersion = "dev"

func init() {
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "vector-k8s-helper %s\n\nUsage:\n", buildVersion)
		flag.PrintDefaults()
	}
}
