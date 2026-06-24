package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/drawks/miniature-waddle/internal/config"
	"github.com/drawks/miniature-waddle/internal/monitor"
	"github.com/drawks/miniature-waddle/internal/proxy"
	"github.com/drawks/miniature-waddle/internal/sentinel"
	"github.com/drawks/miniature-waddle/internal/state"
	"github.com/drawks/miniature-waddle/pkg/logger"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "guardian failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	log := logger.New(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	backend, err := state.NewRaftBackend(cfg.GuardianID, cfg.RaftBindAddr, log)
	if err != nil {
		return fmt.Errorf("init raft backend: %w", err)
	}
	if err := backend.Start(ctx); err != nil {
		return fmt.Errorf("start backend: %w", err)
	}

	discovery, err := state.NewMemberlistDiscovery(cfg.GuardianID, cfg.MemberlistAddr, cfg.MemberlistPeers)
	if err != nil {
		return fmt.Errorf("start memberlist: %w", err)
	}
	defer discovery.Shutdown()

	selector := &proxy.RoundRobinSelector{}
	proxyServer := proxy.NewServer(cfg.ProxyAddr, backend, selector, log)
	sentinelServer := sentinel.NewServer(cfg.SentinelAddr, backend, log)
	health := monitor.NewHealthMonitor(backend, cfg.ValkeyNodes, cfg.ClusterName, cfg.MonitorInterval, log)

	g, runCtx := errgroup.WithContext(ctx)
	g.Go(func() error { return proxyServer.Run(runCtx) })
	g.Go(func() error { return sentinelServer.Run(runCtx) })
	g.Go(func() error { return health.Run(runCtx) })

	if err := g.Wait(); err != nil {
		return fmt.Errorf("run services: %w", err)
	}
	if err := backend.Stop(); err != nil {
		return fmt.Errorf("stop backend: %w", err)
	}
	return nil
}
