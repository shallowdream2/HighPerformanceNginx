// Command proxy is the main entry point for the TCP reverse proxy server.
//
// Usage:
//
//	go run ./cmd/proxy -config configs/proxy.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shallowdream2/HighPerformanceNginx/pkg/config"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/connpool"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/health"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/proxy"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/reactor"
)

func main() {
	configPath := flag.String("config", "configs/proxy.json", "path to config file")
	flag.Parse()

	// Load config.
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}
	log.Printf("[main] loaded config: listen=%s backends=%d workers=%d",
		cfg.Listen, len(cfg.Backends), cfg.Worker.Count)

	// Health checker.
	checker := health.NewChecker(cfg.Health.Interval.Duration, cfg.Health.Timeout.Duration)
	for _, b := range cfg.Backends {
		checker.AddBackend(b.Addr)
	}
	checker.Start()

	// Connection pool manager.
	poolMgr := connpool.NewManager(func(addr string) connpool.Options {
		return connpool.Options{
			Addr:        addr,
			MaxIdle:     cfg.ConnPool.MaxIdlePerBackend,
			MaxOpen:     cfg.ConnPool.MaxOpenPerBackend,
			IdleTimeout: cfg.ConnPool.IdleTimeout.Duration,
			DialTimeout: cfg.Timeout.Connect.Duration,
		}
	})

	// Load balancer.
	weights := make(map[string]int)
	for _, b := range cfg.Backends {
		w := b.Weight
		if w <= 0 {
			w = 1
		}
		weights[b.Addr] = w
	}
	balancer := proxy.NewWeightedRoundRobin(weights)

	// TCP proxy.
	tcpProxy := proxy.NewTCPProxy(
		poolMgr, checker, balancer,
		cfg.Timeout.Read.Duration,
		cfg.Timeout.Write.Duration,
	)

	// Reactor.
	r := reactor.New(cfg.Worker.Count, tcpProxy.HandleConn)

	// Listener.
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", cfg.Listen, err)
	}
	log.Printf("[main] listening on %s", cfg.Listen)

	// Start admin/metrics HTTP server.
	adminMux := http.NewServeMux()
	adminMux.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		stats := map[string]interface{}{
			"proxy":    tcpProxy.Snapshot(),
			"workers":  r.Stats(),
			"pools":    poolMgr.AllStats(),
			"backends": checker.AllStatus(),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(stats)
	})
	adminMux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	adminServer := &http.Server{Addr: ":8081", Handler: adminMux}
	go func() {
		log.Printf("[main] admin server on :8081 (/stats, /health)")
		if err := adminServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[main] admin server error: %v", err)
		}
	}()

	// Graceful shutdown on SIGINT/SIGTERM.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Start reactor in a goroutine.
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Serve(ln)
	}()

	select {
	case sig := <-sigCh:
		log.Printf("[main] received signal %v, shutting down...", sig)
	case err := <-errCh:
		if err != nil {
			log.Printf("[main] reactor error: %v", err)
		}
	}

	// Shutdown sequence.
	log.Println("[main] starting graceful shutdown...")
	r.Stop()
	checker.Stop()
	poolMgr.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	adminServer.Shutdown(ctx)
	log.Println("[main] shutdown complete")
}
