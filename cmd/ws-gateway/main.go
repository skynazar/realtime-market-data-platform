// WebSocket Gateway service — serves live market data to mobile and web clients.
// Subscribes to Redis Pub/Sub for cross-node fan-out and manages client connections.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/config"
	"github.com/skynazar/realtime-market-data-platform/internal/gateway"
	rcache "github.com/skynazar/realtime-market-data-platform/internal/redis"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load(envOrDefault("CONFIG_PATH", "config.yaml"))
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	cache := rcache.NewCache(cfg.Redis.Addrs, cfg.Redis.Password)
	defer cache.Close()

	gw := gateway.New(cfg.Gateway, cache, cache, logger)

	mux := http.NewServeMux()
	mux.Handle("/v1/market", gw)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		// Placeholder for Prometheus metrics endpoint
		w.WriteHeader(http.StatusOK)
	})

	addr := cfg.Gateway.Addr
	if addr == "" {
		addr = ":8080"
	}

	server := &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	go func() {
		logger.Info("ws-gateway listening", "addr", addr)
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down ws-gateway")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	server.Shutdown(shutdownCtx)
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
