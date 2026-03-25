// Source Adapter service — connects to upstream market data sources,
// parses raw messages, and publishes normalized tickers to Kafka.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/skynazar/realtime-market-data-platform/internal/adapter"
	"github.com/skynazar/realtime-market-data-platform/internal/config"
	"github.com/skynazar/realtime-market-data-platform/internal/kafka"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load(envOrDefault("CONFIG_PATH", "config.yaml"))
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	producer, err := kafka.NewProducer(cfg.Kafka.Brokers, logger)
	if err != nil {
		logger.Error("failed to create kafka producer", "error", err)
		os.Exit(1)
	}
	defer producer.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var adapters []*adapter.Adapter
	for _, src := range cfg.Sources {
		var parser adapter.SourceParser
		switch src.Name {
		case "binance":
			parser = &adapter.BinanceParser{}
		case "coinbase":
			parser = &adapter.CoinbaseParser{}
		default:
			logger.Warn("unknown source, skipping", "source", src.Name)
			continue
		}

		a := adapter.New(src, parser, producer, logger)
		a.Start(ctx)
		adapters = append(adapters, a)
		logger.Info("started adapter", "source", src.Name, "symbols", len(src.Symbols))
	}

	logger.Info("source adapter service running", "sources", len(adapters))
	<-ctx.Done()
	logger.Info("shutting down")

	for _, a := range adapters {
		a.Stop()
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
