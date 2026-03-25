// Normalizer service — consumes raw tickers from per-source Kafka topics,
// deduplicates, computes best prices across sources, and publishes unified stream.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/skynazar/realtime-market-data-platform/internal/config"
	"github.com/skynazar/realtime-market-data-platform/internal/kafka"
	"github.com/skynazar/realtime-market-data-platform/internal/model"
	"github.com/skynazar/realtime-market-data-platform/internal/normalizer"
	rcache "github.com/skynazar/realtime-market-data-platform/internal/redis"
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

	// Build raw topic list from configured sources
	var rawTopics []string
	for _, src := range cfg.Sources {
		rawTopics = append(rawTopics, "raw."+src.Name+".tickers")
	}

	consumer, err := kafka.NewConsumer(cfg.Kafka.Brokers, "normalizer-group", rawTopics, logger)
	if err != nil {
		logger.Error("failed to create kafka consumer", "error", err)
		os.Exit(1)
	}
	defer consumer.Close()

	cache := rcache.NewCache(cfg.Redis.Addrs, cfg.Redis.Password)
	defer cache.Close()

	norm := normalizer.New(producer, logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger.Info("normalizer running", "topics", rawTopics)

	for {
		select {
		case <-ctx.Done():
			logger.Info("normalizer shutting down")
			return
		default:
		}

		records, err := consumer.Poll(ctx)
		if err != nil {
			logger.Error("poll error", "error", err)
			continue
		}

		for _, r := range records {
			var tick model.Ticker
			if err := json.Unmarshal(r.Value, &tick); err != nil {
				logger.Warn("unmarshal error", "error", err)
				continue
			}

			if err := norm.Process(ctx, tick); err != nil {
				logger.Error("normalize error", "error", err, "symbol", tick.Symbol)
			}

			// Also write to Redis for serving layer
			if err := cache.SetTicker(ctx, tick); err != nil {
				logger.Warn("cache write error", "error", err, "symbol", tick.Symbol)
			}
		}
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
