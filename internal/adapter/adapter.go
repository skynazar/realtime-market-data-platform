// Package adapter provides the source adapter framework for connecting to
// upstream market data sources via WebSocket or REST polling.
//
// Each source runs as an independent goroutine with its own reconnection
// logic, health monitoring, and circuit breaker. Raw messages are validated,
// timestamped, and published to Kafka for downstream processing.
package adapter

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/config"
	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// SourceParser converts raw bytes from a specific source into normalized tickers.
type SourceParser interface {
	ParseMessage(data []byte) ([]model.Ticker, error)
	SubscribeMessage(symbols []string) ([]byte, error)
	Source() string
}

// Publisher sends normalized tickers to the message broker.
type Publisher interface {
	Publish(ctx context.Context, topic string, key string, value []byte) error
}

// Adapter manages a single upstream data source connection.
type Adapter struct {
	cfg       config.SourceConfig
	parser    SourceParser
	publisher Publisher
	logger    *slog.Logger

	health atomic.Value // model.SourceHealth
	mu     sync.Mutex
	cancel context.CancelFunc
}

// New creates a new source adapter.
func New(cfg config.SourceConfig, parser SourceParser, publisher Publisher, logger *slog.Logger) *Adapter {
	a := &Adapter{
		cfg:       cfg,
		parser:    parser,
		publisher: publisher,
		logger:    logger.With("source", cfg.Name),
	}
	a.health.Store(model.SourceHealth{
		Source:    cfg.Name,
		Connected: false,
	})
	return a
}

// Start begins the adapter's connection loop in a goroutine.
func (a *Adapter) Start(ctx context.Context) {
	ctx, a.cancel = context.WithCancel(ctx)
	go a.connectionLoop(ctx)
}

// Stop gracefully shuts down the adapter.
func (a *Adapter) Stop() {
	if a.cancel != nil {
		a.cancel()
	}
}

// Health returns the current health status of this adapter.
func (a *Adapter) Health() model.SourceHealth {
	return a.health.Load().(model.SourceHealth)
}

func (a *Adapter) connectionLoop(ctx context.Context) {
	delay := a.cfg.Reconnect.InitialDelay
	if delay == 0 {
		delay = time.Second
	}
	maxDelay := a.cfg.Reconnect.MaxDelay
	if maxDelay == 0 {
		maxDelay = 30 * time.Second
	}

	var reconnectCount int64
	for {
		select {
		case <-ctx.Done():
			a.logger.Info("adapter shutting down")
			return
		default:
		}

		err := a.connect(ctx)
		if err != nil {
			reconnectCount++
			a.updateHealth(func(h *model.SourceHealth) {
				h.Connected = false
				h.ReconnectCount = reconnectCount
				h.ErrorCount++
			})

			a.logger.Error("connection failed, reconnecting",
				"error", err,
				"delay", delay,
				"reconnect_count", reconnectCount,
			)

			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}

			// Exponential backoff
			delay = delay * 2
			if delay > maxDelay {
				delay = maxDelay
			}
		} else {
			// Reset backoff on successful connection
			delay = a.cfg.Reconnect.InitialDelay
			if delay == 0 {
				delay = time.Second
			}
		}
	}
}

func (a *Adapter) connect(ctx context.Context) error {
	a.logger.Info("connecting to source", "url", a.cfg.URL)

	conn, err := dialWebSocket(ctx, a.cfg.URL)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	// Send subscription message
	subMsg, err := a.parser.SubscribeMessage(a.cfg.Symbols)
	if err != nil {
		return fmt.Errorf("subscribe message: %w", err)
	}
	if err := conn.WriteMessage(subMsg); err != nil {
		return fmt.Errorf("write subscribe: %w", err)
	}

	a.updateHealth(func(h *model.SourceHealth) {
		h.Connected = true
	})
	a.logger.Info("connected and subscribed", "symbols_count", len(a.cfg.Symbols))

	// Message read loop
	var msgCount int64
	rateStart := time.Now()

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		data, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		tickers, err := a.parser.ParseMessage(data)
		if err != nil {
			a.logger.Warn("parse error, skipping message", "error", err)
			a.updateHealth(func(h *model.SourceHealth) {
				h.ErrorCount++
			})
			continue
		}

		for _, t := range tickers {
			topic := fmt.Sprintf("raw.%s.tickers", a.cfg.Name)
			value, err := encodeTicker(t)
			if err != nil {
				a.logger.Warn("encode error", "error", err, "symbol", t.Symbol)
				continue
			}
			if err := a.publisher.Publish(ctx, topic, t.Symbol, value); err != nil {
				a.logger.Error("publish error", "error", err, "symbol", t.Symbol)
			}
		}

		msgCount++
		elapsed := time.Since(rateStart)
		if elapsed >= time.Second {
			rate := float64(msgCount) / elapsed.Seconds()
			a.updateHealth(func(h *model.SourceHealth) {
				h.LastMessage = time.Now()
				h.MessageRate = rate
			})
			msgCount = 0
			rateStart = time.Now()
		}
	}
}

func (a *Adapter) updateHealth(fn func(h *model.SourceHealth)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	h := a.health.Load().(model.SourceHealth)
	fn(&h)
	a.health.Store(h)
}
