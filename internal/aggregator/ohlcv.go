// Package aggregator computes OHLCV candles from the normalized ticker stream
// using tumbling time windows with late-arrival handling.
package aggregator

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// Publisher sends aggregated candles to downstream topics and cache.
type Publisher interface {
	Publish(ctx context.Context, topic string, key string, value []byte) error
}

// CacheWriter writes candle snapshots to Redis for live chart queries.
type CacheWriter interface {
	SetOHLCV(ctx context.Context, symbol, interval string, candle model.OHLCV) error
}

// Aggregator computes OHLCV candles across multiple intervals.
type Aggregator struct {
	publisher Publisher
	cache     CacheWriter
	logger    *slog.Logger

	mu      sync.Mutex
	windows map[windowKey]*candle
}

type windowKey struct {
	Symbol   string
	Interval string
	Bucket   int64 // window start as unix seconds
}

type candle struct {
	open     float64
	high     float64
	low      float64
	close    float64
	volume   float64
	openTime time.Time
	count    int64
}

var intervals = []struct {
	name     string
	duration time.Duration
}{
	{"1s", time.Second},
	{"1m", time.Minute},
	{"5m", 5 * time.Minute},
	{"1h", time.Hour},
	{"1d", 24 * time.Hour},
}

// New creates a new OHLCV aggregator.
func New(publisher Publisher, cache CacheWriter, logger *slog.Logger) *Aggregator {
	return &Aggregator{
		publisher: publisher,
		cache:     cache,
		logger:    logger,
		windows:   make(map[windowKey]*candle),
	}
}

// Start begins the periodic window flush loop.
func (a *Aggregator) Start(ctx context.Context) {
	// Flush completed windows every second
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.flushCompleted(ctx)
			}
		}
	}()
}

// Process adds a normalized tick to all relevant interval windows.
func (a *Aggregator) Process(ctx context.Context, tick model.Ticker) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, iv := range intervals {
		bucket := tick.Timestamp.Truncate(iv.duration).Unix()
		key := windowKey{
			Symbol:   tick.Symbol,
			Interval: iv.name,
			Bucket:   bucket,
		}

		c, ok := a.windows[key]
		if !ok {
			c = &candle{
				open:     tick.Price,
				high:     tick.Price,
				low:      tick.Price,
				openTime: time.Unix(bucket, 0),
			}
			a.windows[key] = c
		}

		if tick.Price > c.high {
			c.high = tick.Price
		}
		if tick.Price < c.low {
			c.low = tick.Price
		}
		c.close = tick.Price
		c.volume += tick.Volume24h // incremental volume
		c.count++

		// Publish in-progress candle to cache for live charts
		ohlcv := a.toOHLCV(key, c, false)
		if a.cache != nil {
			_ = a.cache.SetOHLCV(ctx, key.Symbol, key.Interval, ohlcv)
		}
	}

	return nil
}

func (a *Aggregator) flushCompleted(ctx context.Context) {
	a.mu.Lock()
	now := time.Now()
	var completed []struct {
		key    windowKey
		candle *candle
	}

	for key, c := range a.windows {
		var dur time.Duration
		for _, iv := range intervals {
			if iv.name == key.Interval {
				dur = iv.duration
				break
			}
		}
		windowEnd := time.Unix(key.Bucket, 0).Add(dur)
		// Allow 5s watermark for late arrivals
		if now.After(windowEnd.Add(5 * time.Second)) {
			completed = append(completed, struct {
				key    windowKey
				candle *candle
			}{key, c})
			delete(a.windows, key)
		}
	}
	a.mu.Unlock()

	for _, item := range completed {
		ohlcv := a.toOHLCV(item.key, item.candle, true)
		data, err := json.Marshal(ohlcv)
		if err != nil {
			a.logger.Error("marshal ohlcv", "error", err)
			continue
		}

		topic := "aggregated.ohlcv." + item.key.Interval
		if err := a.publisher.Publish(ctx, topic, item.key.Symbol, data); err != nil {
			a.logger.Error("publish ohlcv", "error", err, "symbol", item.key.Symbol)
		}

		if a.cache != nil {
			_ = a.cache.SetOHLCV(ctx, item.key.Symbol, item.key.Interval, ohlcv)
		}
	}
}

func (a *Aggregator) toOHLCV(key windowKey, c *candle, closed bool) model.OHLCV {
	return model.OHLCV{
		Symbol:   key.Symbol,
		Interval: key.Interval,
		Open:     c.open,
		High:     c.high,
		Low:      c.low,
		Close:    c.close,
		Volume:   c.volume,
		OpenTime: c.openTime,
		Closed:   closed,
	}
}
