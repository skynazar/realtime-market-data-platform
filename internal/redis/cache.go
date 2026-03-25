// Package redis provides the Redis-backed cache and pub/sub layer for
// serving real-time ticker data and cross-node fan-out.
package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// Cache wraps Redis operations for market data storage and pub/sub.
type Cache struct {
	client redis.UniversalClient
}

// NewCache creates a new Redis cache from cluster configuration.
func NewCache(addrs []string, password string) *Cache {
	var client redis.UniversalClient
	if len(addrs) > 1 {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:    addrs,
			Password: password,
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:     addrs[0],
			Password: password,
		})
	}
	return &Cache{client: client}
}

// SetTicker stores the latest ticker in a Redis hash and publishes to pub/sub.
func (c *Cache) SetTicker(ctx context.Context, ticker model.Ticker) error {
	key := fmt.Sprintf("ticker:%s", ticker.Symbol)
	data, err := json.Marshal(ticker)
	if err != nil {
		return err
	}

	pipe := c.client.Pipeline()
	// Store latest state
	pipe.Set(ctx, key, data, 5*time.Minute) // TTL as safety net

	// Publish for WebSocket fan-out
	pipe.Publish(ctx, fmt.Sprintf("channel:ticker:%s", ticker.Symbol), data)

	// Update top movers sorted set (by absolute change %)
	absChange := ticker.ChangePct
	if absChange < 0 {
		absChange = -absChange
	}
	pipe.ZAdd(ctx, "top_movers", redis.Z{
		Score:  absChange,
		Member: ticker.Symbol,
	})

	_, err = pipe.Exec(ctx)
	return err
}

// GetTicker retrieves the latest ticker for a symbol.
func (c *Cache) GetTicker(symbol string) (*model.Ticker, error) {
	key := fmt.Sprintf("ticker:%s", symbol)
	data, err := c.client.Get(context.Background(), key).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ticker model.Ticker
	if err := json.Unmarshal(data, &ticker); err != nil {
		return nil, err
	}
	return &ticker, nil
}

// GetSnapshot returns the latest tickers for all requested symbols.
func (c *Cache) GetSnapshot(ctx context.Context, symbols []string) ([]model.Ticker, error) {
	pipe := c.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(symbols))
	for i, s := range symbols {
		cmds[i] = pipe.Get(ctx, fmt.Sprintf("ticker:%s", s))
	}
	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		return nil, err
	}

	var tickers []model.Ticker
	for _, cmd := range cmds {
		data, err := cmd.Bytes()
		if err != nil {
			continue
		}
		var t model.Ticker
		if err := json.Unmarshal(data, &t); err != nil {
			continue
		}
		tickers = append(tickers, t)
	}
	return tickers, nil
}

// SetOHLCV caches an OHLCV candle for live chart queries.
func (c *Cache) SetOHLCV(ctx context.Context, symbol, interval string, candle model.OHLCV) error {
	key := fmt.Sprintf("ohlcv:%s:%s", symbol, interval)
	data, err := json.Marshal(candle)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, key, data, 5*time.Minute).Err()
}

// Subscribe registers a channel to receive ticker updates for a symbol via pub/sub.
func (c *Cache) Subscribe(ctx context.Context, symbol string, ch chan<- model.Ticker) error {
	pubsub := c.client.Subscribe(ctx, fmt.Sprintf("channel:ticker:%s", symbol))

	go func() {
		defer pubsub.Close()
		for {
			msg, err := pubsub.ReceiveMessage(ctx)
			if err != nil {
				return
			}
			var ticker model.Ticker
			if err := json.Unmarshal([]byte(msg.Payload), &ticker); err != nil {
				continue
			}
			select {
			case ch <- ticker:
			default:
				// Drop if slow consumer
			}
		}
	}()

	return nil
}

// Unsubscribe is a no-op placeholder — actual cleanup happens via context cancellation.
func (c *Cache) Unsubscribe(symbol string, ch chan<- model.Ticker) error {
	return nil
}

// Close shuts down the Redis connection.
func (c *Cache) Close() error {
	return c.client.Close()
}
