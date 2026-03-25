// Package gateway implements the WebSocket gateway that serves live market data
// to mobile apps and web clients. It handles subscription management, per-symbol
// fan-out, client throttling, heartbeats, and stale data detection.
package gateway

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/skynazar/realtime-market-data-platform/internal/config"
	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// TickerStore provides the latest ticker data.
type TickerStore interface {
	GetTicker(symbol string) (*model.Ticker, error)
}

// Subscriber receives real-time ticker updates (backed by Redis Pub/Sub).
type Subscriber interface {
	Subscribe(ctx context.Context, symbol string, ch chan<- model.Ticker) error
	Unsubscribe(symbol string, ch chan<- model.Ticker) error
}

// Gateway is the WebSocket server that fans out market data to clients.
type Gateway struct {
	cfg        config.GatewayConfig
	store      TickerStore
	subscriber Subscriber
	logger     *slog.Logger

	mu      sync.RWMutex
	clients map[*client]struct{}
}

type client struct {
	conn   *websocket.Conn
	subs   map[string]chan model.Ticker // symbol -> update channel
	send   chan []byte
	done   chan struct{}
	mu     sync.Mutex
	logger *slog.Logger
	gw     *Gateway
}

// New creates a new WebSocket gateway.
func New(cfg config.GatewayConfig, store TickerStore, subscriber Subscriber, logger *slog.Logger) *Gateway {
	return &Gateway{
		cfg:        cfg,
		store:      store,
		subscriber: subscriber,
		logger:     logger,
		clients:    make(map[*client]struct{}),
	}
}

// ServeHTTP upgrades HTTP connections to WebSocket and manages the client lifecycle.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		g.logger.Error("websocket upgrade failed", "error", err)
		return
	}

	c := &client{
		conn:   conn,
		subs:   make(map[string]chan model.Ticker),
		send:   make(chan []byte, 256),
		done:   make(chan struct{}),
		logger: g.logger,
		gw:     g,
	}

	g.mu.Lock()
	g.clients[c] = struct{}{}
	g.mu.Unlock()

	go c.writePump()
	go c.readPump()
}

// ClientCount returns the number of active WebSocket connections.
func (g *Gateway) ClientCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.clients)
}

func (g *Gateway) removeClient(c *client) {
	g.mu.Lock()
	delete(g.clients, c)
	g.mu.Unlock()

	c.mu.Lock()
	for symbol, ch := range c.subs {
		_ = g.subscriber.Unsubscribe(symbol, ch)
	}
	c.subs = nil
	c.mu.Unlock()

	close(c.done)
	c.conn.Close()
}

// --- Client message types ---

type clientMessage struct {
	Action   string   `json:"action"`
	Channels []string `json:"channels,omitempty"`
}

type serverMessage struct {
	Type string `json:"type"`
	// Embed the rest as raw fields depending on type
}

type tickerMessage struct {
	Type       string  `json:"type"`
	Symbol     string  `json:"symbol"`
	AssetClass string  `json:"asset_class"`
	Price      float64 `json:"price"`
	Bid        float64 `json:"bid"`
	Ask        float64 `json:"ask"`
	Volume24h  float64 `json:"volume_24h"`
	ChangePct  float64 `json:"change_pct"`
	TS         int64   `json:"ts"`
	SourceTS   int64   `json:"source_ts"`
	Seq        uint64  `json:"seq"`
}

type subscribeAck struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
	TS      int64  `json:"ts"`
}

type heartbeatMessage struct {
	Type string `json:"type"`
	TS   int64  `json:"ts"`
}

type staleMessage struct {
	Type   string `json:"type"`
	Symbol string `json:"symbol"`
}

// --- Read / Write pumps ---

func (c *client) readPump() {
	defer c.gw.removeClient(c)

	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}

		var msg clientMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			c.logger.Warn("invalid client message", "error", err)
			continue
		}

		switch msg.Action {
		case "subscribe":
			c.handleSubscribe(msg.Channels)
		case "unsubscribe":
			c.handleUnsubscribe(msg.Channels)
		case "pong":
			c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		}
	}
}

func (c *client) writePump() {
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-c.done:
			return
		case msg := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-heartbeat.C:
			hb := heartbeatMessage{Type: "heartbeat", TS: time.Now().UnixMilli()}
			data, _ := json.Marshal(hb)
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		}
	}
}

func (c *client) handleSubscribe(channels []string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	maxSubs := c.gw.cfg.MaxSubsPerConn
	if maxSubs == 0 {
		maxSubs = 20
	}

	for _, ch := range channels {
		if len(c.subs) >= maxSubs {
			c.logger.Warn("max subscriptions reached", "limit", maxSubs)
			break
		}

		if _, exists := c.subs[ch]; exists {
			continue
		}

		updateCh := make(chan model.Ticker, 16)
		if err := c.gw.subscriber.Subscribe(context.Background(), ch, updateCh); err != nil {
			c.logger.Error("subscribe failed", "channel", ch, "error", err)
			continue
		}
		c.subs[ch] = updateCh

		// Send subscription ack
		ack := subscribeAck{Type: "subscribed", Channel: ch, TS: time.Now().UnixMilli()}
		data, _ := json.Marshal(ack)
		select {
		case c.send <- data:
		default:
		}

		// Send initial snapshot
		if ticker, err := c.gw.store.GetTicker(ch); err == nil && ticker != nil {
			c.sendTicker(*ticker)
		}

		// Start forwarding updates for this channel
		go c.forwardUpdates(ch, updateCh)
	}
}

func (c *client) handleUnsubscribe(channels []string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, ch := range channels {
		if updateCh, exists := c.subs[ch]; exists {
			_ = c.gw.subscriber.Unsubscribe(ch, updateCh)
			delete(c.subs, ch)
		}
	}
}

func (c *client) forwardUpdates(symbol string, ch <-chan model.Ticker) {
	// Client-side throttle: max N updates per second per symbol
	throttle := time.NewTicker(250 * time.Millisecond) // 4 updates/sec
	defer throttle.Stop()

	var latest *model.Ticker
	for {
		select {
		case <-c.done:
			return
		case tick, ok := <-ch:
			if !ok {
				return
			}
			latest = &tick
		case <-throttle.C:
			if latest != nil {
				c.sendTicker(*latest)
				latest = nil
			}
		}
	}
}

func (c *client) sendTicker(t model.Ticker) {
	msg := tickerMessage{
		Type:       "ticker",
		Symbol:     t.Symbol,
		AssetClass: string(t.AssetClass),
		Price:      t.Price,
		Bid:        t.Bid,
		Ask:        t.Ask,
		Volume24h:  t.Volume24h,
		ChangePct:  t.ChangePct,
		TS:         t.Timestamp.UnixMilli(),
		SourceTS:   t.SourceTS.UnixMilli(),
		Seq:        t.Sequence,
	}
	data, _ := json.Marshal(msg)
	select {
	case c.send <- data:
	default:
		// Client too slow, drop update (will get next one)
	}
}
