// Package normalizer consumes raw ticker data from per-source Kafka topics,
// deduplicates across sources, computes best bid/offer, and publishes a
// unified stream to the normalized.tickers topic.
package normalizer

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// Publisher sends normalized data to downstream topics.
type Publisher interface {
	Publish(ctx context.Context, topic string, key string, value []byte) error
}

// Normalizer aggregates tickers from multiple sources into a single best-price stream.
type Normalizer struct {
	publisher Publisher
	logger    *slog.Logger

	mu      sync.RWMutex
	symbols map[string]*symbolState // symbol -> per-source prices
	seqGen  map[string]*uint64      // symbol -> sequence counter
}

type symbolState struct {
	sources   map[string]sourceTick // source -> latest tick
	lastEmit  time.Time
	bestPrice float64
}

type sourceTick struct {
	ticker    model.Ticker
	receivedAt time.Time
}

// New creates a new Normalizer.
func New(publisher Publisher, logger *slog.Logger) *Normalizer {
	return &Normalizer{
		publisher: publisher,
		logger:    logger,
		symbols:   make(map[string]*symbolState),
		seqGen:    make(map[string]*uint64),
	}
}

// Process handles an incoming raw ticker from any source.
// It updates the symbol state and emits a normalized ticker if the price changed.
func (n *Normalizer) Process(ctx context.Context, raw model.Ticker) error {
	n.mu.Lock()

	state, ok := n.symbols[raw.Symbol]
	if !ok {
		seq := uint64(0)
		state = &symbolState{
			sources: make(map[string]sourceTick),
		}
		n.symbols[raw.Symbol] = state
		n.seqGen[raw.Symbol] = &seq
	}

	// Update source tick
	state.sources[raw.Source] = sourceTick{
		ticker:    raw,
		receivedAt: time.Now(),
	}

	// Prune stale sources (no update in 60s)
	for src, st := range state.sources {
		if time.Since(st.receivedAt) > 60*time.Second {
			delete(state.sources, src)
		}
	}

	// Compute best bid/offer across sources
	bestBid, bestAsk, medianPrice := n.computeBestPrices(state)

	// Outlier detection: skip if this source's price deviates >2% from median
	if medianPrice > 0 && len(state.sources) > 1 {
		deviation := math.Abs(raw.Price-medianPrice) / medianPrice
		if deviation > 0.02 {
			n.mu.Unlock()
			n.logger.Warn("outlier price detected",
				"symbol", raw.Symbol,
				"source", raw.Source,
				"price", raw.Price,
				"median", medianPrice,
				"deviation_pct", deviation*100,
			)
			return nil
		}
	}

	// Generate sequence number
	seq := n.seqGen[raw.Symbol]
	*seq++
	seqNum := *seq

	state.bestPrice = medianPrice
	state.lastEmit = time.Now()
	n.mu.Unlock()

	// Build normalized ticker
	normalized := model.Ticker{
		Symbol:     raw.Symbol,
		AssetClass: raw.AssetClass,
		Price:      medianPrice,
		Bid:        bestBid,
		Ask:        bestAsk,
		Volume24h:  raw.Volume24h, // use latest source's volume
		ChangePct:  raw.ChangePct,
		Timestamp:  time.Now(),
		SourceTS:   raw.SourceTS,
		Source:     "normalized",
		Sequence:   seqNum,
	}

	data, err := json.Marshal(normalized)
	if err != nil {
		return err
	}

	return n.publisher.Publish(ctx, "normalized.tickers", raw.Symbol, data)
}

func (n *Normalizer) computeBestPrices(state *symbolState) (bestBid, bestAsk, medianPrice float64) {
	var prices []float64
	bestBid = 0
	bestAsk = math.MaxFloat64

	for _, st := range state.sources {
		prices = append(prices, st.ticker.Price)
		if st.ticker.Bid > bestBid {
			bestBid = st.ticker.Bid
		}
		if st.ticker.Ask < bestAsk && st.ticker.Ask > 0 {
			bestAsk = st.ticker.Ask
		}
	}

	if bestAsk == math.MaxFloat64 {
		bestAsk = 0
	}

	if len(prices) == 0 {
		return 0, 0, 0
	}

	// Simple median (good enough for <=10 sources)
	medianPrice = median(prices)
	return bestBid, bestAsk, medianPrice
}

func median(values []float64) float64 {
	n := len(values)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return values[0]
	}
	// Copy and sort
	sorted := make([]float64, n)
	copy(sorted, values)
	// Simple insertion sort (n <= 10)
	for i := 1; i < n; i++ {
		for j := i; j > 0 && sorted[j] < sorted[j-1]; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	if n%2 == 0 {
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	return sorted[n/2]
}
