package adapter

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// BinanceParser parses Binance WebSocket ticker messages.
type BinanceParser struct{}

func (p *BinanceParser) Source() string { return "binance" }

func (p *BinanceParser) SubscribeMessage(symbols []string) ([]byte, error) {
	streams := make([]string, len(symbols))
	for i, s := range symbols {
		streams[i] = fmt.Sprintf("%s@ticker", strings.ToLower(s))
	}
	msg := map[string]any{
		"method": "SUBSCRIBE",
		"params": streams,
		"id":     1,
	}
	return json.Marshal(msg)
}

// binanceTicker maps to the Binance 24hr ticker payload.
type binanceTicker struct {
	EventType string `json:"e"`
	Symbol    string `json:"s"`
	Price     string `json:"c"` // last price
	BidPrice  string `json:"b"`
	AskPrice  string `json:"a"`
	Volume    string `json:"v"` // 24h volume
	Change    string `json:"P"` // 24h change percent
	EventTime int64  `json:"E"` // event time ms
}

func (p *BinanceParser) ParseMessage(data []byte) ([]model.Ticker, error) {
	var raw binanceTicker
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("unmarshal binance ticker: %w", err)
	}
	if raw.EventType != "24hrTicker" {
		return nil, nil // skip non-ticker messages (subscriptions acks, etc.)
	}

	price, _ := strconv.ParseFloat(raw.Price, 64)
	bid, _ := strconv.ParseFloat(raw.BidPrice, 64)
	ask, _ := strconv.ParseFloat(raw.AskPrice, 64)
	volume, _ := strconv.ParseFloat(raw.Volume, 64)
	changePct, _ := strconv.ParseFloat(raw.Change, 64)

	ticker := model.Ticker{
		Symbol:     normalizeSymbol(raw.Symbol),
		AssetClass: model.AssetClassCrypto,
		Price:      price,
		Bid:        bid,
		Ask:        ask,
		Volume24h:  volume,
		ChangePct:  changePct,
		Timestamp:  time.Now(),
		SourceTS:   time.UnixMilli(raw.EventTime),
		Source:     "binance",
	}
	return []model.Ticker{ticker}, nil
}

// normalizeSymbol converts Binance format (BTCUSDT) to our format (BTC-USDT).
func normalizeSymbol(s string) string {
	quoteAssets := []string{"USDT", "USDC", "IDR", "USD", "BTC", "ETH", "BNB"}
	upper := strings.ToUpper(s)
	for _, q := range quoteAssets {
		if strings.HasSuffix(upper, q) {
			base := strings.TrimSuffix(upper, q)
			if base != "" {
				return base + "-" + q
			}
		}
	}
	return upper
}
