package adapter

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/skynazar/realtime-market-data-platform/internal/model"
)

// CoinbaseParser parses Coinbase Advanced Trade WebSocket ticker messages.
type CoinbaseParser struct{}

func (p *CoinbaseParser) Source() string { return "coinbase" }

func (p *CoinbaseParser) SubscribeMessage(symbols []string) ([]byte, error) {
	productIDs := make([]string, len(symbols))
	for i, s := range symbols {
		// Convert BTC-USDT to BTC-USD format if needed
		productIDs[i] = strings.ToUpper(s)
	}
	msg := map[string]any{
		"type":        "subscribe",
		"product_ids": productIDs,
		"channels":    []string{"ticker"},
	}
	return json.Marshal(msg)
}

type coinbaseTicker struct {
	Type      string `json:"type"`
	ProductID string `json:"product_id"`
	Price     string `json:"price"`
	BestBid   string `json:"best_bid"`
	BestAsk   string `json:"best_ask"`
	Volume24h string `json:"volume_24_h"`
	Time      string `json:"time"` // RFC3339
}

func (p *CoinbaseParser) ParseMessage(data []byte) ([]model.Ticker, error) {
	var raw coinbaseTicker
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("unmarshal coinbase ticker: %w", err)
	}
	if raw.Type != "ticker" {
		return nil, nil
	}

	price, _ := strconv.ParseFloat(raw.Price, 64)
	bid, _ := strconv.ParseFloat(raw.BestBid, 64)
	ask, _ := strconv.ParseFloat(raw.BestAsk, 64)
	volume, _ := strconv.ParseFloat(raw.Volume24h, 64)

	sourceTS, err := time.Parse(time.RFC3339Nano, raw.Time)
	if err != nil {
		sourceTS = time.Now()
	}

	ticker := model.Ticker{
		Symbol:     strings.ReplaceAll(raw.ProductID, "-", "-"),
		AssetClass: model.AssetClassCrypto,
		Price:      price,
		Bid:        bid,
		Ask:        ask,
		Volume24h:  volume,
		Timestamp:  time.Now(),
		SourceTS:   sourceTS,
		Source:     "coinbase",
	}
	return []model.Ticker{ticker}, nil
}
