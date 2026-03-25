package model

import "time"

// AssetClass distinguishes between different asset types.
type AssetClass string

const (
	AssetClassCrypto AssetClass = "crypto"
	AssetClassStock  AssetClass = "stock"
)

// Ticker represents a normalized market data tick from any source.
type Ticker struct {
	Symbol     string     `json:"symbol"`
	AssetClass AssetClass `json:"asset_class"`
	Price      float64    `json:"price"`
	Bid        float64    `json:"bid"`
	Ask        float64    `json:"ask"`
	Volume24h  float64    `json:"volume_24h"`
	ChangePct  float64    `json:"change_pct"`
	Timestamp  time.Time  `json:"ts"`
	SourceTS   time.Time  `json:"source_ts"`
	Source     string     `json:"source"`
	Sequence   uint64     `json:"seq"`
}

// OHLCV represents a candlestick bar for charting.
type OHLCV struct {
	Symbol   string    `json:"symbol"`
	Interval string    `json:"interval"` // "1s", "1m", "5m", "1h", "1d"
	Open     float64   `json:"o"`
	High     float64   `json:"h"`
	Low      float64   `json:"l"`
	Close    float64   `json:"c"`
	Volume   float64   `json:"v"`
	OpenTime time.Time `json:"ts_open"`
	Closed   bool      `json:"closed"`
}

// SourceHealth tracks the health status of a data source adapter.
type SourceHealth struct {
	Source        string    `json:"source"`
	Connected     bool      `json:"connected"`
	LastMessage   time.Time `json:"last_message"`
	MessageRate   float64   `json:"message_rate"` // messages per second
	ErrorCount    int64     `json:"error_count"`
	ReconnectCount int64   `json:"reconnect_count"`
}

// Alert represents a user-configured price alert.
type Alert struct {
	ID        string     `json:"id"`
	UserID    string     `json:"user_id"`
	Symbol    string     `json:"symbol"`
	Type      AlertType  `json:"type"`
	Threshold float64    `json:"threshold"`
	Direction Direction  `json:"direction"`
	Triggered bool       `json:"triggered"`
	CreatedAt time.Time  `json:"created_at"`
}

type AlertType string

const (
	AlertTypePrice     AlertType = "price"
	AlertTypeChangePct AlertType = "change_pct"
	AlertTypeStopLoss  AlertType = "stop_loss"
	AlertTypeTakeProfit AlertType = "take_profit"
)

type Direction string

const (
	DirectionAbove Direction = "above"
	DirectionBelow Direction = "below"
)
