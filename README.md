# Realtime Market Data Platform

A high-throughput, low-latency market data platform that ingests live ticker streams from multiple sources (crypto exchanges, stock feeds) via WebSocket, normalizes and aggregates them, and serves unified data to mobile apps, web clients, and internal backend services.

## Architecture

```
Data Sources (Binance, Coinbase, IDX, ...)
         │
         ▼
┌─────────────────┐     ┌──────────────┐     ┌─────────────────┐
│ Source Adapters  │────▶│  Redpanda    │────▶│   Normalizer    │
│ (per-source)    │     │  (Kafka)     │     │  (dedup, best   │
│                 │     │              │     │   bid/offer)    │
└─────────────────┘     └──────────────┘     └────────┬────────┘
                                                       │
                              ┌─────────────────┐      │
                              │  OHLCV          │◀─────┤
                              │  Aggregator     │      │
                              └────────┬────────┘      │
                                       │               │
                                       ▼               ▼
                              ┌──────────────┐  ┌──────────────┐
                              │ TimescaleDB  │  │ Redis Cluster│
                              │ (history)    │  │ (live cache) │
                              └──────────────┘  └──────┬───────┘
                                                       │
                              ┌─────────────────────────┼───────────────┐
                              │                         │               │
                              ▼                         ▼               ▼
                     ┌──────────────┐        ┌──────────────┐  ┌──────────────┐
                     │  REST API    │        │  WebSocket   │  │  gRPC API    │
                     │  (snapshots) │        │  Gateway     │  │  (internal)  │
                     └──────────────┘        └──────────────┘  └──────────────┘
                              │                     │                  │
                              ▼                     ▼                  ▼
                         App Launch            Mobile/Web         Backend Services
                                              Live Pricing      (validation, alerts)
```

## Services

| Service | Description | Port |
|---------|------------|------|
| `source-adapter` | Connects to upstream data sources, publishes raw tickers to Kafka | - |
| `normalizer` | Deduplicates across sources, computes best prices, publishes unified stream | - |
| `aggregator` | Computes OHLCV candles across multiple time intervals | - |
| `ws-gateway` | WebSocket server for mobile/web clients | 8080 |
| `grpc-api` | Internal gRPC API for backend services | 50051 |
| `alert-engine` | Evaluates user price alerts and dispatches notifications | - |

## Quick Start

```bash
# Start infrastructure (Redpanda, Redis, TimescaleDB)
docker compose up -d redpanda redis timescaledb

# Start all services
docker compose up -d

# Connect to WebSocket
wscat -c ws://localhost:8080/v1/market
> {"action":"subscribe","channels":["ticker.BTC-USDT"]}
```

## Client Interfaces

### WebSocket (Mobile & Web)

```
wss://stream.example.com/v1/market

Subscribe:   {"action":"subscribe","channels":["ticker.BTC-USDT","ohlcv.BTC-USDT.1m"]}
Unsubscribe: {"action":"unsubscribe","channels":["ticker.BTC-USDT"]}
```

### REST API

```
GET /v1/tickers?symbols=BTC-USDT,ETH-USDT
GET /v1/ohlcv/BTC-USDT?interval=1h&from=2024-01-01&to=2024-01-31
GET /v1/snapshot
```

### gRPC (Internal)

```protobuf
service MarketDataService {
  rpc GetPrice(GetPriceRequest) returns (PriceResponse);
  rpc ValidatePrice(ValidatePriceRequest) returns (ValidatePriceResponse);
  rpc StreamPrices(StreamPricesRequest) returns (stream PriceUpdate);
}
```

## Tech Stack

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| Services | Go 1.22 | Low latency, efficient goroutine concurrency |
| Message Broker | Redpanda | Kafka-compatible, no JVM, lower tail latency |
| Hot Cache | Redis Cluster | Sub-ms reads, pub/sub for WS fan-out |
| Time-Series DB | TimescaleDB | OHLCV history with continuous aggregates |
| Orchestration | Kubernetes | HPA for WS gateways, rolling deploys |

## Configuration

See [`config.yaml`](config.yaml) for all configuration options.

## Case Study

The full system design document including architecture decisions, stress analysis, incident management, migration planning, team leadership approach, and budgeting is in [`case-study-response.md`](case-study-response.md).
