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

## Design Documents

| Document | Description |
|----------|-------------|
| [Architecture Overview](docs/01-architecture-overview.md) | System context, high-level architecture diagram, component responsibilities |
| [Sequence Diagrams](docs/02-sequence-diagrams.md) | Ticker ingestion, WebSocket subscription, OHLCV aggregation, alert triggering, pre-trade validation, reconnection, app cold start |
| [Data Flow & Schemas](docs/03-data-flow.md) | Kafka topic topology, message schemas, Redis key structure, retention policies |
| [Deployment Architecture](docs/04-deployment-architecture.md) | Kubernetes topology, pod scaling strategy, failure domains, network architecture |
| [SOS Incident Management](docs/05-sos-incident-flow.md) | Incident timeline, response flowchart, communication flow, prevention architecture |
| [Migration Plan](docs/06-migration-plan.md) | 4-phase migration (shadow → canary → rollout → decommission), rollback strategy |
| [Scaling & Budget](docs/07-scaling-budget.md) | Cost scaling analysis by DAU/sources/tickers, team structure, budget breakdown |

## Case Study

The full written case study response (Parts A-D) is in [`case-study-response.md`](case-study-response.md).
