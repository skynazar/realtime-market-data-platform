# Architecture Overview

## System Context Diagram

```mermaid
C4Context
    title Realtime Market Data Platform - System Context

    Person(mobile_user, "Mobile User", "Views live prices, charts, sets alerts")
    Person(web_user, "Web User", "Views live prices and charts")

    System(platform, "Market Data Platform", "Ingests, normalizes, and serves realtime market data")

    System_Ext(binance, "Binance", "Crypto exchange WebSocket feed")
    System_Ext(coinbase, "Coinbase", "Crypto exchange WebSocket feed")
    System_Ext(idx, "IDX", "Indonesia Stock Exchange feed")
    System_Ext(yahoo, "Yahoo Finance", "Stock data REST API")

    System_Ext(order_svc, "Order Service", "Pre-trade price validation")
    System_Ext(risk_svc, "Risk Service", "Stop-loss / Take-profit checks")
    System_Ext(analytics, "Analytics Pipeline", "Market analytics & reporting")
    System_Ext(push, "Push Notification", "Firebase / APNs alerts")

    Rel(binance, platform, "WebSocket stream")
    Rel(coinbase, platform, "WebSocket stream")
    Rel(idx, platform, "Market feed")
    Rel(yahoo, platform, "REST polling")

    Rel(platform, mobile_user, "WebSocket / REST")
    Rel(platform, web_user, "WebSocket / REST")
    Rel(platform, order_svc, "gRPC")
    Rel(platform, risk_svc, "gRPC")
    Rel(platform, analytics, "gRPC streaming")
    Rel(platform, push, "Alert notifications")
```

## High-Level Architecture

```mermaid
graph TB
    subgraph Sources["Data Sources"]
        BN[Binance WS]
        CB[Coinbase WS]
        IDX[IDX Feed]
        YF[Yahoo Finance]
        SN[Source N...]
    end

    subgraph Ingestion["Ingestion Layer"]
        SA1[Source Adapter<br/>Binance]
        SA2[Source Adapter<br/>Coinbase]
        SA3[Source Adapter<br/>IDX]
        SA4[Source Adapter<br/>Yahoo]
    end

    subgraph Broker["Message Broker"]
        K1[raw.binance.tickers]
        K2[raw.coinbase.tickers]
        K3[raw.idx.tickers]
        KN[normalized.tickers]
        KO[aggregated.ohlcv.*]
        KA[alerts.triggers]
    end

    subgraph Processing["Processing Layer"]
        NRM[Normalizer<br/><i>dedup, best price,<br/>outlier detection</i>]
        AGG[OHLCV Aggregator<br/><i>1s/1m/5m/1h/1d<br/>tumbling windows</i>]
        ALE[Alert Engine<br/><i>price thresholds,<br/>stop-loss/TP</i>]
    end

    subgraph Storage["Storage Layer"]
        RD[(Redis Cluster<br/><i>live cache + pub/sub</i>)]
        TS[(TimescaleDB<br/><i>OHLCV history</i>)]
    end

    subgraph Serving["Serving Layer"]
        WSG[WebSocket Gateway<br/><i>fan-out to clients</i>]
        REST[REST API<br/><i>snapshots, OHLCV</i>]
        GRPC[gRPC API<br/><i>internal services</i>]
    end

    subgraph Clients["Consumers"]
        MOB[Mobile Apps]
        WEB[Web App]
        ORD[Order Service]
        RSK[Risk Service]
        ANL[Analytics]
    end

    BN --> SA1
    CB --> SA2
    IDX --> SA3
    YF --> SA4

    SA1 --> K1
    SA2 --> K2
    SA3 --> K3

    K1 --> NRM
    K2 --> NRM
    K3 --> NRM

    NRM --> KN
    NRM --> RD

    KN --> AGG
    KN --> ALE

    AGG --> KO
    AGG --> RD
    AGG --> TS

    ALE --> KA

    RD --> WSG
    RD --> REST
    RD --> GRPC
    TS --> REST
    TS --> GRPC

    WSG --> MOB
    WSG --> WEB
    REST --> MOB
    REST --> WEB
    GRPC --> ORD
    GRPC --> RSK
    GRPC --> ANL

    style Sources fill:#e1f5fe
    style Ingestion fill:#f3e5f5
    style Broker fill:#fff3e0
    style Processing fill:#e8f5e9
    style Storage fill:#fce4ec
    style Serving fill:#e0f2f1
    style Clients fill:#f5f5f5
```

## Component Responsibilities

| Component | Responsibility | Scaling Strategy |
|-----------|---------------|------------------|
| Source Adapter | Connect to upstream, parse, publish raw tickers | 1 per source (active-passive pair) |
| Redpanda | Buffer, order, replay messages | Partitioned by symbol hash |
| Normalizer | Dedup, best bid/offer, outlier detection | Horizontal by Kafka partition |
| OHLCV Aggregator | Tumbling window candle computation | Horizontal by symbol partition |
| Alert Engine | Evaluate user alerts, dispatch notifications | Horizontal by user shard |
| Redis Cluster | Live ticker cache, pub/sub fan-out | 6-node cluster, sharded by key |
| TimescaleDB | OHLCV candle history, continuous aggregates | Hypertables, compression |
| WebSocket Gateway | Client connections, subscription management | Horizontal by connection count |
| REST API | Snapshot and historical data queries | Horizontal, CDN-cached |
| gRPC API | Internal service price lookups | Horizontal by request load |
