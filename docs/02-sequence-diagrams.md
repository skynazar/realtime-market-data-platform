# Sequence Diagrams

## 1. Ticker Ingestion Flow (Source → Client)

End-to-end flow from upstream exchange to mobile client receiving a price update.

```mermaid
sequenceDiagram
    participant EX as Binance Exchange
    participant SA as Source Adapter
    participant KF as Redpanda (Kafka)
    participant NR as Normalizer
    participant RD as Redis Cluster
    participant WG as WS Gateway
    participant MC as Mobile Client

    EX->>SA: WebSocket ticker message<br/>(raw JSON)
    activate SA
    SA->>SA: Parse & validate message
    SA->>SA: Stamp server-receive time
    SA->>KF: Publish to raw.binance.tickers<br/>(key: symbol)
    deactivate SA

    KF->>NR: Consume raw ticker
    activate NR
    NR->>NR: Update per-source price state
    NR->>NR: Prune stale sources (>60s)
    NR->>NR: Compute median price across sources
    NR->>NR: Outlier check (>2% deviation → skip)
    NR->>NR: Compute best bid/offer
    NR->>NR: Assign sequence number
    NR->>KF: Publish to normalized.tickers
    NR->>RD: SET ticker:{symbol} (latest state)
    NR->>RD: PUBLISH channel:ticker:{symbol}
    NR->>RD: ZADD top_movers (by |change%|)
    deactivate NR

    RD-->>WG: Pub/Sub message on channel:ticker:{symbol}
    activate WG
    WG->>WG: Check client subscriptions
    WG->>WG: Throttle (max 4/sec per symbol)
    WG->>MC: WebSocket: ticker update JSON
    deactivate WG
```

## 2. Client WebSocket Subscription Flow

How a mobile client connects, subscribes, and receives data.

```mermaid
sequenceDiagram
    participant MC as Mobile Client
    participant LB as Load Balancer
    participant WG as WS Gateway
    participant RD as Redis

    MC->>LB: HTTP Upgrade: wss://stream.../v1/market
    LB->>WG: Route to gateway node (L4)
    WG->>MC: 101 Switching Protocols

    Note over MC,WG: WebSocket connection established

    MC->>WG: {"action":"subscribe",<br/>"channels":["ticker.BTC-USDT"]}
    activate WG

    WG->>WG: Validate subscription<br/>(check max 20 subs per conn)
    WG->>RD: SUBSCRIBE channel:ticker:BTC-USDT
    WG->>RD: GET ticker:BTC-USDT (initial snapshot)
    RD-->>WG: Latest ticker data

    WG->>MC: {"type":"subscribed","channel":"ticker.BTC-USDT"}
    WG->>MC: {"type":"ticker","symbol":"BTC-USDT",<br/>"price":98520,...} (snapshot)
    deactivate WG

    loop Every price update (throttled 4/sec)
        RD-->>WG: Pub/Sub: new ticker data
        WG->>MC: {"type":"ticker","symbol":"BTC-USDT",...}
    end

    loop Every 15 seconds
        WG->>MC: {"type":"heartbeat","ts":...}
        MC->>WG: {"action":"pong"}
    end

    Note over MC,WG: If no pong in 30s → server closes connection

    MC->>WG: {"action":"unsubscribe",<br/>"channels":["ticker.BTC-USDT"]}
    WG->>RD: UNSUBSCRIBE channel:ticker:BTC-USDT
```

## 3. OHLCV Candle Aggregation

How raw ticks are aggregated into OHLCV candles across multiple intervals.

```mermaid
sequenceDiagram
    participant KF as Redpanda
    participant AG as OHLCV Aggregator
    participant RD as Redis
    participant TS as TimescaleDB
    participant MC as Mobile Client

    KF->>AG: Consume normalized.tickers
    activate AG

    AG->>AG: For each interval (1s, 1m, 5m, 1h, 1d):<br/>compute window bucket
    AG->>AG: Update candle state<br/>(O/H/L/C/V)

    AG->>RD: SET ohlcv:{symbol}:{interval}<br/>(in-progress candle, closed=false)
    deactivate AG

    Note over AG: Live chart shows in-progress candle

    RD-->>MC: In-progress candle via WS<br/>{"type":"ohlcv","closed":false,...}

    Note over AG: Window closes (+ 5s watermark)

    activate AG
    AG->>AG: Finalize candle (closed=true)
    AG->>KF: Publish to aggregated.ohlcv.1m
    AG->>RD: SET ohlcv:{symbol}:{interval} (final)
    AG->>TS: INSERT candle row
    deactivate AG

    RD-->>MC: Final candle via WS<br/>{"type":"ohlcv","closed":true,...}
```

## 4. Price Alert Triggering

How user-configured alerts are evaluated and notifications dispatched.

```mermaid
sequenceDiagram
    participant KF as Redpanda
    participant AE as Alert Engine
    participant DB as Alert Store (DB)
    participant PN as Push Notification<br/>(Firebase/APNs)
    participant MC as Mobile Client

    KF->>AE: Consume normalized.tickers<br/>(BTC-USDT price = $99,500)
    activate AE

    AE->>AE: Check in-memory alert cache<br/>for BTC-USDT

    alt Cache miss
        AE->>DB: GetActiveAlerts("BTC-USDT")
        DB-->>AE: [Alert: user123, price >= $99,000]
    end

    AE->>AE: Evaluate: $99,500 >= $99,000?<br/>→ YES, trigger!

    AE->>DB: MarkTriggered(alert_id)

    AE->>KF: Publish to alerts.triggers

    AE->>PN: Send push notification<br/>"BTC-USDT hit $99,500!"
    deactivate AE

    PN->>MC: Push notification
    MC->>MC: Display alert banner
```

## 5. Pre-Trade Price Validation (gRPC)

How the Order Service validates a trade price against live market data.

```mermaid
sequenceDiagram
    participant US as User
    participant OS as Order Service
    participant GP as gRPC API
    participant RD as Redis

    US->>OS: Place buy order<br/>BTC-USDT @ $98,000

    OS->>GP: ValidatePrice(<br/>symbol: "BTC-USDT",<br/>proposed: 98000,<br/>max_deviation: 1.0%)
    activate GP

    GP->>RD: GET ticker:BTC-USDT
    RD-->>GP: {price: 98520, bid: 98500, ask: 98525}

    GP->>GP: Compute deviation:<br/>|98000 - 98520| / 98520 = 0.53%

    GP->>GP: 0.53% < 1.0% → VALID

    GP-->>OS: ValidatePriceResponse {<br/>valid: true,<br/>market_price: 98520,<br/>deviation_pct: 0.53}
    deactivate GP

    OS->>OS: Proceed with order execution
    OS-->>US: Order placed successfully
```

## 6. Source Adapter Reconnection (Circuit Breaker)

How the system handles an upstream source disconnection.

```mermaid
sequenceDiagram
    participant BN as Binance Exchange
    participant SA as Source Adapter
    participant CB as Circuit Breaker
    participant KF as Redpanda
    participant MON as Monitoring

    SA->>BN: WebSocket connected ✓
    loop Normal operation
        BN->>SA: Ticker messages
        SA->>KF: Publish to raw.binance.tickers
    end

    BN--xSA: Connection dropped!
    activate SA

    SA->>MON: source.binance.health = DOWN
    SA->>CB: Open circuit breaker

    Note over SA,BN: Exponential backoff reconnection

    SA->>BN: Reconnect attempt #1 (1s delay)
    BN--xSA: Connection refused

    SA->>BN: Reconnect attempt #2 (2s delay)
    BN--xSA: Connection refused

    SA->>BN: Reconnect attempt #3 (4s delay)
    BN->>SA: Connection established ✓
    deactivate SA

    SA->>SA: Re-subscribe to all symbols
    SA->>MON: source.binance.health = UP
    SA->>CB: Close circuit breaker<br/>(after 3 successful heartbeats)

    loop Normal operation resumes
        BN->>SA: Ticker messages
        SA->>KF: Publish to raw.binance.tickers
    end
```

## 7. App Cold Start (REST Snapshot + WS Upgrade)

How a mobile app loads initial data and transitions to live streaming.

```mermaid
sequenceDiagram
    participant MC as Mobile App
    participant CDN as Cloudflare CDN
    participant REST as REST API
    participant RD as Redis
    participant WG as WS Gateway

    MC->>MC: App launch

    par Fetch initial data
        MC->>CDN: GET /v1/snapshot
        alt CDN cache hit (TTL 1s)
            CDN-->>MC: Cached snapshot (all tickers)
        else CDN cache miss
            CDN->>REST: Forward request
            REST->>RD: GET ticker:* (pipeline)
            RD-->>REST: All latest tickers
            REST-->>CDN: Snapshot response
            CDN-->>MC: Fresh snapshot
        end
    and Establish WebSocket
        MC->>WG: WSS upgrade /v1/market
        WG-->>MC: 101 Connected
    end

    MC->>MC: Render initial UI with snapshot data

    MC->>WG: Subscribe to watchlist symbols
    WG-->>MC: Subscription acks + snapshots

    loop Live updates
        WG->>MC: Real-time ticker updates
        MC->>MC: Update UI in real-time
    end

    Note over MC: Seamless transition from<br/>REST snapshot → WebSocket live
```
