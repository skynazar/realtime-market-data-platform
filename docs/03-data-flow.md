# Data Flow & Message Schema

## Kafka Topic Topology

```mermaid
graph LR
    subgraph Raw Topics["Raw Topics (per source)"]
        RT1[raw.binance.tickers]
        RT2[raw.coinbase.tickers]
        RT3[raw.idx.tickers]
        RT4[raw.yahoo.tickers]
    end

    subgraph Normalized["Normalized Topics"]
        NT[normalized.tickers]
    end

    subgraph Aggregated["Aggregated Topics"]
        A1[aggregated.ohlcv.1s]
        A2[aggregated.ohlcv.1m]
        A3[aggregated.ohlcv.5m]
        A4[aggregated.ohlcv.1h]
        A5[aggregated.ohlcv.1d]
    end

    subgraph Alert["Alert Topics"]
        AL[alerts.triggers]
    end

    SA1[Source Adapter<br/>Binance] --> RT1
    SA2[Source Adapter<br/>Coinbase] --> RT2
    SA3[Source Adapter<br/>IDX] --> RT3
    SA4[Source Adapter<br/>Yahoo] --> RT4

    RT1 --> NRM[Normalizer]
    RT2 --> NRM
    RT3 --> NRM
    RT4 --> NRM

    NRM --> NT

    NT --> AGG[OHLCV Aggregator]
    NT --> ALE[Alert Engine]

    AGG --> A1
    AGG --> A2
    AGG --> A3
    AGG --> A4
    AGG --> A5

    ALE --> AL

    style Raw Topics fill:#fff3e0
    style Normalized fill:#e8f5e9
    style Aggregated fill:#e1f5fe
    style Alert fill:#fce4ec
```

## Message Schemas

### Raw Ticker (per-source)

```json
{
  "symbol": "BTC-USDT",
  "asset_class": "crypto",
  "price": 98520.50,
  "bid": 98518.00,
  "ask": 98522.00,
  "volume_24h": 42150.83,
  "change_pct": 2.34,
  "ts": "2024-12-01T10:30:45.123Z",
  "source_ts": "2024-12-01T10:30:45.100Z",
  "source": "binance",
  "seq": 0
}
```

### Normalized Ticker

```json
{
  "symbol": "BTC-USDT",
  "asset_class": "crypto",
  "price": 98519.75,
  "bid": 98518.00,
  "ask": 98520.50,
  "volume_24h": 42150.83,
  "change_pct": 2.34,
  "ts": "2024-12-01T10:30:45.130Z",
  "source_ts": "2024-12-01T10:30:45.100Z",
  "source": "normalized",
  "seq": 4829103
}
```

**Key differences from raw:**
- `price` = median across all sources
- `bid` = best (highest) bid across sources
- `ask` = best (lowest) ask across sources
- `seq` = monotonically increasing per symbol
- Outlier prices (>2% from median) are filtered out

### OHLCV Candle

```json
{
  "symbol": "BTC-USDT",
  "interval": "1m",
  "o": 98500.00,
  "h": 98650.00,
  "l": 98480.00,
  "c": 98520.50,
  "v": 12.45,
  "ts_open": "2024-12-01T10:30:00.000Z",
  "closed": true
}
```

## Redis Key Structure

```mermaid
graph TD
    subgraph Redis Keys
        T["`**ticker:{symbol}**
        Latest normalized ticker
        TTL: 5min`"]

        O["`**ohlcv:{symbol}:{interval}**
        Current candle state
        TTL: 5min`"]

        TM["`**top_movers**
        Sorted set by |change%|
        No TTL`"]
    end

    subgraph Redis Pub/Sub Channels
        C["`**channel:ticker:{symbol}**
        Live updates for WS fan-out
        Per-symbol channel`"]
    end

    style T fill:#e8f5e9
    style O fill:#e1f5fe
    style TM fill:#fff3e0
    style C fill:#fce4ec
```

| Key Pattern | Type | Purpose | TTL |
|-------------|------|---------|-----|
| `ticker:{symbol}` | String (JSON) | Latest normalized ticker | 5 min |
| `ohlcv:{symbol}:{interval}` | String (JSON) | Current/recent candle | 5 min |
| `top_movers` | Sorted Set | Symbols ranked by abs change % | None |
| `channel:ticker:{symbol}` | Pub/Sub channel | Real-time fan-out to WS gateways | N/A |

## Data Retention Policy

```mermaid
graph LR
    subgraph Kafka/Redpanda
        RAW["Raw topics<br/><b>24 hours</b>"]
        NRM["Normalized topics<br/><b>7 days</b>"]
        OHLCV["OHLCV topics<br/><b>30 days</b>"]
    end

    subgraph TimescaleDB
        T1S["1s candles<br/><b>7 days</b>"]
        T1M["1m candles<br/><b>90 days</b>"]
        T5M["5m candles<br/><b>1 year</b>"]
        T1H["1h candles<br/><b>3 years</b>"]
        T1D["1d candles<br/><b>forever</b>"]
    end

    RAW -.->|"replay for<br/>recovery"| NRM
    NRM -.->|"recompute<br/>candles"| OHLCV

    style Kafka/Redpanda fill:#fff3e0
    style TimescaleDB fill:#e1f5fe
```
