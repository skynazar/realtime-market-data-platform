# Scaling & Budget Analysis

## Infrastructure Scaling Model

```mermaid
graph LR
    subgraph Scaling Dimensions
        direction TB
        U[Users / DAU]
        S[Data Sources]
        T[Tickers]
    end

    subgraph Affected Components
        direction TB
        U -->|scales| WSG[WS Gateway Pods]
        U -->|scales| NET[Network Egress]
        U -->|scales| ALE[Alert Engine]

        S -->|scales| SA[Source Adapters]
        S -->|scales| KF[Kafka Throughput]
        S -->|scales| NRM[Normalizer CPU]

        T -->|scales| RD[Redis Memory]
        T -->|scales| TS[TimescaleDB Storage]
        T -->|scales| KP[Kafka Partitions]
    end

    style U fill:#e8f5e9
    style S fill:#e1f5fe
    style T fill:#fff3e0
```

## Cost Scaling by DAU

```mermaid
xychart-beta
    title "Monthly Infrastructure Cost by DAU"
    x-axis ["1M", "2M", "5M", "10M"]
    y-axis "Monthly Cost (USD)" 0 --> 40000
    bar [13130, 16130, 21130, 33130]
    line [13130, 16130, 21130, 33130]
```

| DAU | Concurrent | WS Pods | Egress | Monthly Infra |
|-----|-----------|---------|--------|---------------|
| 1M | 200K | 8 | 5TB | $13,130 |
| 2M | 400K | 16 | 10TB | $16,130 |
| 5M | 1M | 40 | 25TB | $21,130 |
| 10M | 2M | 80 | 50TB | $33,130 |

**Key insight:** User scaling only affects the fan-out layer (WS Gateway + egress). The ingestion and processing pipeline cost remains constant.

## Cost Scaling by Data Sources

```mermaid
xychart-beta
    title "Monthly Infrastructure Cost by Source Count"
    x-axis ["10", "25", "50", "100"]
    y-axis "Monthly Cost (USD)" 0 --> 25000
    bar [13130, 15630, 19130, 24130]
    line [13130, 15630, 19130, 24130]
```

| Sources | Adapter Pods | Kafka Throughput | Monthly Delta |
|---------|-------------|-----------------|---------------|
| 10 | 20 | ~50K msg/s | baseline |
| 25 | 50 | ~125K msg/s | +$2,500 |
| 50 | 100 | ~250K msg/s | +$6,000 |
| 100 | 200 | ~500K msg/s | +$11,000 |

**Key insight:** Source scaling is the cheapest dimension. Adapters are lightweight.

## Cost Scaling by Tickers

```mermaid
xychart-beta
    title "Monthly Infrastructure Cost by Ticker Count"
    x-axis ["5K", "10K", "25K", "100K"]
    y-axis "Monthly Cost (USD)" 0 --> 25000
    bar [13130, 14130, 15130, 21130]
    line [13130, 14130, 15130, 21130]
```

| Tickers | Redis Memory | TimescaleDB/yr | Monthly Delta |
|---------|-------------|---------------|---------------|
| 5K | 48GB | 1TB | baseline |
| 10K | 56GB | 2TB | +$1,000 |
| 25K | 64GB | 5TB | +$2,000 |
| 100K | 128GB | 20TB | +$8,000 |

## Team Structure

```mermaid
graph TB
    subgraph Team["Market Data Platform Team (8 people)"]
        TL[Tech Lead / Architect<br/><i>1 person</i>]

        subgraph Core["Core Platform (3 Senior)"]
            SE1[Senior BE #1<br/><i>Ingestion + Adapters</i>]
            SE2[Senior BE #2<br/><i>Normalizer + Processing</i>]
            SE3[Senior BE #3<br/><i>Serving Layer + Gateway</i>]
        end

        subgraph Features["Feature Dev (2 Mid)"]
            ME1[Mid BE #1<br/><i>Alert Engine + Integration</i>]
            ME2[Mid BE #2<br/><i>OHLCV + Charts API</i>]
        end

        SRE[SRE / DevOps<br/><i>Infra, monitoring, on-call</i>]
        QA[QA Engineer<br/><i>Load testing, integration tests</i>]
    end

    TL --> Core
    TL --> Features
    TL --> SRE
    TL --> QA

    style Team fill:#f5f5f5
    style Core fill:#e8f5e9
    style Features fill:#e1f5fe
```

## Budget Summary

```mermaid
pie title Annual Budget Breakdown ($677K)
    "Senior Engineers (3)" : 210000
    "Tech Lead" : 90000
    "Mid Engineers (2)" : 100000
    "SRE" : 70000
    "QA" : 50000
    "Infrastructure" : 157560
```

## Scale Scenarios

```mermaid
xychart-beta
    title "Total Annual Cost by Scale"
    x-axis ["Baseline", "5x Users", "5x All", "10x All"]
    y-axis "Annual Cost (USD, thousands)" 0 --> 1800
    bar [677, 913, 1179, 1701]
```

| Scale | Monthly Infra | Annual People | Total Annual |
|-------|--------------|---------------|-------------|
| Baseline (1M DAU, 10 src, 5K tickers) | $13,130 | $520,000 | **$677,560** |
| 5x Users (5M DAU) | $21,130 | $660,000 | **$913,560** |
| 5x Everything | $31,630 | $800,000 | **$1,179,560** |
| 10x Everything | $55,130 | $1,040,000 | **$1,701,560** |

**People are always 70-80% of cost.** Infrastructure scales sub-linearly due to architectural separation of concerns.
