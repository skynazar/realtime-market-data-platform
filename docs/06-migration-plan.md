# Migration Plan — From Existing System

## Migration Phases Overview

```mermaid
gantt
    title Migration Timeline
    dateFormat YYYY-MM-DD
    axisFormat %b %d

    section Phase 0 - Shadow
    Deploy new platform (shadow mode)     :p0a, 2024-01-01, 7d
    Validate data quality vs old system   :p0b, after p0a, 7d

    section Phase 1 - Dual Write
    Internal services read from new       :p1a, after p0b, 7d
    Monitor divergence dashboard          :p1b, after p0b, 7d

    section Phase 2 - Canary
    5% mobile traffic to new platform     :p2a, after p1a, 7d
    Monitor latency, errors, crash rate   :p2b, after p1a, 7d

    section Phase 3 - Rollout
    Scale to 50% traffic                  :p3a, after p2a, 5d
    Scale to 90% traffic                  :p3b, after p3a, 4d
    Scale to 100% traffic                 :p3c, after p3b, 3d

    section Phase 4 - Cleanup
    Old system in standby (2 weeks)       :p4a, after p3c, 14d
    Decommission old system               :p4b, after p4a, 3d
    Backfill historical data              :p4c, after p3c, 7d

    section Milestones
    Go/No-Go: Canary                      :milestone, after p1a, 0d
    Go/No-Go: Full Rollout                :milestone, after p2a, 0d
    Migration Complete                    :milestone, after p4b, 0d
```

## Phase 0: Shadow Mode

```mermaid
graph LR
    subgraph Sources
        EX[Exchange Feeds]
    end

    subgraph Old["Existing System (Production)"]
        OLD[Old Market Data Service]
    end

    subgraph New["New Platform (Shadow)"]
        NEW[New Market Data Platform]
        COMP[Comparator Service]
    end

    subgraph Clients
        CL[Mobile / Web / Backend]
    end

    EX --> OLD
    EX --> NEW
    OLD --> CL

    OLD -.->|prices| COMP
    NEW -.->|prices| COMP
    COMP -.->|divergence log| DASH[Dashboard]

    style Old fill:#e8f5e9
    style New fill:#fff3e0

    linkStyle 3 stroke:#999,stroke-dasharray: 5 5
    linkStyle 4 stroke:#999,stroke-dasharray: 5 5
    linkStyle 5 stroke:#999,stroke-dasharray: 5 5
```

**Validation Criteria:**
- Price divergence < 0.01% for 95th percentile
- Latency p99 of new system < old system
- No data gaps > 5s for any symbol
- All 5K tickers present in new system

## Phase 2: Canary Traffic Split

```mermaid
graph TB
    subgraph Clients
        M1[Mobile Users<br/>95%]
        M2[Mobile Users<br/>5% canary]
    end

    subgraph Feature Flag
        FF[Feature Flag Service<br/><i>LaunchDarkly / internal</i>]
    end

    subgraph Old System
        OWS[Old WebSocket Server]
        OAPI[Old REST API]
    end

    subgraph New Platform
        NWS[New WS Gateway]
        NAPI[New REST API]
    end

    FF -->|old| M1
    FF -->|new| M2

    M1 --> OWS
    M1 --> OAPI
    M2 --> NWS
    M2 --> NAPI

    style Old System fill:#fff3e0
    style New Platform fill:#e8f5e9
```

**Canary Success Criteria:**
| Metric | Threshold | Action if Failed |
|--------|-----------|-----------------|
| Error rate (5xx) | < 0.1% | Rollback immediately |
| WS latency p99 | < 200ms | Investigate, don't proceed |
| Client crash rate | No increase vs control | Rollback immediately |
| Price accuracy | < 0.01% divergence | Investigate |
| Chart rendering | Visual QA pass | Fix before proceeding |

## Rollback Strategy

```mermaid
flowchart TD
    A[Issue Detected<br/>During Migration] --> B{Severity?}

    B -->|SEV-1: Data loss,<br/>crashes, wrong prices| C[IMMEDIATE ROLLBACK]
    B -->|SEV-2: Latency,<br/>minor issues| D{Can fix in<br/><30 min?}
    B -->|SEV-3: Cosmetic,<br/>non-blocking| E[Fix forward,<br/>don't rollback]

    C --> F[Shift traffic back<br/>to old system<br/><i>~1 min via LB config</i>]

    D -->|Yes| G[Pause rollout,<br/>apply fix,<br/>verify, resume]
    D -->|No| F

    F --> H[Post-mortem,<br/>fix root cause,<br/>retry migration]

    style C fill:#f44336,color:white
    style F fill:#ff9800,color:white
    style E fill:#4caf50,color:white
    style G fill:#2196f3,color:white
```

**Key rollback property:** At every phase, the old system remains fully operational and serving traffic. Rollback = change load balancer config. No data migration or state synchronization needed for rollback.
