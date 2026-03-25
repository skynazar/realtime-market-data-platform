# Deployment Architecture

## Kubernetes Deployment Topology

```mermaid
graph TB
    subgraph Internet
        USR[Users / Mobile Apps]
        EX[Exchange Feeds<br/>Binance, Coinbase, IDX]
    end

    subgraph Edge["Edge Layer (Cloudflare)"]
        CF[Cloudflare CDN<br/>+ WebSocket Proxy<br/>+ DDoS Protection]
    end

    subgraph K8s["Kubernetes Cluster"]
        subgraph Ingress
            LB[L4 Load Balancer<br/>TCP passthrough]
        end

        subgraph Services["Application Services"]
            SA[Source Adapters<br/>2 pods per source<br/><i>active-passive</i>]
            NRM[Normalizer<br/>6 pods<br/><i>consumer group</i>]
            AGG[Aggregator<br/>4 pods<br/><i>consumer group</i>]
            ALE[Alert Engine<br/>4 pods<br/><i>consumer group</i>]
            WSG[WS Gateway<br/>8-40 pods<br/><i>HPA on connections</i>]
            RESTAPI[REST API<br/>4 pods]
            GRPCAPI[gRPC API<br/>4 pods]
        end

        subgraph Data["Stateful Services"]
            RP[Redpanda<br/>3 nodes<br/>256 partitions]
            RD[Redis Cluster<br/>6 nodes<br/>48GB total]
            TS[TimescaleDB<br/>Primary + Replica]
        end

        subgraph Observability
            PROM[Prometheus]
            GRAF[Grafana]
            ALERT[Alertmanager]
        end
    end

    USR --> CF
    CF --> LB
    LB --> WSG
    LB --> RESTAPI
    EX --> SA

    SA --> RP
    RP --> NRM
    RP --> AGG
    RP --> ALE
    NRM --> RD
    NRM --> RP
    AGG --> RD
    AGG --> TS
    AGG --> RP
    RD --> WSG
    RD --> RESTAPI
    RD --> GRPCAPI
    TS --> RESTAPI
    TS --> GRPCAPI

    SA -.-> PROM
    NRM -.-> PROM
    WSG -.-> PROM
    PROM --> GRAF
    PROM --> ALERT

    style Edge fill:#fff3e0
    style Services fill:#e8f5e9
    style Data fill:#e1f5fe
    style Observability fill:#f3e5f5
```

## Pod Scaling Strategy

```mermaid
graph LR
    subgraph HPA Rules
        direction TB
        WSG_HPA["WS Gateway HPA<br/>───────────────<br/>min: 4 pods<br/>max: 40 pods<br/>target: 25K conn/pod<br/>or CPU 60%"]

        REST_HPA["REST API HPA<br/>───────────────<br/>min: 2 pods<br/>max: 20 pods<br/>target: CPU 70%"]

        NRM_HPA["Normalizer<br/>───────────────<br/>Fixed: 6 pods<br/>(1 per Kafka partition<br/>consumer group)"]

        AGG_HPA["Aggregator<br/>───────────────<br/>Fixed: 4 pods<br/>(partition-aware)"]

        SA_HPA["Source Adapter<br/>───────────────<br/>Fixed: 2 per source<br/>(active-passive)"]
    end

    style WSG_HPA fill:#e8f5e9
    style REST_HPA fill:#e8f5e9
    style NRM_HPA fill:#e1f5fe
    style AGG_HPA fill:#e1f5fe
    style SA_HPA fill:#fff3e0
```

## Failure Domains

```mermaid
graph TB
    subgraph FD1["Failure Domain 1: Source Loss"]
        S1[Source goes down]
        S1 --> CB[Circuit breaker opens]
        CB --> FB1[Fall back to remaining sources]
        FB1 --> AUTO[Auto-reconnect with backoff]
    end

    subgraph FD2["Failure Domain 2: Redis Failure"]
        R1[Redis node failure]
        R1 --> RSH[Redis Cluster reshards]
        RSH --> WSFALL[WS Gateway: read from Kafka directly]
        WSFALL --> RECO[Redis recovers, resumes normal path]
    end

    subgraph FD3["Failure Domain 3: Kafka Failure"]
        K1[Redpanda broker failure]
        K1 --> REP[Replication factor 3 → survive 1 failure]
        REP --> BUF[Source adapters buffer locally 60s]
        BUF --> KRECON[Broker recovers, backlog drained]
    end

    subgraph FD4["Failure Domain 4: WS Gateway Crash"]
        W1[Gateway pod crash]
        W1 --> K8SREP[K8s restarts pod]
        W1 --> CLIRECON[Clients auto-reconnect]
        CLIRECON --> SNAP[Receive full snapshot on re-subscribe]
    end

    style FD1 fill:#fff3e0
    style FD2 fill:#fce4ec
    style FD3 fill:#f3e5f5
    style FD4 fill:#e1f5fe
```

## Network Architecture

```mermaid
graph TB
    subgraph Public
        INET[Internet]
    end

    subgraph DMZ["DMZ / Edge"]
        CF[Cloudflare]
        CFTUN[Cloudflare Tunnel<br/>or Origin Pull]
    end

    subgraph VPC["VPC (Private Network)"]
        subgraph Public Subnet
            ALB[Application Load Balancer]
        end

        subgraph Private Subnet
            WSG[WS Gateway Pods]
            REST[REST API Pods]
        end

        subgraph Internal Subnet
            SA[Source Adapters]
            NRM[Normalizer]
            AGG[Aggregator]
            ALE[Alert Engine]
            GRPC[gRPC API]
        end

        subgraph Data Subnet
            RP[Redpanda Cluster]
            RD[Redis Cluster]
            TS[TimescaleDB]
        end
    end

    INET --> CF
    CF --> CFTUN
    CFTUN --> ALB
    ALB --> WSG
    ALB --> REST

    SA --> RP
    NRM --> RP
    NRM --> RD
    AGG --> RP
    AGG --> RD
    AGG --> TS
    WSG --> RD
    REST --> RD
    REST --> TS
    GRPC --> RD
    GRPC --> TS

    style DMZ fill:#fff3e0
    style Public Subnet fill:#e8f5e9
    style Private Subnet fill:#e1f5fe
    style Internal Subnet fill:#f3e5f5
    style Data Subnet fill:#fce4ec
```
