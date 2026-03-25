# Head of Engineering — Case Study Response

---

## Part A — Realtime Market Data Platform

### End-to-End Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           DATA SOURCE LAYER                                 │
│                                                                             │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐         │
│  │ Binance  │ │  Coinbase │ │   IDX    │ │  Yahoo   │ │  Source N │         │
│  │   WS     │ │    WS    │ │  Feed    │ │ Finance  │ │    WS    │         │
│  └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘         │
│       │             │            │             │            │               │
│       └─────────────┴────────┬───┴─────────────┴────────────┘               │
│                              │                                              │
└──────────────────────────────┼──────────────────────────────────────────────┘
                               ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                        INGESTION LAYER                                       │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────┐                │
│  │          Source Adapter Pool (per-source process)        │                │
│  │                                                         │                │
│  │  • Reconnection with exponential backoff                │                │
│  │  • Per-source health monitoring                         │                │
│  │  • Raw message validation & timestamping                │                │
│  │  • Dead letter queue for malformed messages             │                │
│  └────────────────────────┬────────────────────────────────┘                │
│                           │                                                  │
│                           ▼                                                  │
│  ┌─────────────────────────────────────────────────────────┐                │
│  │              Apache Kafka / Redpanda                     │                │
│  │                                                         │                │
│  │  Topics:                                                │                │
│  │   • raw.{source}.tickers    (raw ingested data)         │                │
│  │   • normalized.tickers      (unified schema)            │                │
│  │   • aggregated.ohlcv.{1s|1m|5m|1h|1d}                  │                │
│  │   • alerts.triggers                                     │                │
│  │                                                         │                │
│  │  Partitioned by: ticker symbol (ordering guarantee)     │                │
│  └────────────────────────┬────────────────────────────────┘                │
│                           │                                                  │
└───────────────────────────┼──────────────────────────────────────────────────┘
                            ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                     PROCESSING LAYER                                         │
│                                                                              │
│  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────────────┐   │
│  │   Normalizer        │  │   OHLCV Aggregator  │  │   Alert Engine       │   │
│  │                    │  │                    │  │                      │   │
│  │  • Unified ticker  │  │  • Tumbling windows│  │  • Price threshold   │   │
│  │    schema          │  │    (1s/1m/5m/1h/1d)│  │  • Stop-loss/TP      │   │
│  │  • Symbol mapping  │  │  • Late-arrival    │  │  • % change alerts   │   │
│  │  • FX conversion   │  │    handling        │  │  • Push notification │   │
│  │  • Deduplication   │  │  • Checkpoint to   │  │    dispatch          │   │
│  │  • Best-bid/offer  │  │    Redis           │  │                      │   │
│  │    cross-source    │  │                    │  │                      │   │
│  └────────┬───────────┘  └────────┬───────────┘  └──────────┬───────────┘   │
│           │                       │                          │               │
└───────────┼───────────────────────┼──────────────────────────┼───────────────┘
            ▼                       ▼                          ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                       SERVING LAYER                                          │
│                                                                              │
│  ┌─────────────────────────────────────┐  ┌────────────────────────────┐    │
│  │         Redis Cluster               │  │     TimescaleDB            │    │
│  │                                     │  │                            │    │
│  │  • Latest tick per symbol (hash)    │  │  • OHLCV candle history    │    │
│  │  • Sorted sets for top movers       │  │  • Continuous aggregates   │    │
│  │  • Pub/Sub for real-time fan-out    │  │  • Retention policies      │    │
│  │  • TTL-based cache for snapshots    │  │  • Hypertables by symbol   │    │
│  └──────────┬──────────────────────────┘  └─────────────┬──────────────┘    │
│             │                                           │                    │
│             ▼                                           ▼                    │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                    API Gateway (Kong / custom)                       │    │
│  │                                                                     │    │
│  │  ┌─────────────────┐    ┌──────────────────┐   ┌────────────────┐  │    │
│  │  │  WebSocket       │    │  REST API         │   │  gRPC (internal)│  │    │
│  │  │  Gateway         │    │                  │   │                │  │    │
│  │  │                 │    │  GET /tickers     │   │  PriceService  │  │    │
│  │  │  • Subscribe    │    │  GET /ohlcv/{sym} │   │  .GetPrice()   │  │    │
│  │  │  • Unsubscribe  │    │  GET /snapshot    │   │  .ValidatePrice│  │    │
│  │  │  • Heartbeat    │    │                  │   │  .StreamPrices()│  │    │
│  │  └────────┬────────┘    └────────┬─────────┘   └───────┬────────┘  │    │
│  │           │                      │                     │            │    │
│  └───────────┼──────────────────────┼─────────────────────┼────────────┘    │
│              │                      │                     │                  │
└──────────────┼──────────────────────┼─────────────────────┼──────────────────┘
               ▼                      ▼                     ▼
        ┌──────────┐          ┌──────────────┐      ┌──────────────┐
        │  Mobile  │          │   Web App     │      │  Backend     │
        │  Apps    │          │  (Charts)     │      │  Services    │
        └──────────┘          └──────────────┘      └──────────────┘
```

---

### 1. Client Interfaces & High-Level Contracts

#### WebSocket API (Mobile & Web — Live Pricing)

```
Endpoint: wss://stream.ajaib.co.id/v1/market

── Subscribe ──────────────────────────────────
→  { "action": "subscribe", "channels": ["ticker.BBCA", "ticker.BTC-IDR"] }
←  { "type": "subscribed", "channel": "ticker.BBCA", "ts": 1711234567890 }

── Ticker Update ──────────────────────────────
←  {
     "type": "ticker",
     "symbol": "BBCA",
     "asset_class": "stock",        // "stock" | "crypto"
     "price": 9825,
     "bid": 9820,
     "ask": 9825,
     "volume_24h": 48230100,
     "change_pct": 1.23,
     "ts": 1711234567891,            // server timestamp (epoch ms)
     "source_ts": 1711234567880,     // exchange timestamp
     "seq": 4829103                   // monotonic sequence for gap detection
   }

── OHLCV Candle (for charts) ──────────────────
→  { "action": "subscribe", "channels": ["ohlcv.BTC-IDR.1m"] }
←  {
     "type": "ohlcv",
     "symbol": "BTC-IDR",
     "interval": "1m",
     "o": 985200000, "h": 986100000, "l": 984800000, "c": 985900000,
     "v": 3.28,
     "ts_open": 1711234560000,
     "closed": false                  // true when candle is finalized
   }

── Heartbeat ──────────────────────────────────
←  { "type": "heartbeat", "ts": 1711234567900 }
→  { "action": "pong" }
   // No pong within 30s → server closes connection
```

**Client Contract Guarantees:**
- Messages delivered in `seq` order per symbol; client can detect gaps and request snapshot
- Reconnection: client receives a full snapshot on re-subscribe (no missed state)
- Stale data protection: if no update for a symbol in 60s, server sends explicit `{ "type": "stale", "symbol": "..." }` so clients can grey-out the price
- Rate: max 20 subscriptions per connection; batch subscribe supported

#### REST API (Snapshots, Historical Data)

```
GET /v1/tickers?symbols=BBCA,TLKM,BTC-IDR
GET /v1/ohlcv/BTC-IDR?interval=1h&from=2024-01-01&to=2024-01-31
GET /v1/snapshot                          // all latest prices (for app cold start)
```

- REST is cached via CDN (1s TTL for tickers, 60s for OHLCV)
- Used for app launch (initial paint) before WebSocket connects

#### gRPC API (Internal Backend Services)

```protobuf
service MarketDataService {
  // Synchronous price lookup — pre-trade validation, stop-loss checks
  rpc GetPrice(GetPriceRequest) returns (PriceResponse);

  // Validate a proposed trade price against current market
  rpc ValidatePrice(ValidatePriceRequest) returns (ValidatePriceResponse);

  // Server-streaming — alerts engine, analytics pipelines
  rpc StreamPrices(StreamPricesRequest) returns (stream PriceUpdate);
}
```

**Implementation Strategy:**

| Phase | Scope | Duration |
|-------|-------|----------|
| **Phase 1** | Crypto tickers only (5 sources), WebSocket + REST serving, Redis caching | 6 weeks |
| **Phase 2** | Add stock feeds (IDX), OHLCV aggregation, chart support | 4 weeks |
| **Phase 3** | gRPC internal API, alert engine, stop-loss/TP integration | 4 weeks |
| **Phase 4** | Multi-region, horizontal scaling, observability hardening | 4 weeks |

---

### 2. Major System Stress Factors & Mitigation

| Stress Factor | Impact | Mitigation |
|---------------|--------|------------|
| **Upstream source disconnection** | Missing price data → stale prices shown to users, failed trades | Per-source health monitor with circuit breaker. If a source drops, fall back to remaining sources with degraded confidence flag. Auto-reconnect with exponential backoff (max 30s). Alert on-call if >2 sources down simultaneously. |
| **Burst volume during market events** (e.g., IHSG open, BTC crash) | 10-50x normal message rate, potential consumer lag | Kafka absorbs bursts (retention buffer). Consumers scale horizontally by partition. Client-side throttle: max 4 updates/sec per symbol to mobile (batch intermediate ticks). Backend consumers process all ticks at full rate. |
| **WebSocket fan-out at scale** (1M DAU, ~200K concurrent connections) | Memory and CPU on WS gateway; single-server limit ~50K connections | WS gateway is stateless; scale horizontally behind L4 load balancer. Use Redis Pub/Sub for cross-node fan-out. Connection-level backpressure: if client can't keep up, drop intermediate ticks and send latest. |
| **Symbol explosion** (5K tickers across crypto + IDX) | Memory for per-symbol state; Kafka partition count | Partition by symbol hash into ~256 Kafka partitions (not 1:1). Redis hash-per-symbol is O(1) lookup. Only "hot" symbols (actively subscribed) get fan-out processing. |
| **Clock skew & ordering** | Out-of-order prices → incorrect charts, wrong trade validation | Source adapter stamps server-receive time. Normalizer uses source_ts when available, server_ts as fallback. Sequence numbers per symbol for client-side gap detection. OHLCV aggregator uses event-time windowing with 5s watermark. |
| **Single source of truth divergence** | Two sources report different prices for same asset | Normalizer computes weighted median across sources. Outlier detection flags prices >2% from median. For pre-trade validation, use best bid/offer across sources. |

---

### 3. Tech Stack & Rationale

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| **Source Adapters** | Go | Excellent WebSocket performance, low memory per connection, goroutines for concurrent source management. Battle-tested in high-throughput networking. |
| **Message Broker** | **Redpanda** (Kafka-compatible) | Single binary, no JVM/ZooKeeper dependency. Lower tail latency than Kafka. Wire-compatible with Kafka clients, easy migration path. For Ajaib's scale (5K tickers, 10 sources), a 3-node cluster is sufficient. |
| **Stream Processing** | Go services consuming from Redpanda | Avoid heavyweight frameworks (Flink/Spark) at this scale — simple consumer groups with in-process windowing are sufficient and operationally simpler. If complexity grows, can adopt Flink later. |
| **Hot Cache** | **Redis Cluster** (6 nodes) | Sub-ms reads for latest prices. Pub/Sub for WS fan-out across gateway nodes. Sorted sets for top movers/gainers. |
| **Time-Series Storage** | **TimescaleDB** (PostgreSQL extension) | OHLCV candle history with continuous aggregates (auto-rollup 1s→1m→1h→1d). SQL-compatible for analytics queries. Compression achieves ~95% on time-series data. Retention policies auto-drop raw ticks after 7 days while keeping aggregates indefinitely. |
| **WebSocket Gateway** | Go + **gorilla/websocket** or **nhooyr/websocket** | Handles 50K+ concurrent connections per node. Stateless — any node can serve any client. Subscribes to Redis Pub/Sub channels matching client subscriptions. |
| **REST API** | Go (same service as WS gateway) | Snapshot and OHLCV endpoints. Cached at CDN layer. |
| **gRPC API** | Go | Internal service mesh for backend consumers (pre-trade validation, alerts). Protobuf schemas enforce contract. |
| **API Gateway** | **Kong** or **Envoy** | Rate limiting, auth, routing. Already likely in Ajaib's stack. |
| **Observability** | **Datadog** or Prometheus + Grafana | Metrics: message lag, WS connection count, source health, p99 latency. Alerts on consumer lag >5s, source disconnection, error rate spikes. |
| **CDN / Edge** | **Cloudflare** | WebSocket proxying, REST caching, DDoS protection. Already in use at Ajaib. |
| **Infrastructure** | **Kubernetes** (GKE/EKS) | Container orchestration, HPA for WS gateways and consumers based on connection count / CPU. |

**Third-Party Data Sources:**

| Source | Asset Class | Protocol | Notes |
|--------|-----------|----------|-------|
| IDX (Indonesia Stock Exchange) | Stocks | FIX/Proprietary feed | Primary source for IHSG equities |
| Binance | Crypto | WebSocket | Largest crypto liquidity |
| Coinbase | Crypto | WebSocket | US-regulated reference prices |
| CoinGecko / CoinMarketCap | Crypto | REST (polling) | Aggregated fallback |
| Yahoo Finance / Bloomberg | Stocks | REST / B-PIPE | Secondary stock data |

---

### 4. Incident Management & Recovery

#### Incident Classification

| Severity | Definition | Response Time | Example |
|----------|-----------|---------------|---------|
| **SEV-1** | All market data unavailable, users see no prices | <5 min response, <15 min mitigation | All source adapters down, Redis cluster failure |
| **SEV-2** | Partial data loss or significant delay (>30s stale) | <15 min response, <1 hr mitigation | Single source down, consumer lag spike |
| **SEV-3** | Degraded quality (minor staleness, single symbol issues) | <1 hr response, next business day fix | One ticker stale, OHLCV aggregation delay |

#### Runbook — Source Adapter Failure (SEV-2)

```
1. Alert fires: "source.binance.health = DOWN" (no message received in 30s)
2. Auto-action: Circuit breaker opens, system serves from remaining sources
3. On-call verifies: Is Binance actually down? (check status.binance.com)
4. If source-side issue → wait for recovery, adapter auto-reconnects
5. If our-side issue → check adapter logs, restart pod, escalate if persistent
6. Comms: Post in #incident channel, update status page if user-facing impact
7. Resolution: Adapter reconnects, circuit breaker closes after 3 successful heartbeats
8. Post-mortem within 48 hours for SEV-1/SEV-2
```

#### Data Integrity Recovery

- **Redis failure**: WS gateway falls back to direct Kafka consumption (higher latency, but functional). Redis rebuilds from Kafka replay on recovery.
- **TimescaleDB failure**: OHLCV chart requests return error; live tickers unaffected (Redis path). Restore from replica.
- **Kafka/Redpanda failure**: Source adapters buffer locally (bounded queue, 60s). If broker is down >60s, adapters drop oldest messages and log gaps. On recovery, adapters resume; gaps are visible in OHLCV as missing candles (acceptable — no false data).

#### Monitoring & Alerting

```
Key metrics:
├── source.{name}.messages_per_second     → alert if drops to 0
├── source.{name}.latency_ms              → alert if p99 > 500ms
├── kafka.consumer.lag                     → alert if > 10,000 messages
├── ws.gateway.connections                 → capacity planning
├── ws.gateway.messages_out_per_second     → fan-out load
├── redis.memory_usage                     → capacity planning
├── timescaledb.insert_rate               → write throughput
└── client.stale_symbol_count             → data quality
```

---

### 5. Migration Plan from Existing System

Assuming the existing system is a monolithic or simpler architecture that serves market data (likely polling-based or single-source):

#### Phase 0 — Shadow Mode (Week 1-2)
```
Existing System ──────────► Clients (production traffic)

New Platform ──────────► /dev/null (shadow - validate data quality)
```
- Deploy new platform alongside existing system
- Compare outputs: log divergences between old and new prices
- Validate data quality, latency, and correctness
- No client impact

#### Phase 1 — Dual-Write, Read from Old (Week 3-4)
```
Existing System ──────────► Clients (still primary)
                     ▲
New Platform ────────┤
                     └────► Internal dashboards (validation)
```
- Internal services start reading from new gRPC API (non-critical paths first: analytics, dashboards)
- Build confidence with real traffic comparison

#### Phase 2 — Canary Migration (Week 5-6)
```
Load Balancer
  ├── 95% ──► Existing System
  └── 5%  ──► New Platform (canary)
```
- Route 5% of mobile clients to new WebSocket gateway
- Monitor: latency, error rate, client-side crash rate
- Feature flag per user segment (internal → beta → percentage rollout)

#### Phase 3 — Progressive Rollout (Week 7-8)
```
Load Balancer
  ├── 50% ──► Existing System
  └── 50% ──► New Platform
```
- Scale to 50%, then 90%, then 100%
- Keep old system running in standby for 2 weeks after full cutover

#### Phase 4 — Decommission (Week 10)
- Old system decommissioned after 2 weeks of stable new platform operation
- Data migration: backfill historical OHLCV into TimescaleDB from old storage

**Rollback Strategy:** At every phase, the old system remains fully operational. Rollback = shift traffic back via load balancer config (< 1 minute). No data migration needed for rollback since both systems write independently.

---

## Part B — SOS Management

### Incident: Cloudflare Rewrite Rule Breaking All Client Traffic

**Scenario:** A permanent redirect rule (`301`) was deployed at Cloudflare: `/api/xyz` → `/xyz`. This breaks all client traffic because:
- Mobile apps and web hit `/api/xyz` → get 301 to `/xyz` → `/xyz` doesn't exist on origin → **404 for all API calls**
- 301 is cached by browsers and mobile HTTP clients → even after fix, clients may still follow cached redirect

### Immediate Actions (First 5 Minutes)

**1. Revert the Cloudflare rule — NOW (Minute 0-2)**

```
Action: Log into Cloudflare dashboard → Rules → Transform Rules / Page Rules
        → Identify the offending rewrite rule → DISABLE or DELETE it

Owner: Whoever has Cloudflare admin access — if that's you, do it yourself.
       If not, get them on the call immediately.

Verify: curl -I https://api.ajaib.co.id/api/xyz
        → Should return 200, NOT 301
```

This is the single most important action. Everything else is secondary until traffic is restored.

**2. Purge Cloudflare cache (Minute 2-3)**

```
Cloudflare Dashboard → Caching → Purge Everything

Or via API:
curl -X POST "https://api.cloudflare.com/client/v4/zones/{zone_id}/purge_cache" \
  -H "Authorization: Bearer {token}" \
  -H "Content-Type: application/json" \
  --data '{"purge_everything":true}'
```

Why: Cloudflare edge nodes may have cached the 301 response and will continue serving it even after the rule is removed.

**3. Address client-side 301 caching (Minute 3-5)**

The critical problem with 301 (permanent redirect): **browsers and HTTP clients cache it locally**. Even after Cloudflare is fixed, affected users will still follow the cached redirect without hitting the server.

Mitigation options:
- **Mobile apps:** Push a force-refresh or app restart notification via Firebase/APNs. If the HTTP client library supports it, clear the URL cache programmatically in the next hot-fix release.
- **Web browsers:** 301s are cached until browser cache is cleared. Deploy a cache-busting response header (`Cache-Control: no-cache, no-store`) on the correct `/api/xyz` endpoint. Users who hard-refresh or clear cache will recover.
- **Worst case:** If the app hardcodes the API URL, affected users auto-recover once their local 301 cache expires (typically session-based for mobile HTTP clients).

### Communication (Parallel to Fix)

**4. Internal communication (during the fix)**

```
#incident Slack channel:
"SEV-1: All API traffic broken due to Cloudflare redirect rule.
 Rewrite rule has been reverted. Cache purge in progress.
 Impact: All client API calls returning 404.
 ETA to recovery: <5 minutes for new requests,
 existing client 301 cache may persist for some users."
```

**5. External communication**

```
Status page update:
"We are experiencing issues with our API services. Our team has
 identified the root cause and a fix has been deployed. Some users
 may need to restart their app to fully recover. We apologize for
 the disruption."
```

### Verification (Minutes 5-10)

```bash
# Verify from multiple regions
curl -I https://api.ajaib.co.id/api/xyz          # Should be 200
curl -I --resolve api.ajaib.co.id:443:{edge_ip}  # Test specific edge nodes

# Check real-time metrics
- API gateway request rate recovering to baseline
- Error rate (4xx/5xx) dropping
- Mobile app active sessions recovering
```

### Post-Incident (Within 24 Hours)

**Root Cause Analysis & Prevention:**

| Question | Action |
|----------|--------|
| Why was the rule deployed without review? | Implement Cloudflare rule changes via **Terraform** (infrastructure as code), not manual dashboard clicks |
| Why wasn't it caught before production? | Add a **staging zone** in Cloudflare; test rule changes there first |
| Why was a 301 used instead of 302? | Educate team: 301 = permanent (client-cached), 302 = temporary. Default to 302 for redirects unless permanence is intentional |
| Why no automated detection? | Add synthetic monitoring (e.g., Datadog Synthetic Tests) that hit key API endpoints every 30s and alert on non-200 responses |
| Who has Cloudflare access? | Audit access controls. Limit production zone changes to senior infra engineers with approval workflow |

**Process Changes:**
1. All Cloudflare configuration managed via Terraform in a git repo with PR review
2. Synthetic health checks on critical API paths (alert within 60s of breakage)
3. Runbook added to incident playbook: "Cloudflare rule rollback procedure"
4. 301 vs 302 added to engineering onboarding docs

---

## Part C — Leading Engineering Teams

### 1. How to Uncover What's Truly Broken

You can't fix what you don't understand, and the real problems are rarely what management thinks they are.

**Week 1: Listen First, Act Later**

- **1:1s with every engineer** (30 min each, ~30 meetings over 2 weeks). Not skip-levels — direct conversations. Ask open questions:
  - "What's the most frustrating part of your day-to-day?"
  - "If you could change one thing about how we work, what would it be?"
  - "When was the last time you felt proud of something you shipped?"
  - "What's your relationship with Product like?"

  Pattern-match across answers. If 20 out of 30 engineers say "requirements change mid-sprint," that's your signal — not a people problem, it's a process problem.

- **Sit in on ceremonies** — standups, sprint planning, retros, design reviews. Don't comment, just observe. Watch body language. Notice who talks, who stays silent, who rolls their eyes.

- **Review the data:**
  - Cycle time (commit → production): Is it days or weeks?
  - PR review turnaround: Are PRs sitting for days?
  - Sprint completion rate: Are teams consistently missing commitments?
  - On-call burden: Are the same people always firefighting?
  - Attrition data: Who left recently, and what were their exit interview themes?

- **Talk to Product:** "Where do you feel engineering is letting you down? Where do you feel we're strong?" Tension with Product usually comes from one of three things: (a) unclear requirements, (b) broken trust from missed deadlines, (c) misaligned priorities.

**The Diagnosis Framework:**

Most dysfunctional teams have a root cause in one of these areas:

| Root Cause | Symptoms | Typical Fix |
|-----------|----------|-------------|
| **Unclear ownership** | "That's not my team's responsibility," things fall through cracks | Explicit service ownership map, RACI |
| **Scope creep / changing priorities** | Nothing ships, engineers feel like their work is wasted | Shield the team — negotiate scope with Product, protect sprint commitments |
| **Technical debt drowning** | Every feature takes 3x longer than expected, engineers demoralized | Allocate 20% of capacity to tech debt, make it visible |
| **Poor engineering practices** | Bugs in production, fear of deploying, long manual QA cycles | CI/CD, automated testing, feature flags |
| **People/culture issues** | Toxic individuals, cliques, disengagement | Address directly (see question 2) |

### 2. Dealing with a Senior Engineer Who Openly Disagrees

**This is actually a good sign** — if they're disagreeing openly, it means they care. Silent disagreement (compliance without buy-in) is far more dangerous.

**My approach:**

**Step 1: Private conversation, not public confrontation**

Pull them aside. Not "I need to talk to you about your behavior" — instead: "I value your experience and I want to understand your perspective. Can we grab coffee?"

**Step 2: Understand their position deeply**

- "Help me understand why you disagree with X."
- "What would you do differently?"
- "What risks do you see that I might be missing?"

Genuinely listen. They may be right. They've been in the codebase longer than you. Senior engineers often disagree because they've seen similar initiatives fail before.

**Step 3: One of three outcomes**

| Outcome | Action |
|---------|--------|
| **They're right** (or partially right) | Adjust your direction. Publicly acknowledge their input: "After discussing with [name], we're adjusting the approach because..." This builds massive trust. |
| **They have valid concerns but the direction is still correct** | Incorporate their feedback where possible. Explain the constraints they may not see (business pressure, timeline, strategic context). Ask for their help making it work: "Given we need to go this way, how would you approach it?" |
| **They simply disagree and won't align** | Be direct: "I've heard your concerns, I've considered them seriously, and I've decided we're going with X. I need your support in making it successful. Can I count on you?" |

**What I will NOT do:**
- Shut them down in public — that kills psychological safety for the entire team
- Ignore it and hope it goes away — it festers and becomes factional
- Escalate to HR as a first resort — this is a leadership problem, not an HR problem

**The line:** Disagreement is welcome. Undermining is not. If after the private conversation they continue to actively sabotage the direction (refusing to execute, poisoning the team), that becomes a performance conversation with clear expectations and consequences.

### 3. First 30 Days — Concrete Actions

**Days 1-10: Diagnose & Quick Wins**

| Action | Purpose |
|--------|---------|
| Complete all 1:1s | Build trust, gather signal |
| Fix the most obvious pain point (e.g., flaky CI, broken dev environment) | Show you're here to make their lives better, not just add process |
| Establish a weekly engineering all-hands (30 min) | Create a direct communication channel — transparency about priorities and decisions |
| Set up office hours (2 hrs/week, open door) | Low-pressure way for engineers to surface concerns |

**Days 10-20: Stabilize & Align**

| Action | Purpose |
|--------|---------|
| Align with Product on a shared prioritization framework | End the "everything is P0" problem. Simple: P0 (revenue/user impact), P1 (committed roadmap), P2 (important but flexible). Both sides agree to the rubric. |
| Implement sprint protection | No mid-sprint scope changes without explicit trade-off discussion. "You can add X, but Y drops." |
| Publish an engineering principles doc (1 page, not 20) | Align on how we work: "We ship small, we own what we build, we don't deploy on Fridays" |
| Identify and empower tech leads | Not every decision needs to go through you. Delegate authority with clear boundaries. |

**Days 20-30: Build Momentum**

| Action | Purpose |
|--------|---------|
| Ship something meaningful | Even if small — the team needs a win. Pick a high-visibility, low-risk deliverable and make it happen. |
| Establish engineering metrics (cycle time, deployment frequency, change failure rate) | What gets measured gets improved. DORA metrics, visible to the team. |
| Present a 90-day plan to Product and leadership | Show where you're taking the team. Include: (1) what you found, (2) what you're fixing, (3) what success looks like. |
| Start 1:1 cadence with Product leads | Proactive alignment, not reactive firefighting. Weekly 30-min sync. |

**The meta-principle:** In the first 30 days, you earn trust through listening and action, not through authority. Your job is to remove obstacles, not add them.

---

## Part D — Budgeting

### Baseline Assumptions
- **1 million DAU** (~200K peak concurrent, assuming 20% concurrency ratio)
- **10 data sources** (mix of WebSocket and REST polling)
- **5,000 tickers** total across crypto and stocks
- **Hosted on cloud (GCP/AWS)** with Kubernetes

### Infrastructure Budget

#### Compute

| Component | Sizing | Instances | Monthly Cost (USD) | Scaling Driver |
|-----------|--------|-----------|-------------------|----------------|
| **Source Adapters** | 2 vCPU, 4GB RAM | 10 (1 per source, active-passive pairs = 20 pods) | $600 | Data sources |
| **Normalizer / Aggregator** | 4 vCPU, 8GB RAM | 6 pods | $720 | Tickers × message rate |
| **Alert Engine** | 4 vCPU, 8GB RAM | 4 pods | $480 | Active alerts (user-driven) |
| **WebSocket Gateway** | 8 vCPU, 16GB RAM | 8 pods (25K connections each) | $1,920 | DAU (concurrent connections) |
| **REST API** | 4 vCPU, 8GB RAM | 4 pods | $480 | DAU (snapshot requests) |
| **gRPC API** | 4 vCPU, 8GB RAM | 4 pods | $480 | Backend service call volume |
| **Kubernetes Control Plane** | Managed (GKE/EKS) | 1 cluster | $300 | — |
| **Subtotal Compute** | | | **$4,980/mo** | |

#### Data Layer

| Component | Sizing | Monthly Cost (USD) | Scaling Driver |
|-----------|--------|-------------------|----------------|
| **Redpanda / Kafka** | 3-node cluster (8 vCPU, 32GB, 500GB SSD each) | $2,400 | Message throughput (sources × tickers) |
| **Redis Cluster** | 6 nodes (8GB each, 48GB total) | $1,800 | Tickers (key count) + connections (pub/sub channels) |
| **TimescaleDB** | 8 vCPU, 32GB RAM, 1TB SSD | $1,200 | Tickers × retention period |
| **Subtotal Data** | | **$5,400/mo** | |

#### Supporting Infrastructure

| Component | Monthly Cost (USD) |
|-----------|-------------------|
| **Cloudflare** (Pro/Business plan, WebSocket support) | $250 |
| **Monitoring** (Datadog / Grafana Cloud) | $1,500 |
| **Load Balancer** (cloud LB) | $200 |
| **Network egress** (~5TB/mo for WS fan-out) | $500 |
| **CI/CD** (GitHub Actions / Cloud Build) | $300 |
| **Subtotal Supporting** | **$2,750/mo** |

#### Total Infrastructure: ~$13,130/month (~$157,560/year)

---

### People Budget

| Role | Headcount | Annual Cost (USD) | Responsibility |
|------|-----------|-------------------|----------------|
| **Tech Lead / Architect** | 1 | $90,000 | System design, technical decisions |
| **Senior Backend Engineers** | 3 | $210,000 | Core platform (adapters, processing, serving) |
| **Mid Backend Engineers** | 2 | $100,000 | Feature development, integration |
| **DevOps / SRE** | 1 | $70,000 | Infrastructure, monitoring, on-call |
| **QA Engineer** | 1 | $50,000 | Integration testing, load testing |
| **Subtotal People** | **8** | **$520,000/yr** | |

*Salaries estimated for Indonesian market (Jakarta-based senior engineers at competitive fintech rates).*

#### Total Annual Budget: ~$677,560/year
- Infrastructure: $157,560 (23%)
- People: $520,000 (77%)

---

### Scaling Analysis

#### Scaling by DAU (Users)

| DAU | Concurrent (est.) | WS Gateway Pods | Redis (pub/sub) | Egress | Infra Delta |
|-----|-------------------|-----------------|-----------------|--------|-------------|
| **1M** (baseline) | 200K | 8 | 48GB | 5TB | — |
| **5M** | 1M | 40 | 48GB (same — tickers unchanged) | 25TB | +$8,000/mo |
| **10M** | 2M | 80 | 64GB | 50TB | +$20,000/mo |

**Key insight:** User scaling primarily affects the **fan-out layer** (WebSocket gateways and network egress). The ingestion and processing pipeline is unaffected — it's driven by sources and tickers, not users. This is the most expensive dimension to scale, but it scales linearly and predictably.

**People impact:** At 5M+ DAU, add 1 SRE and 1 backend engineer for on-call coverage and operational maturity.

#### Scaling by Data Sources

| Sources | Adapter Pods | Kafka Throughput | Normalizer Load | Infra Delta |
|---------|-------------|-----------------|-----------------|-------------|
| **10** (baseline) | 20 | ~50K msg/s | 6 pods | — |
| **25** | 50 | ~125K msg/s | 10 pods | +$2,500/mo |
| **50** | 100 | ~250K msg/s | 16 pods | +$6,000/mo |

**Key insight:** Source scaling is **the cheapest dimension**. Each source adapter is lightweight. The main cost increase is in Kafka throughput (may need larger cluster at 50+ sources) and normalizer compute for deduplication across more sources.

**People impact:** Each new source requires ~1-2 weeks of adapter development. At 25+ sources, consider a dedicated "integrations" engineer.

#### Scaling by Tickers

| Tickers | Redis Memory | TimescaleDB Storage | Kafka Partitions | Infra Delta |
|---------|-------------|--------------------|--------------------|-------------|
| **5K** (baseline) | 48GB | 1TB/yr | 256 | — |
| **25K** | 64GB | 5TB/yr | 512 | +$2,000/mo |
| **100K** | 128GB | 20TB/yr | 1024 | +$8,000/mo |

**Key insight:** Ticker scaling affects **storage and memory** primarily. Redis grows with number of keys (ticker state). TimescaleDB grows with candle history. Processing compute grows modestly — the normalizer and aggregator handle more symbols but each symbol's processing is independent and lightweight.

**People impact:** Minimal — ticker scaling is operationally handled by the platform. At 100K tickers, may need a data engineer for TimescaleDB optimization and partition management.

---

### Budget Summary by Scale

| Scale | Monthly Infra | Annual People | Total Annual |
|-------|--------------|---------------|-------------|
| **Baseline** (1M DAU, 10 src, 5K tickers) | $13,130 | $520,000 | $677,560 |
| **5x Users** (5M DAU) | $21,130 | $660,000 | $913,560 |
| **5x Everything** (5M DAU, 50 src, 25K tickers) | $31,630 | $800,000 | $1,179,560 |
| **10x Everything** (10M DAU, 100 src, 100K tickers) | $55,130 | $1,040,000 | $1,701,560 |

**The takeaway:** People are always the dominant cost (70-80%). Infrastructure scales sub-linearly thanks to the architecture's separation of concerns — the ingestion pipeline (source-driven) is decoupled from the fan-out layer (user-driven), so scaling one dimension doesn't inflate the other.
