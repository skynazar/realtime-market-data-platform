# SOS Incident Management — Cloudflare Rewrite Rule Breakage

## Incident Timeline

```mermaid
timeline
    title Incident: Cloudflare 301 Redirect Breaking All API Traffic
    section Detection (T+0)
        Synthetic monitor fires : API health check returns 301
        PagerDuty alert : SEV-1 auto-escalation
        On-call engineer paged : Acknowledges in <2 min
    section Triage (T+2min)
        SOS meeting starts : Cross-functional war room
        Root cause identified : Cloudflare rewrite rule /api/xyz → /xyz
        Impact assessment : 100% API traffic affected
    section Mitigation (T+5min)
        Rewrite rule disabled : Cloudflare dashboard / API
        CDN cache purged : Purge all cached 301 responses
        API health verified : curl confirms 200 OK
    section Recovery (T+10min)
        Traffic recovering : New requests succeeding
        Client 301 cache : Some clients still following cached redirect
        Push notification : App restart advisory sent
    section Resolution (T+30min)
        Traffic at baseline : >95% recovered
        Status page updated : Incident resolved
        Monitoring confirmed : All synthetic checks green
```

## Incident Response Flowchart

```mermaid
flowchart TD
    A[Alert: API returning 301<br/>instead of 200] --> B{Can you access<br/>Cloudflare?}

    B -->|Yes| C[Login to Cloudflare Dashboard]
    B -->|No| D[Escalate: Get Cloudflare<br/>admin on the call NOW]
    D --> C

    C --> E[Rules → Transform Rules /<br/>Page Rules → Find offending rule]
    E --> F[DISABLE / DELETE the rule]
    F --> G[Verify: curl -I /api/xyz<br/>returns 200?]

    G -->|No, still 301| H{Rule deleted<br/>but still cached?}
    H --> I[Purge Cloudflare Cache<br/>Dashboard or API]
    I --> G

    G -->|Yes, 200 OK| J[Cache Purge: Purge Everything<br/>on Cloudflare]
    J --> K{Check: Are clients<br/>recovering?}

    K -->|Yes, traffic rising| L[Monitor for 30 min<br/>Confirm full recovery]
    K -->|No, clients still broken| M{301 cached in<br/>client HTTP cache?}

    M --> N[Mobile: Send push notification<br/>to restart app]
    M --> O[Web: Deploy Cache-Control:<br/>no-cache on /api/xyz]
    N --> L
    O --> L

    L --> P[Update status page:<br/>Incident Resolved]
    P --> Q[Schedule post-mortem<br/>within 24 hours]

    style A fill:#f44336,color:white
    style F fill:#4caf50,color:white
    style J fill:#ff9800,color:white
    style L fill:#2196f3,color:white
    style P fill:#4caf50,color:white
```

## Communication Flow During Incident

```mermaid
sequenceDiagram
    participant MON as Monitoring<br/>(Datadog/PagerDuty)
    participant OC as On-Call Engineer
    participant IM as Incident Manager<br/>(you)
    participant INF as Infra Team
    participant CS as Customer Support
    participant SP as Status Page

    MON->>OC: ALERT: API health check failed<br/>GET /api/xyz → 301 (expected 200)
    OC->>OC: Acknowledge alert

    OC->>IM: Escalate: All API traffic broken,<br/>looks like Cloudflare redirect

    IM->>IM: Declare SEV-1<br/>Open #incident-xyz channel

    par Incident Manager coordinates
        IM->>INF: "Revert the Cloudflare rule NOW.<br/>Who deployed it?"
        IM->>CS: "Heads up: API outage, ETA <10 min.<br/>Prepare customer comms."
        IM->>SP: Update: "Investigating API issues"
    end

    INF->>INF: Identify & disable rewrite rule
    INF->>INF: Purge CDN cache
    INF->>IM: "Rule reverted, cache purged,<br/>API returning 200"

    IM->>IM: Verify traffic recovering<br/>in monitoring dashboard

    IM->>SP: Update: "Fix deployed.<br/>Some users may need to restart app."

    IM->>CS: "All clear. Affected users should<br/>restart their app if still broken."

    Note over IM: T+30min: Traffic at baseline

    IM->>SP: Update: "Incident resolved."
    IM->>IM: Schedule post-mortem<br/>for next business day

    Note over IM: Post-mortem outputs
    IM->>INF: Action items:<br/>1. Terraform for Cloudflare rules<br/>2. Staging zone for testing<br/>3. Synthetic monitoring on API paths<br/>4. Access control audit
```

## Post-Incident: Prevention Architecture

```mermaid
graph TB
    subgraph Before["Before (How It Broke)"]
        DEV1[Engineer] -->|manual click| CF1[Cloudflare Dashboard]
        CF1 -->|301 rule deployed| PROD1[Production]
        PROD1 -->|all traffic broken| DOWN[💥 Outage]
    end

    subgraph After["After (How We Prevent It)"]
        DEV2[Engineer] -->|git push| GIT[Git Repo<br/>cloudflare-rules/]
        GIT -->|PR review| PR[Pull Request<br/>+ approval]
        PR -->|merge| CI[CI Pipeline]
        CI -->|terraform plan| STG[Staging Zone<br/>Test rules]
        STG -->|tests pass| TF[Terraform Apply<br/>Production]
        TF --> CF2[Cloudflare<br/>Production Zone]

        SYN[Synthetic Monitor<br/>Every 30s] -->|checks| CF2
        SYN -->|alert on non-200| PD[PagerDuty<br/>Auto-alert in 60s]
    end

    style Before fill:#fce4ec
    style After fill:#e8f5e9
    style DOWN fill:#f44336,color:white
```

## Severity Classification Matrix

```mermaid
quadrantChart
    title Incident Severity Classification
    x-axis Low User Impact --> High User Impact
    y-axis Low Urgency --> High Urgency
    quadrant-1 SEV-1 (Critical)
    quadrant-2 SEV-2 (Major)
    quadrant-3 SEV-3 (Minor)
    quadrant-4 SEV-2 (Major)
    All API traffic broken: [0.95, 0.95]
    All sources down: [0.85, 0.90]
    Redis cluster failure: [0.80, 0.85]
    Single source down: [0.40, 0.60]
    Consumer lag spike: [0.50, 0.55]
    One ticker stale: [0.15, 0.30]
    OHLCV delay: [0.20, 0.25]
    Monitoring gap: [0.10, 0.45]
```
