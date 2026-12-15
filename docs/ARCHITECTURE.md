# Request lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant P as PostgreSQL
    participant R as Redis
    participant V as Vendor
    C->>G: Chat request + team key
    G->>P: Check identity and claim idempotency key
    G->>R: Admit request and acquire route
    G->>P: Reserve day and month, record intent
    G->>V: Dispatch once
    alt Known outcome
        V-->>G: Completion and usage
        G->>P: Settle, release excess
    else Ambiguous timeout
        G->>P: Preserve outstanding liability
    end
    G->>R: Report health and release lease
    G-->>C: Result or classified error
```

Streaming deltas can reach the client before settlement. Only the success marker follows settlement. The replicas share no in-process quota counters. SQL transactions end before vendor calls. Redis and PostgreSQL do not commit together. A crash can conservatively consume quota until refill, while money remains reserved pending recovery. Redis restarts can reset in-memory controls, so plan persistence and failover separately.
