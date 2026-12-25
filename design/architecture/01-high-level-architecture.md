# 01 — High-Level Architecture

## 1. North-Star Goals

| Dimension | Target |
|---|---|
| MAU / DAU | 100M / 10M |
| Concurrent users | 500K sustained, 2M peak (festival/long weekend) |
| Search QPS | 250K p99 (with cache), 30K to ES |
| Booking QPS | 100K bookings/hour sustained, 5K/sec peak |
| p99 search latency | 150ms |
| p99 booking confirmation | 300ms (excluding bank 3DS) |
| Uptime SLA | 99.99% (52m downtime/year) |
| RPO / RTO | RPO ≤ 1m (payments), RTO ≤ 15m |
| Regions | Active-Active across 2 cloud regions (ap-south-1 + ap-southeast-1), DR cold-standby in us-east-1 |
| Data residency | India PII never leaves India (DPDP Act) |

## 2. System at 30,000ft

```mermaid
flowchart LR
    subgraph Edge
        CDN[CloudFront / Fastly]
        WAF[AWS WAF + Shield Adv]
        DNS[Route53 latency-based]
    end

    subgraph Ingress[Regional Ingress]
        ALB[ALB / NLB]
        APIGW[Kong API Gateway]
        Envoy[Envoy Sidecar Mesh - Istio]
    end

    subgraph Edge_Services[Edge Services]
        Auth[auth-svc]
        RL[rate-limit-svc]
        AB[feature-flag-svc]
    end

    subgraph Domain[Domain Microservices]
        Search[search-svc]
        Inv[inventory-svc]
        Seat[seat-svc]
        Booking[booking-svc]
        Pay[payment-svc]
        Wallet[wallet-svc]
        Notif[notification-svc]
        Review[review-svc]
        Op[operator-svc]
        Trip[trip-svc]
        RT[realtime-svc]
        Reco[recommendation-svc]
        Pricing[pricing-svc]
    end

    subgraph Data
        PG[(PostgreSQL — payments/bookings)]
        CASS[(Cassandra — inventory snapshots, booking history)]
        AERO[(Aerospike — hot inventory)]
        REDIS[(Redis Cluster — locks, sessions, hot cache)]
        ES[(Elasticsearch — search)]
        CH[(ClickHouse — analytics)]
        S3[(S3 — invoices, exports, ML features)]
    end

    subgraph Streaming
        Kafka[Kafka MSK 3-AZ]
        Schema[Schema Registry]
        Flink[Apache Flink — stream proc]
        Debezium[Debezium CDC]
    end

    subgraph ML
        Feast[Feast Feature Store]
        Triton[NVIDIA Triton Inference]
    end

    CDN --> WAF --> DNS --> ALB --> APIGW --> Envoy
    Envoy --> Auth --> Domain
    Envoy --> RL & AB
    Domain --> PG & CASS & AERO & REDIS & ES & CH & S3
    Domain --> Kafka --> Flink --> CH
    Debezium --> Kafka
    Reco --> Feast --> Triton
```

## 3. Architectural Style

- **Microservices** with **Domain-Driven Design**: each bounded context owns its data — no shared DB.
- **Event-Driven Core** using **transactional outbox + Debezium CDC** to Kafka — services never dual-write to DB and Kafka.
- **CQRS** in read-heavy paths (search, trip listing, occupancy). Write path → Postgres/Cassandra → CDC → Kafka → projection consumers → Aerospike/Redis/ES.
- **Saga Orchestration** for cross-service workflows (booking saga = seat lock → payment → ticket issue → notification). Booking-svc is orchestrator.
- **Hexagonal (Ports & Adapters)** inside each Go service — domain layer pure, adapters at the edge.
- **Mesh-routed gRPC** between services (Istio mTLS), **REST + GraphQL Federation** at the edge.

## 4. Why Go Everywhere

| Property | Why it matters here |
|---|---|
| Goroutines + scheduler | 100K-conn fanout in realtime-svc, websocket gateway |
| Low GC latency | p99 stays predictable under bursty booking storms |
| Static binary | 30MB image → fast pod startup → quick autoscale |
| Mature gRPC + protobuf | First-class typing for 19 services |
| Compile-time safety | Less production drift vs Python/Node |
| Tooling: pprof, race detector, fuzz | Live perf debugging cheap |

Exceptions: ML inference in Python (Triton), stream processing in Flink (JVM), admin BI on Metabase/Superset.

## 5. Topology Decisions

### 5.1 Multi-Region Active-Active

```mermaid
flowchart TB
    R53[Route53 Latency Routing] --> APS[ap-south-1 Mumbai]
    R53 --> APSE[ap-southeast-1 Singapore]
    APS <-- Async DB Replication --> APSE
    APS <-- Kafka MirrorMaker2 --> APSE
    APSE -.cold standby.-> USE[us-east-1]
```

- **User-pinned region** via Route53 geo + sticky cookie. Mumbai handles ~85% of traffic.
- **Read locally, write home-region** for transactional data (payments, bookings) — strict consistency needed.
- **Inventory + search** replicated to both regions (eventually consistent), reads served locally.
- **Failover** = DNS flip + Kafka MM2 promotes Singapore consumers → SLA: 15m RTO.

### 5.2 Layered Caching Strategy (defense-in-depth)

| Layer | TTL | Hit rate target |
|---|---|---|
| CDN edge | 60s static, 0 dynamic | 70% on static, autocomplete |
| Aerospike (hot inventory) | 10s | 95% on seat-map reads |
| Redis (session, locks, search results) | 30s–24h | 90% on repeat searches |
| In-process LRU (Go service) | 1–5s | 60% for hot routes |
| Postgres/Cassandra | source of truth | — |

### 5.3 Synchronous vs Async Boundaries

```
USER → search → booking-init (sync) → seat-lock (sync, Redis Lua) → payment-init (sync) → 
       payment-callback (async webhook) → booking-confirm (async saga) → notify (async)
```

Synchronous only where the user is blocked on screen; everything else is event-driven.

## 6. Capacity Planning Snapshot

| Component | Mumbai region steady state | Peak (festival 6pm) |
|---|---|---|
| Booking-svc pods | 80 (4 vCPU/8GB) | 400 (HPA, CPU+RPS metric) |
| Search-svc pods | 150 | 600 |
| Redis (locks) | 6-shard Redis Enterprise, 12 nodes | same — scaled by traffic mode |
| Kafka MSK | 9 brokers, 3.x, m5.4xlarge | 18 brokers (auto-scale storage) |
| Postgres (Aurora) | r6g.8xlarge writer + 3 readers | 1 writer + 6 readers |
| ES | 24 nodes hot/warm tier | 36 nodes |
| Egress | 8 Gbps | 35 Gbps |

## 7. Top 10 Risks We Designed Against

1. **Seat double-booking** — solved via Redlock + Lua atomic compare-and-set + DB unique constraint as last-line.
2. **Duplicate payment charge** — idempotency keys at API gateway + payment-svc + bank gateway.
3. **Kafka outage** — outbox table keeps events durable; consumer lag alerts; MM2 to second region.
4. **Hot route contention** (e.g. Bangalore → Hyderabad on Diwali eve) — shard locks by route+date; pre-warm Aerospike.
5. **Cache stampede** — `singleflight` in Go + probabilistic early expiration.
6. **Payment gateway flakiness** — circuit breakers per PSP, multi-PSP routing (Razorpay primary, Cashfree backup).
7. **DB failover blip** — Aurora multi-AZ + pgbouncer transaction pooling + retry-with-jitter.
8. **Booking saga stuck** — saga state machine in Postgres + idempotent compensations + dead-letter alerts.
9. **DDoS / scraper bots** — WAF, AWS Shield Adv, per-IP token bucket, bot-detection ML.
10. **Region failover split-brain** — only one region accepts writes per booking-id (consistent hashing on booking-id → region).

## 8. References to Other Docs

- `02-microservices.md` — full service catalogue
- `06-seat-locking-system.md` — the crown jewel
- `27-domain-driven-design.md` — bounded contexts, ubiquitous language
- `30-interview-explanations.md` — how to explain this in 45 minutes
