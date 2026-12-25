# 30 — Interview Explanations + HLD/LLD + Scaling Journey + Cost + Team + Oncall

## 1. The 45-Minute System Design Pitch

You will get one bus-booking system-design interview question. Structure your answer in 6 acts:

1. **Clarify scope (3 min)** — surface scale, geography, target latency, must-haves vs nice-to-haves.
2. **High-level architecture (8 min)** — services, data plane, event plane, edges.
3. **Deep-dive on seat-lock + booking saga (15 min)** — your differentiator.
4. **Database choices + CAP tradeoffs (8 min)** — Postgres for money, Cassandra for inventory, Aerospike for hot, Redis for locks, ES for search, ClickHouse for analytics.
5. **Failure modes and how you survive them (7 min)** — Kafka outage, Redis failover, PSP down, cache stampede.
6. **Scaling journey (3 min)** — 1K → 100K → 10M, what breaks at each step.

Keep a single whiteboard diagram up; annotate as you go.

## 2. Complete HLD (1 paragraph)

A multi-region active-active Go microservices platform on EKS, fronted by CloudFront/WAF and a Kong API gateway with Istio service mesh. Bounded-context services (auth, search, inventory, seat, booking, payment, wallet, notification, recommendation, realtime, operator, support) own their stores: Postgres (Aurora) for transactional truth, Cassandra for inventory state, Aerospike for hot inventory cache, Redis Cluster for locks/sessions/rate-limit, Elasticsearch for discovery, ClickHouse for analytics, S3 for archives. Domain events flow through MSK Kafka via the transactional-outbox + Debezium CDC pattern, with Flink stream processing into ClickHouse. The booking saga (booking-svc) orchestrates seat lock (Redis Lua + Cassandra LWT), pricing, and payment (multi-PSP routing with circuit breakers), guaranteeing idempotent confirmation. Realtime updates fan out over WebSocket via realtime-svc backed by Redis pub/sub. ML personalisation uses Feast + Triton. Security is layered (WAF, JWT + JWKS, mTLS, OPA, KMS envelope encryption, PCI scope segregation), observability is OpenTelemetry → Prometheus/Loki/Tempo. Deployments are canaried with Argo Rollouts; DR plan supports 1-min RPO and 15-min RTO via Aurora Global + Kafka MirrorMaker 2.

## 3. LLD Highlights

| Area | Key data structures + invariants |
|---|---|
| Seat lock | Redis hash-tagged Lua: `seatlock:{trip}:{date}:{seat}` token + TTL; aux set for bulk release; CAS in Cassandra `trip_seats` with `lock_token`; Aerospike CAS via `version` bin. |
| Booking aggregate | `Booking{id, state, version, expires_at}` + `booking_saga` row. Optimistic concurrency on `version`. Outbox row inside same DB txn. |
| Payment | `payment_intents` with UNIQUE `(user_id, idempotency_key)`. Webhook dedup by UNIQUE `(psp, psp_event_id)`. |
| Wallet ledger | Append-only `ledger_entries`. Invariant: per `txn_id` Σ(D) - Σ(C) = 0, verified daily. |
| Search docs | Daily ES index `trips-yyyymmdd`, denormalised, 12 shards × 2 replicas. |
| Realtime | Hash-shard connections by `user_id`; pub/sub via Redis; snapshot+delta pattern. |

## 4. Tradeoff Analysis (cheat sheet)

| Decision | Alt | Why we chose it | Cost |
|---|---|---|---|
| Orchestrated saga | Choreography | Money + recoverability | Single point of state |
| Redis + Cassandra hybrid lock | Pure Cassandra LWT | Latency 20ms vs 60ms | Two systems to operate |
| Postgres transactional core | NewSQL (Spanner/Cockroach) | Maturity, ecosystem, cost | Vertical limits, sharded eventually |
| Cassandra inventory | DynamoDB | Self-managed control, multi-region master-master | Operational burden |
| Aerospike hot cache | Redis hot cache | Sub-ms reads at MM/s scale on commodity SSD | Less-known, smaller community |
| Elasticsearch | OpenSearch | Open ES 7.x maturity | License risk past 7.10 — re-eval |
| Go everywhere | Rust/Kotlin | Productivity + perf balance | Less type-system safety than Rust |
| Self-managed Kafka (MSK) | Confluent Cloud | Cost + control | Ops effort |
| Outbox + CDC | Direct dual-write | Atomicity | Slight latency tax |
| Multi-region active-active | Active-passive | Lower RTO + lower latency for SE Asia | Higher complexity |

## 5. Scaling Journey

### 5.1 1,000 users

- Single region, single AZ, 1 monolith (`bus-booking-monolith`) + Postgres + Redis.
- Seat lock via Postgres `SELECT FOR UPDATE`.
- Payment via single PSP, manual reconciliation.
- Search via Postgres LIKE queries.
- No Kafka — internal function calls.
- One on-call engineer.

Cost: ~$3K/month. Adequate for MVP.

### 5.2 100,000 users

- Migrate to microservices: split `booking-svc`, `payment-svc`, `search-svc`.
- Postgres becomes primary OLTP; introduce read replicas.
- Redis Cluster (3 shards) for sessions + locks.
- Kafka introduced — `payment.*`, `booking.*`.
- ES introduced for search; 3 nodes.
- Multi-AZ; HA.
- Canary deploys via blue/green.
- 6-engineer team.

Bottlenecks emerging:
- Postgres write throughput.
- Search latency for filtered queries.

Cost: ~$30K/month.

### 5.3 10,000,000 users

- Multi-region active-active.
- Aurora Global; Cassandra introduced for inventory; Aerospike for hot reads.
- Redis Enterprise CRDB for cross-region locks (or hash-routing per-trip to home region).
- Kafka MSK with MM2; 9 brokers.
- Argo CD + Rollouts; Istio service mesh.
- Recommendation-svc + Feast + Triton.
- ClickHouse for analytics; Flink for streams.
- ML-driven dynamic pricing, fraud detection.
- 24x7 on-call; 70-engineer org across 9 squads.

Bottlenecks watched:
- Hot trips (Diwali eve) → per-trip rate-limit + admission control.
- Aurora writer CPU during festival → vertical scale + reader-routing.
- Kafka producer lag → batch + lz4 + provision.

Cost: ~$650K/month (≈ ₹0.40 per booking infra cost).

## 6. Cost Estimation (rough, 10M DAU)

| Bucket | Monthly USD |
|---|---|
| EKS compute | $180K |
| Aurora + RDS | $90K |
| Kafka MSK | $58K |
| Aerospike + Cassandra | $70K |
| ES + ClickHouse | $70K |
| Network (NAT, egress) | $77K |
| Observability | $38K |
| SaaS (PagerDuty, Datadog, LD) | $38K |
| S3 + backup | $19K |
| Misc (DNS, WAF, Shield) | $10K |
| **Total** | **≈ $650K** |

Cost per booking infra ≈ ₹0.40 against avg ticket ~₹600 → infra cost margin tolerable.

## 7. Team Structure

```
CTO
├── VP Platform
│   ├── Squad: Infra/Cloud (8)
│   ├── Squad: DevEx (5)
│   ├── Squad: Security (5)
│   └── Squad: Data Platform (8)
├── VP Product Engineering
│   ├── Tribe: Discovery (10) — search, recommendation
│   ├── Tribe: Booking & Inventory (15) — booking, seat, inventory, trip, route
│   ├── Tribe: Payments (10) — payment, wallet, reconciliation
│   ├── Tribe: Identity & Engagement (8) — auth, user, notification, review
│   ├── Tribe: Realtime (5) — realtime, location pipeline
│   └── Tribe: Support & Trust (5) — support, fraud
├── VP Data Science
│   └── ML Engineering (6) — features, models, ranking
└── Director SRE / On-call (5)
```

Each squad = ~6 engineers, 1 EM, 1 PM, 1 designer (when needed), shared QA.

## 8. On-Call Strategy

- Tier-0 services: dedicated rotation, 24x7, primary + secondary.
- Tier-1: business-hour primary + after-hours secondary.
- Follow-the-sun: India (primary) → Singapore → US (DR).
- Page within 5 min for Sev1, 15 min for Sev2.
- 1 week rotation, ≤2 paging-incidents per shift target.
- Compensation: per-day on-call stipend + comp-off after pages.
- Tooling: PagerDuty integrated with Slack, runbooks linked.

## 9. Incident Response Playbook

```
0:00  Alert page
0:02  Acknowledge in PagerDuty
0:05  Open #incidents-live thread; assign IC, Comms, Scribe
0:10  Define impact + scope; declare SEV
0:15  Mitigate (rollback, flag-flip, scale, reroute)
0:30  External comms via Statuspage if customer-impacting
1:00  Stabilise; restore traffic
24h   Postmortem first draft
5d    Blameless postmortem published; action items in Jira
30d   Retro on action item completion
```

Roles:
- **Incident Commander (IC)** — coordinates, decides; doesn't fix.
- **Comms** — external + internal updates.
- **Scribe** — running log.
- **Subject Matter Experts** — actually fix.

## 10. Production Incidents That WILL Happen

| Scenario | Detection | Action |
|---|---|---|
| Kafka broker disk full | ISR shrink + producer errors | Scale storage; rebalance |
| Redis primary failover blip | timeouts in locks | breaker → 503; saga retries |
| Aurora writer CPU 100% on festival | latency p99 spike | flip read traffic to replicas; vertical scale; throttle non-critical writers |
| PSP gateway down | payment failures | circuit-breaker → secondary PSP |
| Hot trip storm (Diwali) | seat-lock 429s | enforce per-trip rate-limit; pre-warm caches |
| Region down | probes fail | execute regional failover runbook |
| DDoS | WAF rule trips | tighten rate-limits; engage AWS Shield support |
| Bad release | error rate spike | Argo Rollouts auto-rollback |
| Data integrity bug | recon drift | freeze writes; investigate; backfill |

## 11. The Question They Ask Last: "What would you do differently?"

Honest answers worth giving:
- **Push Aerospike strong-consistency** to be the lock store, retire Redis from the critical path.
- **Move long-term storage to Iceberg-on-S3** for cheaper time-travel + ML reuse, and trim ClickHouse to hot.
- **Adopt eBPF-based observability** (Pixie/Cilium) for cheaper, deeper tracing.
- **Invest in chaos engineering** earlier; we'd find regional brittleness before the user does.
- **Consolidate identity** behind passkeys + WebAuthn for phishing resistance.
- **Trim event schemas** quarterly — dead fields creep in.

## 12. One-Liner Elevator Pitch

> "It's a multi-region active-active Go microservices system. Seat locks live in Redis Lua + Cassandra LWT for correctness; bookings are a saga orchestrated by booking-svc with transactional outbox + Kafka. Payments are idempotent, multi-PSP, double-entry ledgered. Discovery uses Elasticsearch as a CQRS read model. Realtime is WebSocket on Redis pub/sub. Everything is observability-first, canary-deployed, and rehearsed via quarterly chaos drills."

If you can deliver that in 30 seconds, you've won the room.

## 13. Final Checklist (use in interviews)

- [ ] Scope clarified up front
- [ ] Single coherent diagram on the board
- [ ] Capacity numbers cited (not vibes)
- [ ] CAP tradeoffs explicit per data store
- [ ] Seat-lock correctness story tight
- [ ] Idempotency mentioned at every API boundary
- [ ] At least one failure scenario walked through end-to-end
- [ ] Cost talked about
- [ ] Team / on-call mentioned briefly
- [ ] "What would I improve" answered honestly
