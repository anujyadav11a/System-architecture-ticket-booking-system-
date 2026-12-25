# 02 — Microservices Catalogue

Each service is a separately deployable Go binary, owns its DB schema, exposes gRPC (internal) + REST (edge), and publishes/consumes Kafka events through the outbox pattern.

## Service Index

| # | Service | Bounded Context | Primary DB | Cache | Sync API | Owner squad |
|---|---|---|---|---|---|---|
| 1 | auth-svc | Identity & Access | PostgreSQL + Redis | Redis | gRPC + REST | Identity |
| 2 | user-svc | User Profile | PostgreSQL | Redis | gRPC | Identity |
| 3 | search-svc | Discovery (CQRS read) | Elasticsearch | Redis + LRU | REST + gRPC | Search |
| 4 | inventory-svc | Inventory write model | Cassandra + PG | Aerospike | gRPC | Inventory |
| 5 | seat-svc | Seat lifecycle + locks | Redis (locks) + Cassandra (state) | — | gRPC | Inventory |
| 6 | booking-svc | Booking saga orchestrator | PostgreSQL | Redis | gRPC + REST | Booking |
| 7 | payment-svc | Payments, idempotency | PostgreSQL | Redis | gRPC + REST | Payments |
| 8 | wallet-svc | Wallet, refunds, ledger | PostgreSQL (ledger) | Redis | gRPC | Payments |
| 9 | notification-svc | SMS/email/push/whatsapp | DynamoDB (delivery log) | — | gRPC | Engagement |
| 10 | review-svc | Reviews & ratings | PostgreSQL + ES | Redis | gRPC + REST | Engagement |
| 11 | operator-svc | Bus operators | PostgreSQL | Redis | gRPC + REST | Supply |
| 12 | admin-svc | Internal tooling BFF | PG (read-replica) | — | REST + GraphQL | Platform |
| 13 | analytics-svc | OLAP queries | ClickHouse | Redis | gRPC + REST | Data |
| 14 | pricing-svc | Dynamic pricing, surge | PostgreSQL + Redis | Redis | gRPC | Pricing |
| 15 | route-svc | Routes, stops, geo | PostgreSQL (PostGIS) | Redis + LRU | gRPC | Supply |
| 16 | trip-svc | Trip schedules | Cassandra | Aerospike | gRPC | Supply |
| 17 | realtime-svc | WebSocket / SSE fanout | Redis pub/sub | — | WebSocket + SSE | Realtime |
| 18 | recommendation-svc | ML recos | Feast + Triton | Redis | gRPC | ML |
| 19 | support-svc | Tickets, chat handoff | PostgreSQL + ES | — | REST + WebSocket | Support |

Supporting platform services (not domain): `outbox-relay`, `cdc-ingestor`, `webhook-receiver`, `cron-runner`, `bulk-export-svc`, `idempotency-svc`.

---

## 1. auth-svc

**Responsibility**: signup/login (OTP, password, OAuth), token issue (JWT + refresh), session revocation, device fingerprint.

**APIs (gRPC)**:
- `Login(LoginReq) → AuthTokens`
- `RefreshToken(RefreshReq) → AuthTokens`
- `Logout(LogoutReq) → Ack`
- `ValidateToken(token) → Claims` (called by API gateway)

**Events**:
- Produces: `user.signed_up`, `user.logged_in`, `user.session.revoked`
- Consumes: `user.deleted` (compensating revoke)

**Scaling**: stateless behind HPA on RPS; Redis cluster for session store; token validation is local JWKS cache → 0ms warm path.

**Failure modes**:
- Redis down → fail-open for token validation (signed JWT is self-contained) but block new logins; rotation of revocation list to in-memory bloom filter.
- OTP gateway down → multi-vendor fallback (MSG91 → Twilio → Plivo) via notification-svc abstraction.

---

## 2. user-svc

**Responsibility**: profile, preferences, KYC, addresses, GDPR/DPDP delete-my-data.

**Storage**: PG schema `user_profile`, soft-delete with tombstone topic.

**Events**:
- Produces: `user.profile.updated`, `user.deleted`
- Consumes: `booking.confirmed` (denormalize last-trip on profile)

**PII handling**: column-level encryption (AWS KMS envelope), field-level masking middleware on gRPC interceptors. Search by hashed phone (SHA-256 + salt).

---

## 3. search-svc

**Responsibility**: read-only discovery API. Bus search by source/dest/date, filters (AC, sleeper, operator, time slot, price), sorting, autocomplete, geo-radius.

**Storage**: ES indices `trips-yyyymmdd`, `routes`, `operators`. Daily rotation, 30-day hot retention, S3 snapshot beyond.

**Read path**:
```
client → CDN → search-svc → Redis (popular query cache) → ES → in-process LRU → response
```

**Events**: consumes everything that affects searchability (`trip.published`, `operator.updated`, `price.snapshot.updated`, `seat.inventory.snapshot`) → updates ES through bulk indexer.

**Scaling**: read replicas of ES, multiple coordinator nodes, query routing by route hash. Search-svc has 60% CPU autoscale target.

**Why not Postgres for search?** ES gives BM25 ranking, fuzzy match, geo queries, and 5-10x faster on multi-filter aggregations.

---

## 4. inventory-svc

**Responsibility**: source of truth for seat inventory per trip. Writes only — reads go to seat-svc/Aerospike.

**Storage**:
- Cassandra `trip_seats` keyed by `(trip_id, seat_no)` → write-heavy LWT for state transitions when needed.
- Postgres `seat_inventory_snapshot` (per trip totals) for accounting & analytics.

**Why Cassandra?** Per-trip seat tables are write-heavy (every lock/unlock/book event), need linear scale, tunable consistency (QUORUM for booking writes, ONE for analytics).

**Events**:
- Produces: `seat.inventory.snapshot` (every 5s for hot trips, change-based otherwise), `seat.released`, `seat.booked`
- Consumes: `booking.cancelled` → release seats

---

## 5. seat-svc

**Responsibility**: distributed seat-lock lifecycle. The thinnest, hottest service.

**Storage**: Redis Cluster (shards by `trip_id`) for ephemeral locks; lock state copied to Cassandra (TTL'd) for forensics.

**APIs (gRPC)**:
- `LockSeats(trip_id, seat_ids[], user_id, ttl) → lock_token` — atomic Lua script
- `ExtendLock(lock_token, extra_ttl) → ack`
- `ReleaseLock(lock_token) → ack`
- `ConfirmBooking(lock_token, booking_id) → ack` (handoff to booking-svc)

See `06-seat-locking-system.md` for the full design.

---

## 6. booking-svc

**Responsibility**: saga orchestrator. Owns booking state machine: `INITIATED → SEATS_LOCKED → PAYMENT_PENDING → CONFIRMED | CANCELLED | EXPIRED`.

**Storage**: PG with strict transactions; saga state in `booking_saga` table; outbox table for events.

**APIs (gRPC + REST)**:
- `InitiateBooking(trip_id, seats[], passengers[], user_id)`
- `ConfirmBooking(booking_id, payment_id)`
- `CancelBooking(booking_id, reason)`
- `GetBooking(booking_id)` — served from PG read-replica

**Sequence**: see `07-booking-engine.md`.

---

## 7. payment-svc

**Responsibility**: payment initiation, PSP routing, webhook ingestion, idempotent settlement, refund initiation.

**Storage**: PG (`payment_attempts`, `payment_intents`, `refunds`); Redis for idempotency keys (24h TTL).

**APIs**:
- `InitiatePayment(booking_id, amount, method, idempotency_key)`
- `ConfirmPayment(payment_id, gateway_ref)`
- `RefundPayment(payment_id, amount, reason, idempotency_key)`
- `HandleWebhook(provider, signed_payload)` (REST endpoint only — receives external webhooks)

**Events**:
- Produces: `payment.initiated/success/failed`, `refund.initiated/completed`
- Consumes: `booking.cancelled` → trigger auto-refund

See `08-payment-system.md`.

---

## 8. wallet-svc

**Responsibility**: redBus wallet, cashback credits, refunds-as-credit, double-entry ledger.

**Storage**: PG with strict `INSERT-only` ledger table (`ledger_entries`); materialised balance in `wallet_balances` updated by trigger.

**Invariant**: sum(debits) = sum(credits) per `txn_id`. Daily reconciliation job in analytics-svc proves invariant.

**Events**: produces `wallet.credited/debited`; consumes `refund.completed`, `cashback.granted`.

---

## 9. notification-svc

**Responsibility**: multi-channel delivery (SMS, email, push, WhatsApp, in-app). Template management, vendor failover, throttling, opt-out.

**Storage**: DynamoDB `notification_log` (HOT writes, TTL 90d), S3 archive.

**Vendor fallback**: SMS = MSG91 → Twilio → Plivo (open circuit on >2% failure for 30s).

**Events**: consumes `notification.send` (single topic, payload contains channel + template id + variables); produces `notification.delivered/failed/bounced`.

**Why DynamoDB?** Write-heavy log with TTL, no need for complex queries.

---

## 10. review-svc

**Responsibility**: trip/operator reviews, rating aggregation, spam/abuse detection, denormalised "operator rating" pushed to search.

**Storage**: PG (source of truth) + ES (text search, aggregations).

**Events**: produces `review.created`, `review.flagged`; consumes `booking.confirmed` → trigger post-trip review request after T+2h.

---

## 11. operator-svc

**Responsibility**: operator onboarding, KYC, contracts, payouts schedules, fleet metadata.

**Storage**: PG with row-level security per operator (multi-tenant).

---

## 12. admin-svc (BFF)

**Responsibility**: backend-for-frontend for internal admin tools (operator portal, ops dashboard, finance recon UI). Federates GraphQL across booking/payment/operator/analytics.

**Auth**: SSO via Okta, RBAC enforced per resource.

---

## 13. analytics-svc

**Responsibility**: BI-style queries, reports, scheduled exports, cohort analysis.

**Storage**: ClickHouse cluster (24 nodes, 3 shards × 2 replicas × 4 partitions); read-only.

**Events**: consumes everything via Flink → ClickHouse Kafka engine.

---

## 14. pricing-svc

**Responsibility**: dynamic fare per (trip, seat-class, time-to-departure, demand). Returns price quote during search and at booking init (locked via quote-id for 15min).

**Storage**: PG (rule store, surge tables); Redis for live price cache.

**Inputs**: real-time occupancy, route popularity, festival calendar, weather (consumed events).

**Output**: `price.quote.created` event (idempotent by quote_id, 15min TTL).

---

## 15. route-svc

**Responsibility**: master data — routes, intermediate stops, boarding/dropping points (with geo), polyline geometry, ETAs.

**Storage**: PG + PostGIS for spatial queries; ES for autocomplete on stop names.

---

## 16. trip-svc

**Responsibility**: trip schedules (operator runs route X on date Y with bus Z at time T). Generates daily trip rollups consumed by search.

**Storage**: Cassandra (`trips_by_date`, `trips_by_route`) — denormalised for read patterns.

---

## 17. realtime-svc

**Responsibility**: WebSocket gateway for: live seat-map updates, live bus tracking, booking status push, support chat.

**Storage**: Redis Cluster for pub/sub; presence stored in Redis sorted sets.

**Scale**: 1M concurrent WS connections per region — sharded by user_id hash, sticky via SWIM-based gossip.

See `10-realtime-system.md`.

---

## 18. recommendation-svc

**Responsibility**: "you may also like" routes, return-journey suggestions, personalised search ranking.

**Stack**: features served from Feast (online store = Redis, offline store = S3 + Parquet); model inference via NVIDIA Triton (gRPC); A/B framework integrated.

---

## 19. support-svc

**Responsibility**: customer tickets, chatbot routing, agent handoff, conversation persistence.

**Storage**: PG (tickets) + ES (search past tickets) + S3 (chat transcript archive).

---

## Service-Level Contracts

Every service MUST expose:

| Endpoint | Purpose |
|---|---|
| `/healthz` | Liveness — process up |
| `/readyz` | Readiness — deps reachable |
| `/metrics` | Prometheus scrape |
| `/debug/pprof` | Profiling (internal mesh only) |
| `/version` | Build SHA + tag |

Every gRPC service registers reflection in non-prod for `grpcurl` debugging.

## Service Maturity Matrix

| Service | SLO (availability) | SLO (p99 latency) | On-call tier |
|---|---|---|---|
| seat-svc | 99.995% | 20ms | Tier 0 (paging) |
| booking-svc | 99.99% | 200ms | Tier 0 |
| payment-svc | 99.99% | 300ms | Tier 0 |
| search-svc | 99.95% | 150ms | Tier 1 |
| notification-svc | 99.9% | 500ms | Tier 1 |
| analytics-svc | 99.5% | 2s | Tier 2 |
