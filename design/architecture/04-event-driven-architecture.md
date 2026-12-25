# 04 — Event-Driven Architecture

## 1. Principles

1. **Single writer per topic** — only the owning service publishes domain events.
2. **Transactional outbox** — domain writes and event production share one DB transaction; a relay (Debezium) drains the outbox to Kafka.
3. **At-least-once delivery + idempotent consumers** — every consumer dedupes via event_id.
4. **Schema-first** — Protobuf in a Confluent-compatible schema registry; backward-compatible by contract test.
5. **No event chains that span services without sagas** — multi-service workflows go through an orchestrator (booking-svc) to keep state visible.
6. **Events describe facts, not commands** — `booking.confirmed` not `confirm-booking`. Commands are gRPC.

## 2. Patterns Used

| Pattern | Where |
|---|---|
| Transactional Outbox | every PG-backed service |
| CDC (Debezium) | PG WAL → Kafka |
| Saga (orchestrated) | booking workflow |
| Saga (choreographed) | post-booking enrichment (review prompt, loyalty points, reco features) |
| Event Sourcing | wallet ledger (insert-only) |
| CQRS | search read model, trip rollups, user history |
| Exactly-once Semantics | Kafka EOS for Flink → ClickHouse; for app consumers we use **at-least-once + idempotent writes** (simpler, equally correct) |
| Dead Letter Queue | every consumer has `<topic>.dlq` |

## 3. Event Envelope (Protobuf)

```protobuf
message EventEnvelope {
    string event_id        = 1;  // ULID, idempotency key
    string event_type      = 2;  // e.g. "booking.confirmed"
    string aggregate_type  = 3;
    string aggregate_id    = 4;
    int32  schema_version  = 5;
    google.protobuf.Timestamp occurred_at = 6;
    string producer        = 7;  // service name + version
    string trace_id        = 8;  // W3C traceparent
    string idempotency_key = 9;
    bytes  payload         = 10; // proto bytes of typed event
    map<string,string> headers = 11;
}
```

Why protobuf over JSON: 3-5× smaller, schema enforced by registry, forward/backward compatibility rules baked in, faster decode.

## 4. Saga: Booking Workflow (Orchestrated)

Orchestrator: `booking-svc`. State persisted in `booking_saga` table; each transition writes outbox.

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant API as API GW
    participant B as booking-svc (orchestrator)
    participant S as seat-svc
    participant P as payment-svc
    participant N as notification-svc
    participant K as Kafka

    U->>API: POST /bookings (init)
    API->>B: gRPC InitiateBooking
    B->>S: gRPC LockSeats
    S-->>B: lock_token
    B->>B: persist saga (SEATS_LOCKED)
    B->>K: outbox → booking.seats_locked
    B-->>API: 201 (booking_id, pay_intent)
    API-->>U: redirect to PSP

    U->>P: complete payment (PSP webhook)
    P->>K: payment.success
    K-->>B: consume payment.success
    B->>B: state → CONFIRMED, write outbox
    K-->>N: consume booking.confirmed
    N->>U: SMS + email + push
```

### Compensations

| Step fails | Compensation |
|---|---|
| Payment fails / timeout | Release seat lock (`seat.released`), refund any captured amount, set booking to `CANCELLED` |
| Payment succeeded but ticket issuance failed | Auto-refund triggered by `booking.failed_post_payment` reconciler |
| User abandons | TTL on lock → seat-svc auto-releases; booking-svc cron expires booking |

## 5. Topic Topology

| Topic | Partitions | RF | Retention | Key | Producer |
|---|---|---|---|---|---|
| `user.signed_up` | 24 | 3 | 7d | user_id | auth-svc |
| `user.logged_in` | 48 | 3 | 24h | user_id | auth-svc |
| `booking.created` | 96 | 3 | 30d | booking_id | booking-svc |
| `booking.seats_locked` | 96 | 3 | 7d | booking_id | booking-svc |
| `booking.confirmed` | 96 | 3 | 90d (compacted) | booking_id | booking-svc |
| `booking.cancelled` | 48 | 3 | 90d | booking_id | booking-svc |
| `booking.expired` | 24 | 3 | 7d | booking_id | booking-svc |
| `payment.initiated` | 48 | 3 | 30d | payment_intent_id | payment-svc |
| `payment.success` | 96 | 3 | 90d | booking_id | payment-svc |
| `payment.failed` | 48 | 3 | 30d | booking_id | payment-svc |
| `refund.initiated` | 24 | 3 | 365d | refund_id | payment-svc |
| `refund.completed` | 24 | 3 | 365d | refund_id | payment-svc |
| `seat.locked` | 192 | 3 | 24h | trip_id | seat-svc |
| `seat.released` | 192 | 3 | 24h | trip_id | seat-svc |
| `seat.booked` | 96 | 3 | 7d | trip_id | inventory-svc |
| `seat.inventory.snapshot` | 192 | 3 | 6h (compacted) | trip_id | inventory-svc |
| `notification.send` | 96 | 3 | 24h | user_id | (any service) |
| `notification.delivered` | 48 | 3 | 7d | message_id | notification-svc |
| `bus.location.updated` | 384 | 3 | 1h | trip_id | telematics ingest |
| `eta.updated` | 192 | 3 | 1h | trip_id | trip-svc |
| `coupon.applied` | 24 | 3 | 90d | user_id | pricing-svc |
| `wallet.updated` | 48 | 3 | 90d | user_id | wallet-svc |
| `review.created` | 24 | 3 | 365d | review_id | review-svc |
| `price.quote.created` | 48 | 3 | 30d | quote_id | pricing-svc |

Plus per-topic DLQ: `<topic>.dlq` (lower partitions, 14d retention).

### Partition sizing rationale

- `seat.*` topics: 192 partitions because hottest trips need parallelism within consumer groups but key = trip_id ensures ordering per trip.
- `booking.*`: 96 partitions targeting 5K bookings/sec peak → ~50 per partition → comfortable headroom.
- `bus.location.updated`: 384 — every active bus pings every 5s; 100K active buses → 20K msg/s; broad fan-out to realtime + analytics.

## 6. Consumer Groups

| Group | Topics | Service | Mode |
|---|---|---|---|
| `booking-orchestrator` | payment.*, seat.released | booking-svc | exactly-effect via idempotent DB upsert |
| `notification-fanout` | booking.confirmed, booking.cancelled, payment.failed, refund.completed | notification-svc | at-least-once + dedup |
| `search-indexer` | trip.*, seat.inventory.snapshot, operator.*, price.* | search-svc | bulk-batch (5K msgs/2s) |
| `aerospike-projector` | seat.inventory.snapshot | inventory-svc projector | CAS by version bin |
| `ledger-writer` | wallet.*, refund.* | wallet-svc | strict order per user_id |
| `analytics-flink` | * (multi-topic) | flink job | EOS Kafka → ClickHouse |
| `realtime-fanout` | seat.locked/released, bus.location.updated, eta.updated | realtime-svc | best-effort, no retry |
| `reco-feature-pipe` | booking.*, search.*, user.* | feast-ingestor | at-least-once |

## 7. Retry & DLQ Strategy

```
consumer -> handler error
   -> increment retry counter (header retry_count)
   -> publish to <topic>.retry.<n> with delay (exponential)
   -> after N=5 attempts -> <topic>.dlq + alert + Jira auto-create
```

Implemented via `kafka-go` middleware: retry tier of 3 topics (`retry.30s`, `retry.5m`, `retry.1h`).

## 8. Exactly-Once & Idempotency

We do **not** rely on Kafka transactions across our app code (operational cost too high). Instead:

- Producers use **idempotent producer** (`enable.idempotence=true`).
- Consumers use **idempotent writes**:
  - Postgres: `INSERT … ON CONFLICT (event_id) DO NOTHING`
  - Cassandra: lightweight transactions only where required (state transitions) — otherwise use last-write-wins by event timestamp.
  - Aerospike: CAS via `version` bin.
- For Flink jobs: native **exactly-once** Kafka source + ClickHouse sink (using `clickhouse-jdbc` with ON CLUSTER inserts and dedup tables).

Idempotency table:

```sql
CREATE TABLE processed_events (
    consumer_group TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    processed_at   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
) PARTITION BY HASH (event_id);
```

7-day retention via `pg_partman`.

## 9. Schema Registry & Evolution Rules

- All schemas registered in **Confluent Schema Registry** (self-hosted on 3 nodes).
- Compatibility mode = **BACKWARD** by default → consumers can be upgraded after producers.
- Mandatory fields use `optional` semantics + default; never remove fields, mark `[deprecated=true]` instead.
- Major breaking change → bump topic version: `booking.confirmed.v2` with parallel run for one sprint, then deprecate v1.

## 10. Operational Concerns

| Concern | Approach |
|---|---|
| Consumer lag SLO | < 30s for booking-related; < 5m for analytics |
| Lag alerts | Burrow + Prometheus exporter, alert if lag > 100K for >2m |
| Rebalance storms | `cooperative-sticky` assignor, `session.timeout=10s`, `max.poll.interval=5m` |
| Skew | Custom partitioner avoids hot-key by mixing trip_id with date for high-volume routes |
| Replay | All consumers support `--from-offset` flag; replay tooling validates idempotency |
| Cross-region | MirrorMaker 2 with `auto.offset.translation` for active-standby |

## 11. Choreography Example — Post-Booking Side Effects

After `booking.confirmed`:

```mermaid
flowchart LR
    BC[booking.confirmed] --> N[notification-svc]
    BC --> L[loyalty-svc credits points]
    BC --> R[review-svc schedules T+2h review prompt]
    BC --> F[feast feature pipeline]
    BC --> A[analytics flink]
    BC --> O[operator payout queue]
```

Each consumer is independent. No orchestrator needed — these tasks have no mutual dependency.

## 12. Anti-Patterns We Explicitly Avoid

- **Producing events outside a DB transaction** (would lose events on crash between commit and produce).
- **Reading-then-writing without optimistic concurrency** — would corrupt aggregates under retry.
- **Embedding heavy payloads in events** — events carry IDs + minimal denormalised fields; consumers fetch via gRPC if more needed (or we publish a separate "snapshot" topic).
- **Synchronous fan-out chains** — every async hop is via Kafka, not gRPC.
