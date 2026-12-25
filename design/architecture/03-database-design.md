# 03 — Database Design

## 1. Polyglot Persistence Map

| Datastore | Workload | Why this engine | Consistency |
|---|---|---|---|
| **PostgreSQL (Aurora)** | Bookings, payments, refunds, wallet ledger, operator master, user profile | ACID, RI, mature, partial indexes, MVCC, logical replication for CDC | Strong (single-leader) |
| **Cassandra** | Trip seat state, trip rollups by date/route, booking history | Linear write scale, tunable consistency, TTL native | Tunable (QUORUM for writes) |
| **Aerospike** | Hot seat-availability map per (trip, date) | Sub-millisecond reads at 1M ops/sec/node, hybrid SSD storage, strong-consistency mode | Strong (CP mode) |
| **Redis Cluster** | Locks, sessions, rate-limit, search cache, hot price quotes, idempotency keys | µs latency, Lua atomicity, native pub/sub | Best-effort |
| **Elasticsearch** | Bus/route/operator search, autocomplete, review text, ticket text | Inverted index, BM25 scoring, fuzzy, geo, aggregations | Eventual (near-real-time refresh) |
| **ClickHouse** | OLAP — funnels, occupancy, RPM, finance | Columnar, vectorised, MergeTree, 100x faster than PG for aggregates | Eventual |
| **DynamoDB** | Notification delivery log | Massive write TPS, native TTL, on-demand pricing | Strong (single-region) |
| **S3** | Invoices, ML features, ES snapshots, ticket transcripts | Cheap, durable, lifecycle policies | n/a |

## 2. PostgreSQL Schema — Booking & Payments

### 2.1 Logical Layout

Five physical Aurora clusters (one per bounded context), connected via cross-cluster CDC where needed:

```
booking_db    — booking-svc
payment_db    — payment-svc
wallet_db     — wallet-svc
user_db       — user-svc, auth-svc (separate schemas)
operator_db   — operator-svc, route-svc, pricing-svc
```

No cross-DB joins. Cross-context reads use gRPC or denormalisation.

### 2.2 `booking_db.bookings`

```sql
CREATE TABLE bookings (
    booking_id        UUID PRIMARY KEY,           -- v7 UUID (time-sortable)
    user_id           UUID NOT NULL,
    trip_id           UUID NOT NULL,
    journey_date      DATE NOT NULL,
    operator_id       UUID NOT NULL,
    state             booking_state_enum NOT NULL,
    pnr               VARCHAR(10) UNIQUE NOT NULL,
    total_amount      NUMERIC(12,2) NOT NULL,
    currency          CHAR(3) NOT NULL DEFAULT 'INR',
    seat_ids          TEXT[] NOT NULL,            -- denormalised for fast read
    contact_phone     BYTEA,                       -- KMS-encrypted
    contact_email     BYTEA,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    confirmed_at      TIMESTAMPTZ,
    cancelled_at      TIMESTAMPTZ,
    expires_at        TIMESTAMPTZ NOT NULL,        -- lock expiry
    version           INT NOT NULL DEFAULT 1,      -- optimistic concurrency
    metadata          JSONB
) PARTITION BY RANGE (journey_date);

CREATE INDEX ON bookings (user_id, created_at DESC);
CREATE INDEX ON bookings (trip_id, journey_date);
CREATE UNIQUE INDEX ON bookings (pnr);
CREATE INDEX ON bookings (state) WHERE state IN ('INITIATED','PAYMENT_PENDING');
```

**Partition** by journey_date (monthly) → 12 partitions kept hot, older archived to S3 via `pg_partman`.

**State transitions** enforced via trigger function `validate_booking_state_transition()`.

### 2.3 `booking_db.booking_saga`

```sql
CREATE TABLE booking_saga (
    booking_id      UUID PRIMARY KEY REFERENCES bookings(booking_id),
    current_step    saga_step_enum NOT NULL,
    step_status     saga_status_enum NOT NULL,
    payload         JSONB NOT NULL,
    last_event_id   UUID,
    retry_count     SMALLINT DEFAULT 0,
    next_attempt_at TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ DEFAULT now()
);
```

### 2.4 Outbox Pattern Table (every transactional service)

```sql
CREATE TABLE outbox (
    id              BIGSERIAL PRIMARY KEY,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    UUID NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    headers         JSONB NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ DEFAULT now(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX ON outbox (published_at) WHERE published_at IS NULL;
```

Debezium tails this table → Kafka. After publish, the relay marks `published_at`. We never lose an event because the DB write and outbox write happen in **the same transaction**.

### 2.5 `payment_db.payment_intents`

```sql
CREATE TABLE payment_intents (
    intent_id          UUID PRIMARY KEY,
    booking_id         UUID NOT NULL,
    user_id            UUID NOT NULL,
    amount             NUMERIC(12,2) NOT NULL,
    currency           CHAR(3) NOT NULL,
    idempotency_key    TEXT NOT NULL,
    state              payment_state_enum NOT NULL,
    psp                TEXT NOT NULL,               -- razorpay, cashfree, stripe
    psp_intent_id      TEXT,
    method             TEXT,                        -- upi, card, netbanking, wallet
    created_at         TIMESTAMPTZ DEFAULT now(),
    succeeded_at       TIMESTAMPTZ,
    failed_at          TIMESTAMPTZ,
    failure_code       TEXT,
    raw_response       JSONB,
    CONSTRAINT uq_idempotency UNIQUE (user_id, idempotency_key)
);

CREATE INDEX ON payment_intents (booking_id);
CREATE INDEX ON payment_intents (psp_intent_id);
CREATE INDEX ON payment_intents (state, created_at) WHERE state = 'PENDING';
```

### 2.6 `wallet_db.ledger_entries` (immutable double-entry)

```sql
CREATE TABLE ledger_entries (
    entry_id     BIGSERIAL PRIMARY KEY,
    txn_id       UUID NOT NULL,
    user_id      UUID NOT NULL,
    account      TEXT NOT NULL,           -- wallet, cashback, escrow
    direction    CHAR(1) NOT NULL CHECK (direction IN ('D','C')),
    amount       NUMERIC(12,2) NOT NULL CHECK (amount > 0),
    balance_after NUMERIC(12,2) NOT NULL,
    reference    TEXT NOT NULL,
    metadata     JSONB,
    created_at   TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX ON ledger_entries (user_id, created_at DESC);
CREATE INDEX ON ledger_entries (txn_id);
```

**Invariant** (enforced by daily job): `SELECT txn_id FROM ledger_entries GROUP BY txn_id HAVING SUM(CASE WHEN direction='D' THEN amount ELSE -amount END) <> 0` returns zero rows.

## 3. Cassandra Schemas

### 3.1 `trip_seats` (per-seat state)

```cql
CREATE TABLE trip_seats (
    trip_id       uuid,
    journey_date  date,
    seat_no       text,
    state         text,            -- AVAILABLE, LOCKED, BOOKED, BLOCKED
    locked_by     uuid,            -- user_id
    lock_token    uuid,
    lock_expires  timestamp,
    booking_id    uuid,
    updated_at    timeuuid,
    PRIMARY KEY ((trip_id, journey_date), seat_no)
) WITH default_time_to_live = 2592000  -- 30 days post-journey
   AND compaction = { 'class':'TimeWindowCompactionStrategy', 'compaction_window_unit':'DAYS', 'compaction_window_size':1 };
```

Partition key `(trip_id, journey_date)` → all 40-60 seats of a trip live in one partition → single read fetches the seat map.

### 3.2 `bookings_by_user` (denormalised read view)

```cql
CREATE TABLE bookings_by_user (
    user_id     uuid,
    created_at  timestamp,
    booking_id  uuid,
    pnr         text,
    state       text,
    route       text,
    journey_date date,
    seat_ids    list<text>,
    amount      decimal,
    PRIMARY KEY (user_id, created_at, booking_id)
) WITH CLUSTERING ORDER BY (created_at DESC);
```

Populated by Kafka consumer from `booking.confirmed` event.

### 3.3 `trips_by_route_date` (search backfill)

```cql
CREATE TABLE trips_by_route_date (
    source_city   text,
    dest_city     text,
    journey_date  date,
    departure_ts  timestamp,
    trip_id       uuid,
    operator_id   uuid,
    bus_type      text,
    available_seats int,
    min_fare      decimal,
    PRIMARY KEY ((source_city, dest_city, journey_date), departure_ts, trip_id)
);
```

## 4. Aerospike — Hot Inventory

Single set `seat_map` keyed by `{trip_id}:{journey_date}`. Bins:
- `total` (int)
- `available` (int)
- `seats` (map<string, byte>) where byte = 0 available / 1 locked / 2 booked
- `updated_at` (long)
- `version` (long, monotonic)

**Why Aerospike?** 150-300µs reads from SSD-backed namespace at 1M+ ops/sec/node. We hit Aerospike for **every** seat-map render — at peak 30K rps just for that. PG/Cassandra would melt. Strong-consistency mode (`commit-to-device`) gives us correctness on writes.

Writes are **async-write-back from inventory-svc** via Kafka consumer; conflict resolution uses `version` bin (CAS).

## 5. Redis Layout

```
# Locks
seatlock:{trip_id}:{seat_no}     STRING ttl=600s   value=lock_token
seatlock:trip:{trip_id}          SET (members = seat_no:lock_token)

# Sessions
session:{session_id}             HASH ttl=86400s

# Idempotency
idem:pay:{user_id}:{key}         STRING ttl=86400s value=payment_intent_id

# Rate-limit (token bucket)
rl:{user_id}:{endpoint}          STRING (token count) ttl=60s

# Cache
search:{hash(query+filters)}     STRING ttl=30s  value=gzip(json)
trip:meta:{trip_id}              HASH ttl=300s
price:quote:{quote_id}           STRING ttl=900s

# Pub/Sub
seat.update.{trip_id}            channel
bus.location.{trip_id}           channel
```

Redis Cluster: 6 primary shards × 2 replicas = 12 nodes. Slots distributed by `{trip_id}` hash-tag so all seats of one trip live in the same shard → Lua scripts work.

## 6. Elasticsearch Indices

| Index | Docs | Refresh interval | Replicas | Shards |
|---|---|---|---|---|
| `trips-yyyymmdd` (daily) | ~5M per day | 5s | 2 | 12 |
| `routes` | 50K | 30s | 2 | 3 |
| `operators` | 5K | 60s | 2 | 1 |
| `reviews` | 200M cumulative | 10s | 1 | 24 |

**ILM**: hot 1d → warm 7d → cold 30d → delete 90d (snapshots in S3).

Trips indexed via Kafka → Logstash → ES bulk API (5K docs/batch, 2s flush).

## 7. ClickHouse — Analytics

```sql
CREATE TABLE events.bookings_fact ON CLUSTER analytics (
    event_date Date,
    event_ts DateTime64(3),
    booking_id UUID,
    user_id UUID,
    trip_id UUID,
    operator_id UUID,
    source_city LowCardinality(String),
    dest_city LowCardinality(String),
    amount Decimal(12,2),
    state LowCardinality(String),
    payment_method LowCardinality(String),
    is_refund UInt8,
    coupon_code LowCardinality(String)
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/bookings_fact', '{replica}')
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, source_city, operator_id, booking_id)
TTL event_date + INTERVAL 2 YEAR;
```

Backed by Kafka engine table + materialised views for hot dashboards (DAU, GMV, route occupancy heatmap).

## 8. Partitioning & Sharding Strategy

| Data | Strategy |
|---|---|
| Postgres `bookings` | Range on journey_date (monthly) |
| Postgres `payment_intents` | Range on created_at (monthly) |
| Postgres `ledger_entries` | Range on created_at (monthly) |
| Cassandra `trip_seats` | Hash on (trip_id, journey_date) |
| Aerospike `seat_map` | Hash on (trip_id, journey_date) |
| ES `trips` | Daily index |
| ClickHouse | Monthly partition + sharded by hash(booking_id) |
| Redis | Hash slot, tagged by `{trip_id}` |

## 9. Replication

| System | Mode | Target lag |
|---|---|---|
| Aurora | Single-writer + 5 readers + cross-region async | <1s intra, <10s cross |
| Cassandra | RF=3, NetworkTopologyStrategy, 2 DCs | <2s |
| Aerospike | RF=2 within DC, XDR async to DR | <5s |
| Redis | Primary + 1 replica per shard | <100ms |
| ES | 2 replicas | <2s |
| ClickHouse | 2 replicas per shard via ZK | <5s |

## 10. Backup, PITR, Retention

| System | Backup | PITR | Retention |
|---|---|---|---|
| Aurora | Continuous snapshots to S3 | 35 days | 7 yrs in Glacier (finance) |
| Cassandra | Medusa to S3, daily snapshot + incremental | 14 days | 1 year |
| Aerospike | XDR + nightly dump to S3 | 7 days | 30 days |
| Redis | RDB+AOF, snap every 15m to S3 | n/a | 7 days |
| ES | Snapshot to S3 every 6h | n/a | 90 days |
| ClickHouse | clickhouse-backup to S3 daily | n/a | 2 years |

## 11. Consistency & CAP Decisions

| Service | Consistency choice | Why |
|---|---|---|
| Booking writes | CP (Postgres strong, blocks on partition) | Money + duplicate prevention |
| Payment | CP | Money |
| Seat lock | CP (Redlock + Lua) | Correctness > availability for short critical window |
| Inventory snapshot | AP (Aerospike eventual via async-write-back) | Reads tolerate 50-200ms staleness |
| Search | AP (ES eventual ~5s) | Showing slightly stale seat counts OK, refined at booking time |
| Analytics | AP | Reports OK to be 5-minute lagged |
| Notifications | AP (at-least-once delivery) | Dedup keys at consumer |

## 12. Hot-Path SQL — `confirm-booking` transaction

```sql
BEGIN;
SELECT * FROM bookings WHERE booking_id = $1 FOR UPDATE;
UPDATE bookings
   SET state='CONFIRMED', confirmed_at=now(), version=version+1
 WHERE booking_id=$1 AND version=$2 AND state='PAYMENT_PENDING';
-- if rowcount = 0 → 409 conflict
INSERT INTO outbox(aggregate_type, aggregate_id, event_type, payload)
VALUES ('booking', $1, 'booking.confirmed', $3::jsonb);
COMMIT;
```

Optimistic concurrency via `version`, outbox write inside the txn.

## 13. Anti-Patterns We Avoid

- **Shared databases** across services — never.
- **Distributed transactions / 2PC across PG instances** — replaced by sagas.
- **SELECT * in hot path** — explicit projection only.
- **N+1 over gRPC** — DataLoader pattern with `singleflight`.
- **ORM in hot paths** — sqlc-generated typed code; raw SQL where necessary.
- **Storing JWT tokens in DB** — only revocation list in Redis.
