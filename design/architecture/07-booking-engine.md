# 07 — Booking Engine

## 1. State Machine

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> SEATS_LOCKED: seats reserved
    INITIATED --> FAILED: lock failure / validation error
    SEATS_LOCKED --> PAYMENT_PENDING: pay intent created
    SEATS_LOCKED --> EXPIRED: TTL passes with no payment
    PAYMENT_PENDING --> CONFIRMED: payment.success consumed
    PAYMENT_PENDING --> FAILED: payment.failed
    PAYMENT_PENDING --> EXPIRED: TTL expiry
    CONFIRMED --> CANCELLED: user/cust-care cancellation
    CANCELLED --> REFUND_INITIATED: refund eligible
    REFUND_INITIATED --> REFUND_COMPLETED
    EXPIRED --> [*]
    FAILED --> [*]
    REFUND_COMPLETED --> [*]
```

Transitions enforced by a Postgres trigger:

```sql
CREATE FUNCTION fn_validate_booking_state() RETURNS trigger AS $$
DECLARE
  allowed CONSTANT JSONB :=
    '{"INITIATED":["SEATS_LOCKED","FAILED"],
      "SEATS_LOCKED":["PAYMENT_PENDING","EXPIRED","FAILED"],
      "PAYMENT_PENDING":["CONFIRMED","FAILED","EXPIRED"],
      "CONFIRMED":["CANCELLED"],
      "CANCELLED":["REFUND_INITIATED"],
      "REFUND_INITIATED":["REFUND_COMPLETED"]}'::jsonb;
BEGIN
  IF OLD.state IS NULL THEN RETURN NEW; END IF;
  IF NOT (allowed->OLD.state) ? NEW.state THEN
    RAISE EXCEPTION 'invalid transition % -> %', OLD.state, NEW.state;
  END IF;
  RETURN NEW;
END$$ LANGUAGE plpgsql;
```

## 2. End-to-End Booking Saga

The saga orchestrator lives in `booking-svc`. Each step is durable in `booking_saga` and re-runnable.

```mermaid
sequenceDiagram
    autonumber
    participant U as Mobile/Web
    participant GW as API GW
    participant B as booking-svc
    participant Q as pricing-svc
    participant S as seat-svc
    participant P as payment-svc
    participant PSP as Razorpay/Cashfree
    participant N as notification-svc
    participant K as Kafka
    
    U->>GW: POST /v1/bookings/initiate
    GW->>B: gRPC InitiateBooking(idempotency_key, trip, seats, passengers, contact)
    B->>Q: gRPC GetPriceQuote(trip, seats, user_id)
    Q-->>B: quote_id, total_amount (valid 15m)
    B->>S: gRPC LockSeats(trip, seats, user_id, ttl=600s)
    S-->>B: lock_token
    B->>B: BEGIN tx — insert booking, insert saga, insert outbox(booking.created, booking.seats_locked)
    B->>B: COMMIT
    B-->>GW: 201 {booking_id, pay_intent_redirect_url, expires_at}
    GW-->>U: redirect to PSP
    
    U->>PSP: complete payment (UPI/3DS)
    PSP-->>P: webhook payment_captured
    P->>P: idempotency check, verify HMAC
    P->>K: produce payment.success
    K-->>B: consume payment.success
    B->>B: BEGIN tx — booking state=CONFIRMED, version++, outbox(booking.confirmed)
    B->>S: gRPC ConfirmBooking(lock_token, booking_id)
    S-->>B: ack
    B->>B: COMMIT
    
    K-->>N: consume booking.confirmed
    N->>U: SMS + email + push (ticket attached)
```

## 3. Saga Persistence Schema

```sql
CREATE TABLE booking_saga (
    booking_id      UUID PRIMARY KEY,
    state           saga_state_enum NOT NULL,    -- mirrors booking state
    current_step    saga_step_enum NOT NULL,     -- LOCK, PRICE, PAY, CONFIRM, NOTIFY, COMP_RELEASE...
    step_status     saga_status_enum NOT NULL,   -- PENDING, IN_PROGRESS, DONE, FAILED, COMPENSATING
    retry_count     SMALLINT DEFAULT 0,
    next_attempt_at TIMESTAMPTZ,
    payload         JSONB NOT NULL,
    last_error      TEXT,
    updated_at      TIMESTAMPTZ DEFAULT now()
);
```

A **saga-runner** goroutine in every booking-svc pod scans rows where `step_status='FAILED'` and `next_attempt_at <= now()` and attempts compensation/recovery.

## 4. Idempotency

| Boundary | Mechanism |
|---|---|
| `POST /bookings/initiate` | `Idempotency-Key` header → row in `idempotency_keys (user_id, key, response, expires_at)` table, TTL 24h. Duplicate returns stored response. |
| Kafka consumers | `processed_events (consumer_group, event_id)` insert-on-conflict |
| PSP webhooks | `payment_attempts` unique `(psp, psp_event_id)` |
| Refunds | Idempotency key forwarded to PSP refund API |

## 5. Compensations

| Step that failed | Compensation |
|---|---|
| Seat lock OK, but pricing returns error | Release lock, fail booking |
| Payment initiated, but PSP returns error pre-payment | Release lock, mark FAILED |
| Payment succeeded, but ConfirmBooking RPC fails | Retry up to 5 times with backoff; on final fail, trigger automatic full refund and alert |
| Seat already taken (Cassandra LWT failed) | Auto-refund + send "seat unavailable" email |
| Notification fails | Retry in notification-svc DLQ; doesn't affect booking state |

## 6. Booking ID & PNR

- `booking_id` = UUID v7 (time-ordered, indexable).
- `pnr` = 8-char base32 (Crockford) derived from a sequence + salt → human-friendly, no ambiguous chars, collision-resistant within partition.

```go
pnr := base32.EncodeStripPad(combineSequenceAndChecksum(seq))
```

UNIQUE constraint on `pnr` is the last-line guarantee against duplicate confirmations.

## 7. APIs (selected)

### REST (client-facing)

```
POST   /v1/bookings/initiate
GET    /v1/bookings/{booking_id}
POST   /v1/bookings/{booking_id}/cancel
GET    /v1/users/me/bookings?cursor=…&limit=20
POST   /v1/bookings/{booking_id}/passengers (edit before journey)
```

### gRPC (internal)

```protobuf
service Booking {
  rpc InitiateBooking(InitiateBookingReq) returns (InitiateBookingResp);
  rpc ConfirmBooking(ConfirmBookingReq)   returns (ConfirmBookingResp);
  rpc CancelBooking(CancelBookingReq)     returns (CancelBookingResp);
  rpc GetBooking(GetBookingReq)           returns (BookingDetails);
  rpc ListUserBookings(ListUserBookingsReq) returns (ListUserBookingsResp);
}
```

Idempotency key passed via gRPC metadata: `x-idempotency-key: <uuid>`.

## 8. Cancellation Policy Engine

Configurable per route/operator:

```
- > 24h before journey   → 90% refund, 10% fee
- 12-24h before          → 75% refund
- 6-12h                  → 50% refund
- 2-6h                   → 25%
- < 2h or no-show        → 0%
```

Rules expressed in `pricing-svc` policy DSL, version-controlled, audit-logged.

## 9. Group Booking & Hold

- Up to 6 seats per booking; for larger groups, multiple bookings linked via `group_id`.
- "Hold" feature (premium users) — extend lock to 30 minutes for a fee, recorded in `holds` table.

## 10. Edits & Modifications

Allowed before T-4h:
- Passenger name (twice maximum) — audit logged.
- Boarding point (within same city).

NOT allowed:
- Date/time change — must cancel + rebook.
- Operator change — different contract.

## 11. Failure Mode Matrix

| Failure | Detection | User Experience | System Action |
|---|---|---|---|
| Lock failed (seat taken) | seat-svc returns error | "Seat just taken, refresh" | Booking row not created |
| Payment 3DS user dropped | Webhook timeout (5m) | "Payment incomplete" page | Auto-release lock, FAILED |
| Payment success, confirm gRPC fails | Saga retry counter | User briefly sees "processing" | Retry; if persistent, auto-refund + page on-call |
| Cassandra LWT failed at confirm | applied=false | "Sorry, seat unavailable" | Auto-refund + apology email |
| Duplicate webhook | dedup table | n/a | Silent dedupe |
| Out-of-band cancel during payment | state machine forbids | User sees error | Refund flow |

## 12. Booking-Centric KPIs (Tier-0 Alerts)

| KPI | SLO | Page if breached |
|---|---|---|
| `booking_init_success_rate` | ≥ 99.5% | 5m sustained |
| `booking_confirm_success_rate` | ≥ 99.9% | 5m sustained |
| `seat_lock_to_confirm_rate` | ≥ 75% | 30m drop |
| p99 InitiateBooking | < 300ms | 10m |
| p99 ConfirmBooking | < 250ms | 10m |
| Auto-refund volume | < 0.1% of bookings | 15m spike |
| Saga stuck (`step_status=FAILED`, age > 10m) | 0 rows | immediate page |

## 13. Why orchestrator over choreography?

For booking we picked orchestration because:
- Money is involved → we want a single place that knows "where am I in the saga?".
- Recoverability is easier: the saga table is the truth, debugger can replay.
- Compensations are explicit, not implicit from event chains.

For *post-booking* fan-out (notifications, points, ML features) we use choreography — those tasks are independent and don't need centralised coordination.

## 14. Throughput Math

Peak 5K bookings/sec:
- 1 row insert + 1 outbox insert + 1 saga insert per booking init = 3 writes per req.
- After Aurora optimisations (`work_mem=128MB`, batched commits, async commit OFF for booking writes) → ~30K writes/sec on r6g.8xlarge writer.
- Headroom 3× via vertical scale + reader-routing for reads.

## 15. Data Lifecycle

| Stage | Storage |
|---|---|
| Active (`expires_at > now()` or recently confirmed) | PG hot partition |
| Recent (last 90d) | PG warm partition |
| Archived (>1y) | S3 (Parquet, partitioned by year/month), queryable via Athena |
| Analytics | ClickHouse retains 2y |
