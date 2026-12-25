# 06 — Seat Locking System (the crown jewel)

## 1. The Problem

A trip has 40 seats. At Diwali 6:01 pm, 12,000 users on the same trip race to click "select seat 23 + book". We must:

1. Never allow two users to lock the same seat simultaneously.
2. Never allow a booking to confirm against a seat that has been booked, cancelled, expired, or transferred.
3. Release locks promptly when users abandon (or pay).
4. Survive Redis node failure, network partition, GC pause, app crash.
5. Keep p99 lock latency under 20ms.

## 2. Locking Model — Hybrid Pessimistic + Optimistic

| Phase | Concurrency Control |
|---|---|
| Seat selection (frontend) | Soft "hover lock" — purely visual, no server lock |
| Seat reservation (intent) | **Pessimistic** distributed lock in Redis via Lua, TTL = 10 min |
| Booking confirmation (post-payment) | Re-validate lock + **DB unique constraint** in Cassandra LWT and PG `bookings.pnr` |
| Inventory snapshot eventually-consistent broadcast | Async via Kafka |

We trust Redis for the **fast path** and Cassandra LWT + Postgres unique constraint as **last-line correctness**.

## 3. Redis Data Layout

```
Key:    seatlock:{trip_id}:{journey_date}:{seat_no}
Value:  lock_token (UUIDv7)
TTL:    600 seconds

Aux key: seatlock:trip:{trip_id}:{journey_date}
         SET of "seat_no|lock_token" — used for bulk release
TTL:     600 seconds (refreshed on each lock)
```

All seats of a single trip share the same Redis shard via `{trip_id}:{journey_date}` hash tag, so Lua scripts work atomically across all seats in one call.

## 4. The Lock Script (Lua, atomic on a single shard)

```lua
-- KEYS: list of seatlock keys
-- ARGV: [lock_token, ttl_seconds, user_id]
local token = ARGV[1]
local ttl   = tonumber(ARGV[2])
local user  = ARGV[3]

-- 1. Ensure NONE of the seats are already locked
for i=1,#KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    return {err='SEAT_TAKEN', seat=KEYS[i]}
  end
end

-- 2. Lock all atomically
for i=1,#KEYS do
  redis.call('SET', KEYS[i], token, 'EX', ttl, 'NX')
end

-- 3. Maintain aux set for fast release
local aux = 'seatlock:trip:'..ARGV[4]..':'..ARGV[5]
for i=1,#KEYS do
  redis.call('SADD', aux, KEYS[i]..'|'..token)
end
redis.call('EXPIRE', aux, ttl)

return {ok=token}
```

Because the script runs atomically in a single Redis node and all keys hash to the same slot, we get **all-or-nothing** semantics.

## 5. Redlock — Should We?

We **don't use full Redlock** across 5 independent Redis masters. Reasons:
- Operational complexity (5 separate clusters).
- Martin Kleppmann's critique on clock-skew correctness is real.
- We **don't need cross-shard distributed locks** — seats of one trip live in one shard via hash-tagging.

What we *do* use:
- Single-shard Redis cluster with **Redis Enterprise CRDB** (or AOF + replica) — strong leader, automatic failover.
- For absolute correctness on financial confirm, **Cassandra LWT** on `trip_seats` table provides the final guarantee.

## 6. Sequence — Happy Path

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant BS as booking-svc
    participant SS as seat-svc
    participant RD as Redis
    participant CS as Cassandra
    participant AS as Aerospike

    U->>BS: InitiateBooking(trip, seats[A1,A2])
    BS->>SS: LockSeats(trip, [A1,A2], user, ttl=600s)
    SS->>RD: EVAL lock.lua KEYS=[seatlock:T:D:A1, seatlock:T:D:A2]
    RD-->>SS: {ok: lock_token}
    SS->>CS: UPDATE trip_seats SET state='LOCKED', lock_token=:t WHERE trip_id=:T AND seat_no IN ('A1','A2') IF state='AVAILABLE'
    CS-->>SS: applied=true
    SS->>AS: async write — seats[A1]=1, seats[A2]=1, version++
    SS-->>BS: lock_token
    BS-->>U: 201 (booking_id, redirect to payment)

    Note over U,BS: ... user pays ...

    U->>BS: ConfirmBooking(booking_id, payment_id)
    BS->>SS: ConfirmBooking(lock_token, booking_id)
    SS->>CS: UPDATE trip_seats SET state='BOOKED', booking_id=:b WHERE ... IF lock_token=:t
    CS-->>SS: applied=true
    SS->>RD: DEL seatlock:T:D:A1, seatlock:T:D:A2
    SS->>AS: async write — seats[A1]=2, seats[A2]=2, version++
    SS-->>BS: confirmed
```

## 7. Failure Scenarios & Mitigations

### 7.1 User abandons (closes app)

- TTL of 10m on Redis key → auto-release.
- A cron in seat-svc scans expired Cassandra `LOCKED` rows every 60s as a backstop (rows where `lock_expires < now()`) and resets to `AVAILABLE`, emits `seat.released`.

### 7.2 Redis node failover

- Aerospike + Cassandra hold authoritative state.
- During failover (sub-second), the Lua script on the new primary still works because data was replicated synchronously.
- Replication lag can cause a "lost lock" — a user might see their seat re-appear available. Booking confirmation still rejects via Cassandra LWT, so correctness holds; UX may show a "seat no longer available" error. We surface a graceful "your seat was released, please choose another" message.

### 7.3 Application crash holding lock

- Lock is keyed by `lock_token`, not session — TTL handles cleanup.
- Idempotent restart: on restart, booking-svc reads pending sagas, decides per state.

### 7.4 Network partition between user and our edge

- User cannot complete payment → TTL expires → seat released.
- If user later pays (delayed webhook), payment-svc detects seat is gone via Cassandra LWT and auto-refunds.

### 7.5 Two booking-svc replicas racing on same booking

- Cassandra LWT on `bookings_by_pnr` and Postgres UNIQUE on `pnr` guarantee one wins.
- `version` column optimistic-lock guards updates.

### 7.6 GC pause on booking-svc longer than TTL

- Mitigated by **fencing token** (monotonic `version` per seat in Cassandra). Even if a stale process resumes after TTL expiry, its CAS will see a newer `version` and abort.

### 7.7 Replay-attack / duplicate confirm

- `ConfirmBooking` takes `lock_token` + `booking_id`; both must match. After successful confirm, lock is deleted → second attempt fails with `409 Conflict`.

## 8. Hot-Route Contention Plan

Routes like Bangalore↔Hyderabad on Diwali eve see 5,000 lock attempts per second on a 40-seat bus.

- **Optimistic admission control**: a Redis counter `attempts:{trip_id}:{date}` rate-limits per trip to e.g. 200 rps; excess gets HTTP 429 + suggested alternatives.
- **Pre-warm Aerospike** with the full seat map.
- **Co-location**: route all attempts of a given trip to the same booking-svc pod (consistent hashing in API gateway) to maximise cache locality and avoid cross-pod thrash.

## 9. Cancellation & Auto-Release

- When a booking is cancelled or expires, `seat.released` event fires.
- Inventory-svc consumes, updates Cassandra and Aerospike.
- Realtime-svc consumes, pushes WebSocket update to all viewers of that trip's seat map → seat goes green again instantly.

## 10. Optimistic Locking on Inventory Snapshots

Aerospike record carries `version: long`. Every write does CAS:

```
key := "seat_map:{trip_id}:{date}"
read record (key) -> (bins, gen)
mutate seats map
write with policy: generation = gen, exclusive = false
```

If write fails due to generation mismatch → retry with bounded jitter, fail open after 3 retries (Cassandra remains source of truth).

## 11. SLOs

| Operation | p50 | p99 | Notes |
|---|---|---|---|
| LockSeats (Redis Lua) | 2ms | 12ms | single shard call |
| LockSeats with Cassandra LWT | 8ms | 35ms | LWT = 2-RTT to QUORUM |
| Aerospike async write | 1ms | 5ms | non-blocking; behind queue |
| ReleaseLock | 1ms | 8ms | DEL only |
| ConfirmBooking | 12ms | 60ms | LWT + DEL + outbox |

## 12. Test Plan

- **Chaos**: kill Redis primary mid-lock; verify Cassandra LWT prevents double booking.
- **Load**: 10K rps lock attempts on a single trip; verify <0.001% duplicates (we expect zero).
- **Soak**: 24h of mixed load; lock-leak check (count rows where `state=LOCKED AND lock_expires<now-1min` must be 0 after the cron).
- **Property test (rapid + go-fuzz)**: random sequences of lock/extend/release/confirm; invariant — for any (trip, seat), at most one booking_id is ever assigned with `state=BOOKED`.

## 13. Why Not Just Database-Level Lock?

Postgres `SELECT … FOR UPDATE` on a `seats` table works at low scale, but at our QPS:
- Hot row contention destroys throughput (lock convoy).
- Connections explode (pgbouncer transaction pooling caps at ~10K active).
- Latency spikes during commit fsync.

Redis + Lua wins on latency. Cassandra LWT wins on horizontal scale for the durable step. Postgres uniqueness on PNR gives the human-readable backup.

## 14. Why Not Just Cassandra LWT for Everything?

LWT is ~3× the cost of a regular write (Paxos round). At our volume, doing every lock as LWT would melt Cassandra. So Redis handles the fast intent-lock; LWT runs only at confirmation time when stakes are highest.

## 15. Future Improvements

- Move to **Aerospike strong-consistency mode** as the *sole* lock store, eliminating Redis from the critical path. Requires careful migration, deferred to v2.
- Adaptive TTL — longer during payment 3DS flows.
- Predictive pre-locking when user reaches the payment page (improves conversion by 4-7%).
