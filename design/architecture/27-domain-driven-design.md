# 27 — Domain-Driven Design

## 1. Strategic Design

### 1.1 Bounded Contexts

| Context | Bounded scope | Services |
|---|---|---|
| Identity & Access | who you are, can you do this | auth-svc, user-svc |
| Inventory | what's available to sell | inventory-svc, seat-svc, trip-svc, route-svc |
| Supply | who supplies it | operator-svc, pricing-svc |
| Sales & Booking | conversion + saga orchestration | booking-svc |
| Payments | money in | payment-svc |
| Ledger / Wallet | money state | wallet-svc |
| Discovery | finding inventory | search-svc, recommendation-svc |
| Customer Engagement | feedback + messages | review-svc, notification-svc, support-svc |
| Real-time Experience | live updates | realtime-svc |
| Analytics & Data | learning from data | analytics-svc, ML platform |

### 1.2 Context Map

```mermaid
flowchart LR
    IAM[Identity] -->|customer/conformist| Booking[Sales & Booking]
    Booking -->|customer/supplier| Inv[Inventory]
    Booking -->|customer/supplier| Pay[Payments]
    Pay -->|customer/supplier| Led[Ledger / Wallet]
    Inv -->|published language: trip & seat events| Disc[Discovery]
    Supply[Supply] -->|published language| Inv
    Booking -->|event sub| Engage[Engagement]
    Booking -->|event sub| Analytics
```

Relationships:
- **Sales/Booking** is *customer* of Inventory, Payments, Pricing (asks them, doesn't dictate).
- **Discovery** is *downstream consumer* of Inventory & Supply via events (anti-corruption layer on the read side).
- **Engagement & Analytics** subscribe to events but never write into transactional contexts.

### 1.3 Ubiquitous Language (excerpt)

| Term | Meaning |
|---|---|
| Trip | A scheduled run on a specific date — owned by Supply context |
| Seat | A position on a bus — owned by Inventory context |
| Lock | Reservation intent on a seat — Inventory/Sales boundary |
| Booking | Contract between user and operator for one or more seats — Sales context |
| PNR | Human-readable booking reference |
| Saga | Coordinated multi-context workflow |
| Payment Intent | Money-collection record before capture — Payments context |
| Ledger entry | Immutable money-state record — Wallet context |
| Refund | Reverse money movement — Payments + Wallet |
| Operator | Bus company — Supply context |
| Boarding/Dropping point | Physical pickup/drop location — Supply context |

## 2. Tactical Design Within Booking

### 2.1 Aggregates

- **Booking** — aggregate root.
  - Children: `Passenger`, `Seat` (value object reference), `BookingPaymentSummary`.
  - Invariants:
    - `total_amount > 0`
    - At most one transition per command via optimistic version.
    - Cannot CANCEL a CONFIRMED booking past T-2h without override.

### 2.2 Entities

- `Booking` (id, state, version)
- `Passenger` (within Booking)
- `Saga` (state machine, owned by orchestrator)

### 2.3 Value Objects

- `Money` (amount + currency)
- `JourneyWindow` (departure_ts, arrival_ts)
- `SeatRef` (trip_id, seat_no)
- `ContactInfo` (email, phone — both encrypted)
- `PNR` (8-char base32)

### 2.4 Domain Events (in-context)

- `BookingCreated`
- `SeatsLocked`
- `PaymentRequested`
- `PaymentSucceeded`
- `BookingConfirmed`
- `BookingExpired`
- `BookingCancelled`
- `RefundIssued`

These are produced by the aggregate, then propagated to Kafka via outbox.

### 2.5 Repository

```go
type BookingRepo interface {
    Get(ctx, id) (*Booking, error)
    Save(ctx, *Booking) error                  // appends outbox events atomically
    SaveAndPublish(ctx, *Booking, []DomainEvent) error
}
```

### 2.6 Domain Services

- `CancellationPolicyService` — computes refund split based on `now - departure_ts`.
- `PriceCalculator` — gets a quote from pricing-svc, caches in DB for 15m.
- `FraudCheck` — uses recommendation-svc.

### 2.7 Application Layer (use cases)

```go
type InitiateBookingCmd struct {
    UserID         UserID
    TripID         TripID
    SeatNos        []SeatNo
    Passengers     []Passenger
    Contact        ContactInfo
    IdempotencyKey string
}

func (h *BookingHandler) Initiate(ctx, cmd) (*Booking, error) {
    if existing := h.idem.Lookup(ctx, cmd.IdempotencyKey); existing != nil {
        return existing, nil
    }
    quote, err := h.pricing.Quote(ctx, cmd.TripID, cmd.SeatNos, cmd.UserID)
    if err != nil { return nil, err }
    lockToken, err := h.seats.Lock(ctx, cmd.TripID, cmd.SeatNos, cmd.UserID, ttl)
    if err != nil { return nil, mapLockError(err) }
    b := domain.NewBooking(cmd, quote, lockToken, h.clock.Now())
    if err := h.repo.SaveAndPublish(ctx, b, b.PullEvents()); err != nil {
        _ = h.seats.Release(ctx, lockToken)
        return nil, err
    }
    h.idem.Store(ctx, cmd.IdempotencyKey, b)
    return b, nil
}
```

## 3. Anti-Corruption Layers (ACL)

Each context that consumes outside events translates them into local vocabulary at the boundary:

- `search-svc` has `adapters/event_translator.go` mapping `trip.published` Proto → its own `TripIndexDoc`.
- `recommendation-svc` maps `booking.confirmed` → its feature schema.
- We never expose internal storage shapes to other contexts.

## 4. Anti-Patterns Avoided

- Anaemic domain model: avoid pure DTOs in `domain/`; behaviour belongs with the entity.
- Big ball of mud: services strictly own their schemas; no shared DB.
- "God" service: booking orchestrates but does not own inventory or money state.

## 5. Aggregate Sizing Heuristics

- Aggregate is the **consistency boundary**: one transaction touches one aggregate.
- Cross-aggregate consistency is eventual via events.
- We keep aggregates small enough to fit in memory cleanly; e.g. a Booking carries ≤6 seats, ≤6 passengers — fine.

## 6. Event Versioning

- Each event has `schema_version`.
- Adding optional fields is backward-compat (no version bump).
- Removing fields or changing semantics → new event type or `eventv2` topic with parallel run.
- Consumers expected to ignore unknown fields.

## 7. Ports & Adapters (Hexagonal)

```
[REST/gRPC handlers]  ─┐
[Kafka consumers]      ├──> [Application use-cases] ──> [Domain]
[Cron / Saga runner]   ─┘                              ^
                                                       │
                                       [Repositories impl pg/cassandra]
                                       [Outbox impl pg]
                                       [Clients to other svcs gRPC]
```

Test strategy:
- Domain tests: pure Go, no IO.
- Application tests: ports mocked.
- Adapter tests: integration with real infra (testcontainers).

## 8. Saga in Domain Terms

Saga lives at the **application** layer, not domain — saga steps invoke aggregates and external services. State is persisted in `booking_saga` table. The aggregate itself doesn't know about Kafka or HTTP.

## 9. CQRS Boundaries

| Domain | Write model | Read model |
|---|---|---|
| Booking | PG aggregate | `bookings_by_user` Cassandra, plus user-svc denormalisation |
| Inventory | Cassandra trip_seats | Aerospike seat_map |
| Reviews | PG | ES |
| Trips | Cassandra | ES |

Reads never lock writes. Read models can be rebuilt from event log (replay-able).

## 10. Event Sourcing — Where & Why Not Everywhere

We use event sourcing in `wallet-svc` (ledger is naturally insert-only) and avoid it elsewhere because:
- Cognitive overhead high.
- Querying current state requires projections.
- Migration cost not justified for booking domain.

Where we still benefit: full audit (via outbox + audit topic), replay-ability (Kafka), and CDC.

## 11. Ubiquitous Language Discipline

- Glossary maintained in `docs/glossary.md`, reviewed at sprint planning.
- Names in code mirror language (Booking, Lock, Seat) — not "row", "record".
- PR review checks for accidental synonyms (e.g. `reservation` vs `booking`).

## 12. Strategic vs Tactical Trade-offs

Strategic boundaries (service split) are expensive to change → we err on the side of slightly bigger contexts unless coupling truly hurts. Tactical refactors (entity/value objects) are cheap → we encourage frequent improvement.

## 13. Sample Aggregate Source Sketch

```go
package booking

type State string
const (
    Initiated      State = "INITIATED"
    SeatsLocked    State = "SEATS_LOCKED"
    PaymentPending State = "PAYMENT_PENDING"
    Confirmed      State = "CONFIRMED"
    Cancelled      State = "CANCELLED"
    Expired        State = "EXPIRED"
    Failed         State = "FAILED"
)

type Booking struct {
    id         ID
    userID     UserID
    tripID     TripID
    seats      []SeatNo
    passengers []Passenger
    state      State
    pnr        PNR
    total      Money
    version    int
    events     []DomainEvent
    expiresAt  time.Time
}

func (b *Booking) Confirm(paymentID PaymentID, now time.Time) error {
    if b.state != PaymentPending { return ErrInvalidTransition }
    b.state = Confirmed
    b.version++
    b.events = append(b.events, BookingConfirmed{ID: b.id, At: now, PaymentID: paymentID})
    return nil
}

func (b *Booking) PullEvents() []DomainEvent {
    e := b.events; b.events = nil; return e
}
```

The aggregate is pure; persistence and event publishing happen in the repository's transactional save.
