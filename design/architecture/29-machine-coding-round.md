# 29 — Machine Coding Round Reference

This document gives you a **90-minute machine-coding-round design**: enough scope and depth to ship in an interview while being defensible as a real architecture.

## 1. Problem Statement (the kind interviewers ask)

> "Design a system for booking bus seats with seat selection. Multiple users may try to book the same seat at the same time. The system should prevent double booking and gracefully handle payment failures. Implement core flows and a clean object model. Focus on concurrency safety, idempotency, and code quality."

## 2. Scope to Pick (and Explicit Cuts)

In scope:
- Domain model: Bus, Trip, Seat, Booking, Payment.
- Seat-lock service with TTL.
- Booking lifecycle with state machine.
- Idempotent confirm.
- Concurrency-safe seat operations.
- In-process pub/sub for events (simulate Kafka).
- Unit tests on critical invariants.

Out of scope (call out explicitly):
- Auth/RBAC stubbed (`UserContext` passed in).
- Payment gateway is a fake interface.
- No DB — in-memory repositories.
- No HTTP server in the demo; a small CLI driver suffices.

Stating scope upfront earns trust.

## 3. Folder Layout (Go)

```
seatbook/
├── go.mod
├── cmd/seatbook/main.go        # demo driver
├── internal/
│   ├── domain/
│   │   ├── booking.go
│   │   ├── seat.go
│   │   ├── trip.go
│   │   └── errors.go
│   ├── app/
│   │   ├── booking_service.go
│   │   ├── seat_service.go
│   │   └── ports.go
│   ├── infra/
│   │   ├── memrepo/
│   │   │   ├── booking_repo.go
│   │   │   ├── seat_repo.go
│   │   │   └── outbox.go
│   │   ├── locks/
│   │   │   └── seat_lock_mgr.go
│   │   ├── clock/
│   │   │   └── clock.go
│   │   ├── ids/
│   │   │   └── ulid.go
│   │   └── eventbus/
│   │       └── bus.go
│   └── tests/
│       ├── booking_test.go
│       └── concurrency_test.go
```

## 4. Domain Model (sketch)

```go
package domain

type SeatStatus string
const (
    SeatAvailable SeatStatus = "AVAILABLE"
    SeatLocked    SeatStatus = "LOCKED"
    SeatBooked    SeatStatus = "BOOKED"
)

type Seat struct {
    TripID  string
    Number  string
    Status  SeatStatus
    LockTok string
    LockExp time.Time
    Booking string
    Ver     int64
}

type BookingState string
const (
    Initiated      BookingState = "INITIATED"
    SeatsLocked    BookingState = "SEATS_LOCKED"
    PaymentPending BookingState = "PAYMENT_PENDING"
    Confirmed      BookingState = "CONFIRMED"
    Cancelled      BookingState = "CANCELLED"
    Failed         BookingState = "FAILED"
)

type Booking struct {
    ID        string
    UserID    string
    TripID    string
    SeatNos   []string
    Amount    int64
    State     BookingState
    Token     string         // seat-lock token
    ExpiresAt time.Time
    Version   int64
    events    []DomainEvent  // pending events
}
```

Transitions are validated inside the aggregate:

```go
func (b *Booking) Confirm(now time.Time, paymentID string) error {
    if b.State != PaymentPending { return ErrInvalidState }
    b.State = Confirmed
    b.Version++
    b.events = append(b.events, BookingConfirmed{ID: b.ID, At: now, PaymentID: paymentID})
    return nil
}
```

## 5. SeatLockManager

```go
type SeatLockManager struct {
    mu    sync.Mutex                // single-shard lock; demo
    seats map[string]*lockEntry     // key = trip|date|seat
    clock clock.Clock
}

type lockEntry struct {
    token   string
    user    string
    expires time.Time
}

func (m *SeatLockManager) LockMany(trip, date string, seats []string, user, token string, ttl time.Duration) error {
    m.mu.Lock(); defer m.mu.Unlock()
    now := m.clock.Now()
    for _, s := range seats {
        k := key(trip,date,s)
        if e, ok := m.seats[k]; ok && e.expires.After(now) {
            return ErrSeatLocked
        }
    }
    exp := now.Add(ttl)
    for _, s := range seats {
        m.seats[key(trip,date,s)] = &lockEntry{token, user, exp}
    }
    return nil
}

func (m *SeatLockManager) Confirm(trip, date string, seats []string, token string) error {
    m.mu.Lock(); defer m.mu.Unlock()
    for _, s := range seats {
        e, ok := m.seats[key(trip,date,s)]
        if !ok || e.token != token { return ErrInvalidToken }
    }
    for _, s := range seats { delete(m.seats, key(trip,date,s)) }
    return nil
}

func (m *SeatLockManager) Release(trip, date string, seats []string, token string) {
    m.mu.Lock(); defer m.mu.Unlock()
    for _, s := range seats {
        e, ok := m.seats[key(trip,date,s)]
        if ok && e.token == token { delete(m.seats, key(trip,date,s)) }
    }
}
```

A janitor goroutine sweeps expired entries every second.

## 6. Booking Service (application)

```go
type BookingService struct {
    repo       BookingRepo
    locks      SeatLockManager
    pay        PaymentClient
    bus        EventBus
    clock      clock.Clock
    ids        IDGen
    idem       IdempotencyStore
    lockTTL    time.Duration
}

func (s *BookingService) Initiate(ctx, cmd InitiateCmd) (*Booking, error) {
    if existing, ok := s.idem.Get(cmd.IdempotencyKey); ok { return existing, nil }
    token := s.ids.UUID()
    if err := s.locks.LockMany(cmd.TripID, cmd.Date, cmd.SeatNos, cmd.UserID, token, s.lockTTL); err != nil {
        return nil, err
    }
    b := &Booking{
        ID:        s.ids.ULID(),
        UserID:    cmd.UserID,
        TripID:    cmd.TripID,
        SeatNos:   cmd.SeatNos,
        Amount:    cmd.Amount,
        State:     SeatsLocked,
        Token:     token,
        ExpiresAt: s.clock.Now().Add(s.lockTTL),
        Version:   1,
    }
    b.events = append(b.events, BookingCreated{ID: b.ID}, BookingSeatsLocked{ID: b.ID, Token: token})
    if err := s.repo.SaveAndPublish(ctx, b, b.PullEvents()); err != nil {
        s.locks.Release(cmd.TripID, cmd.Date, cmd.SeatNos, token)
        return nil, err
    }
    s.idem.Put(cmd.IdempotencyKey, b)
    return b, nil
}

func (s *BookingService) Confirm(ctx, cmd ConfirmCmd) error {
    b, err := s.repo.Get(ctx, cmd.BookingID)
    if err != nil { return err }
    if b.State == Confirmed { return nil }                 // idempotent
    if b.State != PaymentPending { return ErrInvalidState }
    if err := s.locks.Confirm(b.TripID, cmd.Date, b.SeatNos, b.Token); err != nil {
        // CAS fail: someone else won; auto-refund
        return s.failAndRefund(ctx, b, cmd.PaymentID, err)
    }
    if err := b.Confirm(s.clock.Now(), cmd.PaymentID); err != nil { return err }
    return s.repo.SaveAndPublish(ctx, b, b.PullEvents())
}
```

## 7. State Machine Test

```go
func TestBookingStateTransitions(t *testing.T) {
    b := newPaymentPending()
    require.NoError(t, b.Confirm(now, "p1"))
    require.Equal(t, Confirmed, b.State)
    err := b.Confirm(now, "p1")
    require.ErrorIs(t, err, ErrInvalidState)
}
```

## 8. Concurrency Test (the money test)

```go
func TestNoDoubleBooking(t *testing.T) {
    const N = 200
    svc := newService()
    var wg sync.WaitGroup
    var success int64
    for i := 0; i < N; i++ {
        wg.Add(1)
        go func(i int) {
            defer wg.Done()
            _, err := svc.Initiate(ctx, InitiateCmd{
                UserID: fmt.Sprint("u", i),
                TripID: "T1", Date: "2026-05-20", SeatNos: []string{"A1"},
                Amount: 500, IdempotencyKey: fmt.Sprintf("k-%d", i),
            })
            if err == nil { atomic.AddInt64(&success, 1) }
        }(i)
    }
    wg.Wait()
    require.EqualValues(t, 1, success, "only one user should win the lock")
}
```

## 9. Idempotency Test

```go
func TestInitiateIdempotent(t *testing.T) {
    cmd := InitiateCmd{UserID:"u1", TripID:"T1", Date:"2026-05-20", SeatNos:[]string{"B2"}, Amount:600, IdempotencyKey:"x"}
    b1, err := svc.Initiate(ctx, cmd); require.NoError(t, err)
    b2, err := svc.Initiate(ctx, cmd); require.NoError(t, err)
    require.Equal(t, b1.ID, b2.ID)
}
```

## 10. Payment Integration (fake)

```go
type PaymentClient interface {
    Charge(ctx, intentID, amount int64) (paymentID string, err error)
}

type FakePay struct{ failRate float64 }
func (p FakePay) Charge(ctx, id string, amt int64) (string, error) {
    if rand.Float64() < p.failRate { return "", ErrPaymentFailed }
    return "pay_" + id, nil
}
```

In the test driver:
```go
b, _ := svc.Initiate(...)
svc.PaymentPending(ctx, b.ID)
payID, err := pay.Charge(ctx, b.ID, b.Amount)
if err == nil { svc.Confirm(ctx, ConfirmCmd{BookingID: b.ID, PaymentID: payID}) } else { svc.Fail(...) }
```

## 11. Event Bus (in-process, fake Kafka)

```go
type EventBus struct {
    mu   sync.RWMutex
    subs map[string][]func(Event)
}
func (b *EventBus) Publish(topic string, e Event) {
    b.mu.RLock(); defer b.mu.RUnlock()
    for _, h := range b.subs[topic] { go h(e) }
}
```

Subscribers: notification logger, audit logger.

## 12. Error Taxonomy

```go
var (
    ErrSeatLocked     = errors.New("SEAT_LOCKED")
    ErrInvalidToken   = errors.New("INVALID_LOCK_TOKEN")
    ErrInvalidState   = errors.New("INVALID_STATE_TRANSITION")
    ErrPaymentFailed  = errors.New("PAYMENT_FAILED")
    ErrBookingExpired = errors.New("BOOKING_EXPIRED")
)
```

## 13. Talking Points (what makes you stand out)

- **Token-based locks** — no shared mutex held across IO; lock is a value, retried-safe.
- **Idempotency** — explicit, stored, replayed.
- **Aggregate publishes events** — outbox pattern in spirit.
- **TTL + janitor** — leaks bounded.
- **State machine** — invalid transitions impossible (tests prove it).
- **Race detector test** — `go test -race` catches data races.
- **Clock injected** — deterministic tests of TTL behaviour.

## 14. Stretch (if asked for "what would you add at real scale")

Talk to:
- Replace in-memory `SeatLockManager` with **Redis + Lua** (mention single-shard atomicity).
- Persist via **Postgres + Cassandra LWT** for last-line correctness.
- Replace `EventBus` with **Kafka + Outbox**.
- Add **saga orchestrator** for cross-service workflow.
- Add **HTTP/gRPC handlers**, **OpenAPI**, **idempotency-key header**.
- Add **distributed tracing** (OTel).

## 15. Pitfalls to Avoid In The Round

- Don't reach for a database too early — pick in-memory and call it out.
- Don't write a god service; keep `SeatLockManager` and `BookingService` separate.
- Don't forget the concurrency test — that's what they're really checking.
- Don't ignore TTL & cleanup — it's the most common follow-up question.
- Don't claim "exactly-once Kafka" — explain at-least-once + idempotent processing.

## 16. Time Budget (90 min)

- 10 min: clarify, scope, sketch
- 35 min: domain + seat lock + booking service
- 15 min: payment + event bus + idempotency
- 15 min: tests (state machine + concurrency)
- 10 min: walkthrough + "what would I add at scale"
- 5 min: buffer
