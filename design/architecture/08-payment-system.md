# 08 — Payment System

## 1. Architectural Tenets

1. **Idempotency everywhere** — same key, same outcome, every retry.
2. **Money is double-entry** — every cent has an offsetting entry; balances are derived, never primary.
3. **Webhooks are authoritative** — never trust client callback; reconcile via PSP webhook + nightly recon job.
4. **Multi-PSP routing** — Razorpay primary, Cashfree secondary, Stripe for international cards.
5. **PCI scope minimisation** — we never see PAN; PSP-hosted UI only; we store only tokenised refs.
6. **Fail closed** — if reconciliation says "booking confirmed without payment", we refund the user but keep the audit trail.

## 2. High-Level Flow

```mermaid
flowchart LR
    U[User] --> BK[booking-svc]
    BK --> PY[payment-svc: create intent]
    PY -->|gRPC| PSP[PSP Gateway adapter]
    PSP --> RP[Razorpay]
    PSP --> CF[Cashfree]
    PSP --> ST[Stripe]
    U -->|3DS| RP & CF & ST
    RP -->|webhook| PW[webhook-receiver]
    CF -->|webhook| PW
    ST -->|webhook| PW
    PW --> PY
    PY --> K[(Kafka: payment.success)]
    K --> BK
    PY --> LG[ledger-writer]
    LG --> WAL[(wallet-svc ledger)]
```

## 3. Payment Intent Lifecycle

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> PROCESSING: user redirected to PSP
    PROCESSING --> AUTHORIZED: 3DS challenge OK
    AUTHORIZED --> CAPTURED: auto/manual capture
    PROCESSING --> FAILED: bank decline
    CREATED --> EXPIRED: TTL 15m no activity
    CAPTURED --> REFUND_PARTIAL: partial refund
    CAPTURED --> REFUNDED: full refund
    REFUND_PARTIAL --> REFUNDED
```

For UPI in India we use one-step capture (no auth/capture split). For cards we auto-capture (booking is finalized at success). Manual capture is used only for "hold-and-confirm" admin flows.

## 4. APIs

### REST

```
POST /v1/payments/intents              {booking_id, amount, currency, method}
POST /v1/payments/intents/{id}/verify  {provider, signature, gateway_ref}
GET  /v1/payments/{payment_id}
POST /v1/payments/{payment_id}/refunds {amount, reason, idempotency_key}
```

### gRPC

```protobuf
service Payment {
  rpc CreateIntent(CreateIntentReq) returns (Intent);
  rpc GetPayment(GetPaymentReq) returns (Payment);
  rpc RefundPayment(RefundReq) returns (Refund);
  rpc HandleProviderWebhook(WebhookReq) returns (Ack);  // internal use only
}
```

Idempotency keys are mandatory on `CreateIntent` and `RefundPayment`.

## 5. Idempotency Implementation

```sql
CREATE TABLE idempotency_keys (
    user_id        UUID,
    key            TEXT,
    request_hash   TEXT NOT NULL,           -- SHA256 of canonicalised request
    response_body  JSONB NOT NULL,
    status_code    INT NOT NULL,
    expires_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (user_id, key)
);
```

Behaviour:
- First call → process and store response.
- Same key + same request hash → replay stored response.
- Same key + different request hash → 422 `IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_BODY`.

We also push the key to Redis (`idem:pay:{user_id}:{key}`) for fast pre-check, with PG as the durable backup.

## 6. PSP Adapter Pattern

```go
type Provider interface {
    Name() string
    CreateOrder(ctx, amount, currency, metadata) (*Order, error)
    VerifyWebhook(headers, body) (*Event, error)
    CapturePayment(ctx, paymentID) error
    Refund(ctx, paymentID, amount, idemKey) (*Refund, error)
}

type Router struct {
    primary, secondary Provider
    cb                 map[string]*circuitbreaker.Breaker
}
```

Routing rules:
- INR card / UPI → Razorpay (primary). If circuit open → Cashfree.
- INR netbanking → Cashfree (better success rate empirically).
- USD/EUR card → Stripe.
- Per-method success-rate metrics drive automatic primary/secondary swap (10m rolling, 95% confidence interval).

## 7. Webhook Security & Processing

Every PSP webhook arrives at `webhook-receiver` (separate small service, only HTTP):

1. Verify HMAC signature using shared secret from AWS Secrets Manager.
2. Store raw body in S3 (audit) within 50ms.
3. Insert into `webhook_inbox` table (dedup by `(psp, psp_event_id)` UNIQUE).
4. Acknowledge with 200 OK.
5. Background worker pulls from `webhook_inbox` → calls payment-svc `HandleProviderWebhook` → publishes `payment.success/failed` event.

We accept duplicate webhooks; dedup handles it.

## 8. Double-Entry Ledger

Every payment/refund/cashback writes paired entries:

```
Payment success ₹2500 from card to booking T123:
  user_cash_in   D ₹2500   ref=payment_intent
  redbus_revenue C ₹2500   ref=payment_intent

Refund ₹500 to wallet for cancellation:
  redbus_revenue D ₹500
  user_wallet    C ₹500    ref=refund_id

Wallet redemption ₹300 on a new booking:
  user_wallet    D ₹300
  redbus_revenue C ₹300    ref=booking_id
```

Invariant: `SUM(D) - SUM(C) = 0` per `txn_id`. Enforced via:
- DB CHECK constraint and trigger.
- Daily reconciliation job in `analytics-svc` proves the invariant for the prior day; alerts if breach.

## 9. Reconciliation

Three reconciliations run nightly:

1. **PSP recon** — PSP settlement file (S3) ↔ our `payment_intents` table. Drift > 0.01% pages finance.
2. **Booking ↔ Payment** — every CONFIRMED booking must have an `intent.state=CAPTURED`. Discrepancies → auto-refund or manual review.
3. **Ledger consistency** — sum of debits = sum of credits per account; balance derived equals materialised `wallet_balances`.

Job written in Flink with PG sink for diffs.

## 10. Refunds

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant CS as customer-svc
    participant B as booking-svc
    participant P as payment-svc
    participant PSP as PSP
    participant W as wallet-svc

    U->>CS: request cancel
    CS->>B: CancelBooking
    B->>P: RefundPayment (amount per policy)
    P->>PSP: refund API (idempotency-key)
    PSP-->>P: refund queued (T+3 business days for card)
    P->>W: optionally credit wallet immediately for instant refund tier
    PSP-->>P: webhook refund_completed
    P->>U: SMS+email "Refund processed"
```

Modes:
- **Source-of-payment refund** (default) — back to card/UPI.
- **Instant wallet refund** — user opts in, gets money in seconds; we eat the timing-cost.
- **Partial refund** — for partial-cancel of multi-seat bookings.

## 11. Fraud Prevention

| Signal | Action |
|---|---|
| Velocity (> 10 bookings / 5m) | Step-up auth (OTP) |
| Device fingerprint mismatch + new card | 3DS forced |
| BIN mismatch (international card on India route) | Manual review |
| Card BIN in blacklist | Decline |
| Mule patterns (refund-to-wallet → withdraw) | Wallet redemption frozen, escalate to compliance |
| Velocity scoring | ML model in recommendation-svc returns risk score; payment-svc forces 3DS if > 0.7 |

## 12. PCI DSS Scope

- We never touch PAN, CVV, expiry — those go directly to the PSP iframe/SDK.
- We store: `psp_intent_id`, `last4`, `brand`, tokenised reference.
- Network segmentation: PCI services in a separate VPC subnet, no egress to the internet except PSP endpoints, allowlist via NAT.
- Annual ASV scans, quarterly internal vuln scans, PCI-DSS Level 1 audit (>6M transactions/yr).

## 13. Settlement & Operator Payouts

`operator-svc` runs T+2 settlement: bookings completed → minus commission → batched ACH file to operator bank via Razorpay X.

Settlement audit log captured in S3 with WORM (Glacier vault lock) for 7 years (regulatory).

## 14. Failure Scenarios

| Scenario | Mitigation |
|---|---|
| PSP down | Circuit-breaker → secondary PSP; user retries automatically through router |
| Webhook delayed > 10m | Background polling job: payment-svc calls PSP "fetch payment status" every 30s for `PROCESSING` intents older than 2m |
| Webhook never arrives | Daily recon catches it; auto-refund if past TTL with no booking confirmation |
| Duplicate webhook | UNIQUE on `(psp, psp_event_id)` |
| Booking succeeded but payment failed (bug) | Cron compares states; raises P0 |
| Payment captured but booking expired | Auto-refund (most common edge case during 3DS) |

## 15. Observability

Metrics:
- `payment_intent_created_total{psp,method}`
- `payment_success_rate{psp,method}` (rolling 5m)
- `payment_latency_seconds{psp,phase}` p50/p99
- `refund_pending_count`
- `webhook_received_total{psp,type}`
- `recon_drift_amount_inr` (gauge, alerted)

Tracing: every payment is a single trace span tree from API gateway → payment-svc → PSP HTTP → webhook → confirm.

## 16. Why Not Build Our Own Payment Rails?

- RBI licensing burden (PA/PG) — multi-quarter, costly, not core to our differentiation.
- We *do* own the ledger and reconciliation, which is what gives us control over money correctness.
- Multi-PSP integration is our moat: 1-2% conversion uplift via auto-routing.

## 17. Disaster Recovery

- Payment data is cross-region replicated.
- DR runbook: failover Aurora to ap-southeast-1, redirect webhook endpoints (Route53), reconfigure PSP webhook URL (we keep a secondary URL pre-registered with PSP for instant cutover).
- RPO ≤ 1 minute, RTO ≤ 15 minutes (tested quarterly).
