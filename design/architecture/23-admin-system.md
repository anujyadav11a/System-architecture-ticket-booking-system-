# 23 — Admin System

## 1. Audiences

| Persona | Surface |
|---|---|
| Customer support agents | Web console — booking lookup, refund, cancel, comms |
| Operations / dispatch | Live trip board, no-show handling, breakdown handling |
| Finance / Recon | Reconciliation dashboard, refund-batch, settlement |
| Operator-portal (external) | Operator partners manage trips, view payouts, run promotions |
| Risk & Trust | Fraud queue, mass-blocking, KYC overrides |
| Marketing | Coupons, campaigns, segmentation |
| Engineering oncall | Feature flag console, traffic shifting, runbook execution |
| Compliance | Audit log search, data-request handling |

## 2. Architecture

```mermaid
flowchart LR
    OK[Okta SSO + MFA] --> SPA[Admin SPA - Next.js]
    SPA --> AGW[admin-gw - Kong + Envoy]
    AGW --> BFF[admin-bff - GraphQL]
    BFF --> Booking[booking-svc]
    BFF --> Payment[payment-svc]
    BFF --> Wallet[wallet-svc]
    BFF --> User[user-svc]
    BFF --> Operator[operator-svc]
    BFF --> Notif[notification-svc]
    BFF --> Analytics[analytics-svc]
    BFF --> Support[support-svc]
    BFF --> OPA[OPA decisions]
    BFF --> Audit[audit log producer]
```

## 3. BFF (admin-svc)

Single GraphQL endpoint federates the underlying gRPC services. Why GraphQL here:
- Internal tools often need ad-hoc compositions.
- Tight UI/BFF iteration loop without backend changes.
- Strongly typed schemas, generated TS client.

We use Apollo Router for federation; subgraphs are thin Go services that re-export business gRPC as GraphQL types.

## 4. Authentication & Authorization

- Okta SSO (SAML) for staff; MFA required.
- Operator users use email-password + OTP (separate identity than end-user phone OTP).
- Authorization via OPA — every resolver calls OPA with `{user, action, resource}`.
- Step-up MFA for destructive actions (refund > ₹50k, account merge, bulk export).
- Maker-checker required for high-impact actions:
  - Refund > ₹1L → second approver from `cs_manager`.
  - Operator settlement override → second approver from `finance`.
  - Mass coupon issuance → second approver from `marketing_lead`.

## 5. Audit

Every admin action emits to `audit.events` Kafka topic. Mandatory fields:
```json
{
  "actor_id": "okta_user@redbus.com",
  "actor_role": "cs_manager",
  "action": "refund.initiate",
  "resource_type": "booking",
  "resource_id": "b_xyz",
  "before": {...},
  "after": {...},
  "approval": { "checker_id": "...", "approved_at": "..." },
  "ip": "10.0.5.7",
  "user_agent": "...",
  "trace_id": "...",
  "ts": "2026-05-14T18:32:11Z"
}
```

Sinked to S3 Object Lock (WORM) for 7y.

## 6. Operator Portal

A dedicated surface (sub-domain `operator.redbus.com`) for partners. Multi-tenant:
- Operator ID context in every JWT.
- Row-level security in PG (`operator_id = current_setting('app.operator_id')::uuid`).
- Rate-limit per operator key.
- Self-service: trip schedule import, cancellation, payout history, performance dashboards.
- Webhook subscriptions for bookings/cancellations (their own back-office).

## 7. Customer Support Console

Common workflows:
- Search booking by PNR/phone/email.
- View booking timeline (saga states + events).
- Initiate cancellation/refund (within policy or step-up).
- Issue goodwill credit (wallet credit) — limited per agent.
- View user history (last 30 bookings, complaints, refunds).
- Notes (visible to other agents).
- Live chat handoff via support-svc.

KPIs visible: AHT (avg handle time), CSAT, first-contact resolution.

## 8. Finance Console

- Daily settlement preview per operator.
- Reconciliation drift table.
- Refund queue: bulk approve, retry failed refunds.
- Tax reports (GST), exports.
- Ledger explorer (find any debit/credit by reference).

## 9. Risk Console

- Live fraud queue (recommendation-svc score > 0.7).
- Manual approve / block user.
- Card / device blacklist.
- Sponsor IP allow/deny.
- Investigation timeline view (timeline reconstructed from `audit.events`).

## 10. Marketing Console

- Coupon CRUD with rule DSL (validity, geo, route, user-segment).
- Campaign launch via segmentation queries (analytics-svc) → notification-svc.
- A/B test config, lift dashboards.

## 11. Engineering Console

- Feature flags (LaunchDarkly UI embedded).
- Service health board (mirror of Grafana key SLOs).
- Kafka lag panel + replay tools (gated by approval).
- Saga inspector — find stuck booking sagas; force-step (audited).

## 12. Performance

- Admin BFF responses cached in Apollo Router for 30s on safe queries.
- Per-tenant rate limits on operator portal.
- Heavy reports streamed to S3 + presigned download to avoid blocking HTTP.

## 13. Tech Choices

- Frontend: Next.js (React 18), TanStack Query, Tailwind, Radix UI.
- Auth: Okta SSO + admin-svc session cookie (httpOnly, SameSite=strict).
- GraphQL codegen for typed TS hooks.
- Cypress for E2E on golden flows.

## 14. Security

- All admin traffic via corporate VPN or zero-trust gateway (Cloudflare Access).
- IP allow-list per environment.
- Session timeout 30 min idle; force re-auth.
- DLP scanning on outbound emails.

## 15. Observability

- Per-admin-action metric (count + duration).
- Audit lag SLO < 5s.
- Suspicious pattern alerts (e.g. one agent issuing 50 refunds in 10 min).

## 16. Failure Modes

| Failure | Effect | Mitigation |
|---|---|---|
| Okta down | No new logins | session cookies (4h) buffer in-flight |
| Backend GraphQL subgraph down | partial query failure | router returns partial data with errors; UI shows banner |
| Audit pipeline lag | admin actions still happen but trail delays | switch to local PG write-through for audit fallback |

## 17. Why Not Build on Top of Retool/Internal SaaS?

For small tools we did use Retool early. At scale, we needed:
- Tight RBAC + audit integration.
- Multi-tenant operator portal (Retool not great here).
- Performance/UX at parity with consumer app.
- Cost (10K internal seats infeasible).

We retain Retool for niche back-office utilities.
