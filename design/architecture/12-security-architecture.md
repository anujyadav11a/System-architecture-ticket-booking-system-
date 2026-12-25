# 12 — Security Architecture

## 1. Security Pillars

1. **Zero trust** — every request authenticated and authorised at every hop.
2. **Defense in depth** — WAF, rate-limit, auth, RBAC, mTLS, secrets, encryption, audit.
3. **Least privilege** — IAM/service-account per pod, fine-grained.
4. **Secure by default** — TLS everywhere, deny-all on new resources, opt-in for exposure.
5. **Auditability** — every privileged action recorded and immutable.

## 2. Edge Defenses

| Layer | Tech | What it does |
|---|---|---|
| DNS | Route53 + DNSSEC | DNS hijack protection |
| Anti-DDoS | AWS Shield Advanced | L3/L4 DDoS mitigation |
| WAF | AWS WAF + custom rules | L7 — SQLi, XSS, common bot UAs |
| Bot detection | Cloudflare Bot Mgmt (turnstile fallback) | scraper deflection |
| CDN | CloudFront / Fastly | edge caching + origin protection |
| L7 routing | Kong / Envoy | API gateway, JWT validation, mTLS to upstream |

## 3. Identity

### 3.1 Authentication

- Phone-OTP (primary in India)
- Email + password (with PEPP from BCRYPT-12; will migrate to Argon2id)
- OAuth (Google, Apple) for SaaS users
- SSO via Okta SAML for internal admin

### 3.2 Tokens

- **Access JWT**: 15-minute TTL, RS256 signed, claims = `sub`, `iat`, `exp`, `aud`, `scope`, `did` (device id).
- **Refresh token**: opaque, 30-day rolling, stored hashed in `auth_db.refresh_tokens`.
- **JWKS** rotated weekly; key id (`kid`) in header; services cache JWKS for 1h.

### 3.3 Token Revocation

- Logout adds JTI to Redis denylist `auth:denylist:{jti}` until natural expiry.
- Compromise → bulk revoke by `user_id` (insert tombstone with `revoked_after_iat`).

## 4. Authorization

### 4.1 RBAC (coarse)

Roles: `user`, `operator_staff`, `operator_admin`, `customer_support_agent`, `cs_manager`, `finance_recon`, `engineer_oncall`, `super_admin`.

### 4.2 ABAC (fine)

Decisions evaluated in **OPA** sidecar:

```rego
package authz
default allow = false
allow { input.user.role == "operator_admin"; input.resource.operator_id == input.user.operator_id }
allow { input.user.role == "cs_manager"; input.action == "booking.cancel"; input.resource.amount <= 25000 }
```

OPA bundle pushed via Argo CD; decisions cached 60s per (user, resource type).

### 4.3 Scopes on JWT

Endpoints declare required scope (`booking:write`, `wallet:read`); API gateway rejects if absent.

## 5. mTLS Service-to-Service

- Istio service mesh; every pod has a sidecar.
- Cert issued by internal CA (cert-manager + AWS Private CA), rotated every 24h.
- AuthorizationPolicy CRDs enforce which services can call which.
- Plain HTTP rejected (denial outside mesh).

## 6. API Security

| Concern | Control |
|---|---|
| Authentication | JWT (or mTLS for internal) |
| Replay attack | `Idempotency-Key` + `Date` header within 5m window |
| Input validation | OpenAPI/protobuf schema + handcrafted validators |
| SQL injection | sqlc-generated parametrised queries; no string-interp SQL ever |
| XSS | API responses are JSON-only; if rendered HTML in support tool, sanitised via `bluemonday` |
| CSRF | SameSite=lax cookies + tokens; API uses bearer tokens, immune |
| Mass-assignment | DTOs explicitly white-list fields |
| Open redirect | redirect allow-list in auth-svc |

## 7. Secrets Management

- **AWS Secrets Manager** for DB creds, API keys.
- **HashiCorp Vault** for high-sensitivity (PSP keys, KMS data keys) with PKI engine.
- **External Secrets Operator** in EKS syncs Vault → K8s Secrets (encrypted at rest).
- Rotation cadence: 30d for PSP, 7d for internal API keys, 24h for DB users (we use IAM auth on Aurora).

Secrets NEVER:
- In env vars displayed in pod spec (use mounted file).
- Hardcoded in repo (pre-commit hook + GitHub secret-scanning).
- In logs (logger redaction filters).

## 8. Data Protection

### 8.1 Encryption at Rest

- All EBS, S3, RDS, ES, DynamoDB encrypted via AWS KMS CMK.
- Application-level encryption for PII fields (phone, email, address) using envelope encryption — column-level CMK per region (data residency).

### 8.2 Encryption in Transit

- TLS 1.3 only externally. Internal mTLS.
- Kafka TLS + SASL_SCRAM + ACLs.

### 8.3 PII Lifecycle

- Hash-derived index columns for search (e.g. `phone_hash = SHA256(phone || salt)`).
- DPDP Act + GDPR delete: `user.deleted` event triggers tombstoning across all stores (90-day grace).
- Right to portability: monthly export pipeline produces signed JSON to user S3 bucket (presigned URL email).

## 9. Fraud Detection Pipeline

```mermaid
flowchart LR
    A[booking.created / payment.initiated] --> F[fraud-svc realtime scorer]
    F --> ML[XGBoost via Triton]
    F --> R{score > 0.7?}
    R -->|yes| BLK[block + 3DS step-up]
    R -->|no| OK[proceed]
    F --> CL[ClickHouse audit]
```

Features used: device fingerprint, BIN, IP geo, velocity, time-of-day, hash-of-history. Model retrained weekly via offline Spark job.

## 10. Bot & Abuse Protection

- Rate-limit per IP, per device, per user (per endpoint).
- Velocity rules: signup, booking, OTP request.
- CAPTCHA (hCaptcha) on suspicious traffic.
- Web SDK fingerprinting + headless-browser detection.

## 11. Audit Logging

Every privileged action (admin overrides, refund initiated, role grant, secret read) emits an immutable audit event to a separate Kafka topic `audit.events`, sunk to S3 with Object Lock (WORM). Tamper-evident via hash chaining (each event includes hash of prior).

## 12. Vulnerability Management

| Stage | Tooling |
|---|---|
| Dependency scan | Snyk + Dependabot |
| SAST | Semgrep + CodeQL on every PR |
| Container scan | Trivy in CI; admission controller blocks images with criticals |
| Secret scanning | GitHub Advanced Security + gitleaks pre-commit |
| DAST | OWASP ZAP nightly against staging |
| Penetration test | quarterly by external firm |
| Bug bounty | HackerOne, 30-day SLA |

## 13. Network Segmentation

EKS VPC layout:
- `public-subnets`: ALBs only.
- `private-app-subnets`: pods.
- `private-data-subnets`: DBs, MSK, ES.
- `pci-subnets`: payment-svc + wallet-svc, isolated by SG + NACL, egress allow-list to PSP only.

NAT gateways are tiered: only egress through approved routes. Outbound TLS proxy logs every external hostname.

## 14. Incident Response

- 24x7 on-call rotation, PagerDuty.
- SEV1 = security breach detected → bridge within 5m.
- Runbooks in Confluence; tabletop quarterly.
- Forensics: AWS CloudTrail + GuardDuty + VPC flow logs into S3 → Splunk/OpenSearch.

## 15. Compliance Coverage

| Reg | Scope | Where addressed |
|---|---|---|
| PCI-DSS L1 | Card data | sec scope minimisation, KMS, segregated subnets, ASV scans |
| DPDP Act (India) | PII | data residency, consent log, deletion SLA |
| GDPR | EU users | same data-subject rights pipeline |
| RBI guidelines | Payment data | tokenisation, settlement audit, KYC |
| ISO 27001 | Org-wide | annual audit |

## 16. Threats Modelled (STRIDE excerpt)

| Threat | Surface | Mitigation |
|---|---|---|
| Spoofing of user (token theft) | API | short TTL JWT + device binding via `did` claim, refresh-token rotation |
| Tampering of booking | API | server-side authority, never trust client price |
| Repudiation | money flows | append-only ledger, audit topic |
| Info disclosure | logs | redaction, structured logging w/ PII tags |
| Denial of service | edge | WAF + Shield + token bucket per user/IP |
| Elevation of privilege | admin tool | SSO + step-up MFA + OPA |

## 17. Anti-Abuse on Realtime

WebSocket abuse vectors:
- Connection flood → per-IP cap + global slow-start.
- Subscription explosion → max 50 active subscriptions per connection.
- Message flood → token-bucket per connection.

## 18. Crypto Choices

| Use | Algorithm |
|---|---|
| JWT signing | RS256 (2048-bit) — rotation friendly with kid |
| Webhook HMAC | SHA-256 with shared secret per PSP |
| Password hashing | bcrypt cost 12 today; Argon2id (m=64MB, t=3, p=2) for new accounts |
| Field encryption | AES-256-GCM via KMS envelope |
| TLS suites | TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384, TLS_CHACHA20_POLY1305_SHA256 only |
