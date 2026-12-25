# 19 — API Gateway

## 1. Why a Gateway?

| Concern | Solved by Gateway |
|---|---|
| TLS termination | yes |
| Authentication | JWT validate at edge |
| Rate limiting | per-IP / per-user / per-endpoint |
| Request size + body validation | yes |
| Routing + versioning | yes |
| Canary traffic shifting | yes (Istio integration) |
| Observability | uniform RED metrics + traces |
| Caching of public GETs | yes |
| Security headers | CSP, HSTS, etc. |

## 2. Choice

We selected **Kong (DB-less, declarative)** for the edge gateway and **Envoy via Istio** for east-west.

Why Kong:
- Mature plugin ecosystem (rate-limit, JWT, OIDC, request-transformer).
- Declarative config (`kong.yaml`) versioned in GitOps.
- Performant (nginx + LuaJIT).
- We avoid the operational pain of Kong Enterprise/DB; DB-less mode pulls config from a CRD-friendly Helm chart.

Alternatives considered:
- AWS API Gateway — too limiting for plugins, expensive at our scale.
- Tyk — fine but smaller community.
- Envoy with custom filters — viable; Kong is faster to ship.

## 3. Topology

```
Internet → CloudFront → WAF → NLB (region) → ALB → Kong Pods (Edge namespace) → Istio Mesh → Services
```

Kong runs as a Deployment behind ALB target group; HPA on CPU + RPS.

## 4. Route Definition (`kong.yaml`)

```yaml
_format_version: "3.0"
services:
  - name: search-svc
    url: http://search-svc.edge.svc.cluster.local:8080
    routes:
      - name: search-public
        paths: ["/v1/search", "/v1/autocomplete"]
        methods: [GET]
    plugins:
      - name: rate-limiting-advanced
        config: { limit: [100, 6000], window_size: [1, 60], identifier: "consumer" }
      - name: response-transformer
        config: { add: { headers: ["X-Content-Type-Options:nosniff"] }}
      - name: prometheus
  - name: booking-svc
    url: http://booking-svc.core.svc.cluster.local:8080
    routes:
      - name: booking-protected
        paths: ["/v1/bookings"]
        methods: [POST, GET, DELETE]
    plugins:
      - name: jwt
        config: { key_claim_name: kid, claims_to_verify: [exp] }
      - name: rate-limiting-advanced
        config: { limit: [5, 60], window_size: [1, 60], identifier: "consumer" }
      - name: request-size-limiting
        config: { allowed_payload_size: 1024 }   # KB
```

## 5. Authentication at the Gateway

- JWT plugin validates signature via JWKS cache (1h).
- Anonymous routes (search, autocomplete) marked explicitly.
- Service-to-service traffic from internal mesh skips JWT (handled by mTLS + Istio AuthorizationPolicy).

Refresh-token endpoint goes to auth-svc; gateway does not handle refresh logic itself.

## 6. Rate Limiting

Two tiers:
- **Anonymous**: 100 req/sec per IP, 6000 req/min.
- **Authenticated**: bucket per `user_id` — booking initiate capped at 5/min, generic read 60/sec.

Storage: shared Redis (`redis-rate-limit` cluster) for cluster-wide counts.

See `20-rate-limiting.md` for details.

## 7. Caching

Kong's response-cache plugin caches `GET /v1/search` and `GET /v1/autocomplete` keyed by canonicalised querystring with 30s TTL. Bypasses for authenticated personalised endpoints.

## 8. Routing & Versioning

Path-prefixed: `/v1/...`. Deprecation policy:
- Announce 90d before removal.
- Add `Sunset` and `Deprecation` response headers.
- Final shutdown coordinated with mobile-app release cadence.

`/v2/...` runs in parallel; Kong upstream selection by `Host`/`Path` based on canary plugin.

## 9. Header Discipline

Required on requests:
- `x-request-id` — assigned by gateway if missing (ULID); propagated downstream.
- `traceparent` — W3C trace context.
- `idempotency-key` — required on POST mutating endpoints.

Required on responses:
- `x-request-id`
- Standard security headers (HSTS, X-Content-Type-Options, X-Frame-Options).

## 10. Observability

- Kong's Prometheus plugin exposes per-route RED metrics.
- Each request emits a span; trace propagated via OTel collector.
- Access logs to Loki via OTel collector sidecar.

## 11. Failure Behaviour

- Upstream 5xx returned with `Retry-After` if known recoverable.
- Circuit breaker plugin opens after 5% errors in 30s; sends 503 with friendly JSON.
- Rate-limit responses include `Retry-After` seconds.
- Outage page for full upstream failure: static HTML served from CDN cache as last-resort.

## 12. mTLS to Upstream (where needed)

Edge-to-payment communication uses mTLS; cert mounted from Vault. Payments services accept only Kong identity.

## 13. Admin API

- Disabled on public ALB.
- Internal admin LB protected by AWS IAM auth + corporate VPN.

## 14. Plugin Inventory

| Plugin | Purpose |
|---|---|
| `jwt` | token validation |
| `rate-limiting-advanced` | tiered rate limits |
| `request-transformer` | normalize headers |
| `response-transformer` | inject security headers |
| `prometheus` | metrics |
| `correlation-id` | request id |
| `request-size-limiting` | body size |
| `proxy-cache` | response cache |
| `ip-restriction` | restrict admin paths |
| `bot-detection` | basic UA filtering |
| `oauth2` | for partner APIs |

## 15. Capacity

- 12 Kong pods per region (autoscaled to 60).
- ~30K RPS per pod (warm).
- Memory: 1–2 GB per pod (LuaJIT + cache).
- TLS terminated at ALB to offload CPU.

## 16. Multi-Tenant Considerations

Operator partner APIs route through a separate Kong instance (`partner-gw`) with stricter rate limits, mTLS-required, IP allow-list per partner. Quotas tracked per partner-id; over-quota = 429.

## 17. East-West (Internal) Gateway — Envoy/Istio

Istio AuthorizationPolicy + VirtualServices:
- `mtls strict` between all pods.
- VirtualService per service for retry, timeout, canary weights.
- DestinationRule for connection pool, circuit breaker.
- Telemetry v2 emits RED metrics natively.

Example:
```yaml
apiVersion: networking.istio.io/v1
kind: VirtualService
metadata: { name: booking-svc }
spec:
  hosts: [booking-svc]
  http:
    - route:
        - destination: { host: booking-svc, subset: stable }
          weight: 90
        - destination: { host: booking-svc, subset: canary }
          weight: 10
      retries: { attempts: 2, perTryTimeout: 1s, retryOn: 5xx,reset }
      timeout: 5s
```

## 18. Future

- gRPC-Web at gateway for web SPA without a separate proxy.
- GraphQL Federation router (Apollo Router) for BFFs.
- WASM-based custom auth filters at Envoy for niche needs.
