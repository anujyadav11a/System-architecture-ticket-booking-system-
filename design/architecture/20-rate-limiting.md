# 20 — Rate Limiting

## 1. Why & Where

Rate limiting is layered:

| Layer | Tech | Goal |
|---|---|---|
| Edge (CloudFront + WAF) | AWS WAF rate-based rule | crude per-IP DDoS shield (5K req / 5m per IP) |
| API Gateway (Kong) | rate-limiting-advanced plugin | per-IP and per-user tier limits |
| Service-level | in-service token bucket / Redis | fine-grained per-endpoint quotas |
| DB-level | pgbouncer + connection caps | prevent runaway queries from saturating writers |
| Kafka-level | quotas per producer principal | prevent runaway publishers |

## 2. Algorithms Used

| Algorithm | Used where |
|---|---|
| Token Bucket | most APIs (smooth bursty traffic) |
| Sliding Window Log | OTP send (strict, no burst) |
| Leaky Bucket | webhook ingestion (smooth) |
| Concurrency Limit | seat lock (cap on in-flight per user) |
| Adaptive (Netflix concurrency limits) | inventory + payment under load |

## 3. Token Bucket — Redis Lua

```lua
-- KEYS: ratelimit:{scope}:{id}
-- ARGV: capacity, refill_rate_per_sec, requested_tokens, now_ts
local k = KEYS[1]
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local req = tonumber(ARGV[3])
local now = tonumber(ARGV[4])

local data = redis.call('HMGET', k, 't','ts')
local tokens = tonumber(data[1]) or cap
local ts = tonumber(data[2]) or now

local delta = math.max(0, now - ts)
tokens = math.min(cap, tokens + delta * rate)

local allowed = 0
if tokens >= req then
    tokens = tokens - req
    allowed = 1
end

redis.call('HMSET', k, 't', tokens, 'ts', now)
redis.call('EXPIRE', k, 600)
return {allowed, tokens}
```

Latency: single Redis round-trip, sub-ms.

## 4. Quotas

| Endpoint | Anonymous | Authenticated user | Authenticated VIP/Operator |
|---|---|---|---|
| `GET /v1/search` | 30 rps / IP | 60 rps | 200 rps |
| `GET /v1/autocomplete` | 100 rps / IP | 200 rps | 500 rps |
| `POST /v1/bookings/initiate` | n/a (auth req) | 5 / min | 20 / min |
| `POST /v1/payments/intents` | n/a | 5 / min | 20 / min |
| `POST /v1/auth/otp/send` | 2 / min / IP+phone | n/a | n/a |
| `POST /v1/reviews` | n/a | 3 / day | 10 / day |

Plus aggregate cap per user across all endpoints: 10K req/hour.

## 5. Identifiers

We hash the identifier with a salt to avoid leaking PII via metric labels:
- `user:{sha256(user_id)[:16]}`
- `ip:{ip}`
- `did:{device_id}`
- `partner:{partner_id}`

Composite keys when needed (e.g. `otp:{phone_hash}:{ip}`).

## 6. Response Contract

429 responses include:
```http
HTTP/1.1 429 Too Many Requests
Retry-After: 12
X-RateLimit-Limit: 60
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1715688600
Content-Type: application/json

{"error":"rate_limited","message":"Try again in 12s","correlation_id":"..."}
```

## 7. Bot & Abuse Patterns

Heuristic add-ons:
- High RPS + no `Authorization` + no `User-Agent` → CAPTCHA challenge.
- Many 401s in window → temporary IP ban (Kong dynamic block list).
- High autocomplete RPS with no follow-up clicks → suspected scraper; throttle hard.

## 8. Adaptive Throttling

Service-level: each Go service runs a `gobreaker` + concurrency limiter (`netflix/concurrency-limits` port). The limiter adjusts based on latency p99 (Vegas algorithm). If downstream slows, we admit fewer requests rather than queue and OOM.

## 9. Backpressure

If a service exceeds its concurrency limit, it responds 429 with `Retry-After`. Upstream gateway honours the signal; clients (mobile SDK) implement exponential backoff with jitter.

## 10. Kafka Quotas

MSK supports producer/consumer quotas per principal:
- `producer_byte_rate`: cap producers at e.g. 50 MB/s/principal.
- `consumer_byte_rate`: 100 MB/s.

Prevents one misbehaving service from monopolising broker bandwidth.

## 11. Operator Partner Quotas

Partner API (operator portal API) uses **per-API-key plans**:
- Free: 60 req/min.
- Standard: 600 req/min.
- Premium: 6000 req/min.

Enforced via Kong `key-auth` + `rate-limiting-advanced` on partner-gateway instance.

## 12. Per-Resource Rate Limit (hot trip protection)

For very hot trips (Diwali eve Bangalore↔Hyderabad), seat-svc applies a per-trip rate limiter:
```
trip_attempts:{trip_id}:{date} → 200 rps
```

Over-quota seat lock attempts get a 429 + suggestion of similar trips. This is essential to keep latency stable on hot routes.

## 13. Observability

Metrics emitted from both gateway and services:
- `ratelimit_check_total{scope,allowed=true|false}`
- `ratelimit_remaining_tokens{scope}` (gauge)
- `ratelimit_429_total{endpoint}`
- `ratelimit_redis_latency_seconds`

Alert if 429 share for a route > 5% for 5m sustained (could be a bug in client or a legit attack).

## 14. Testing

- Load tests include high-RPS scenarios; verify 429s emitted and that downstream stays healthy.
- Chaos: simulate Redis down → service fails-open (log + carry on) within bounded duration.

## 15. Fail-Open vs Fail-Close

- Anonymous endpoints: **fail-open** if rate-limit infra down (better availability).
- Money-touching endpoints: **fail-close** (return 503) — better to reject than allow abuse.

## 16. Pricing / Quote Endpoint Carve-out

Pricing quotes are read-heavy from the user but consume DB CPU; we apply a stricter token bucket (10/min/user) and aggressively cache results.

## 17. Edge Case — Mobile App Burst After Reconnect

Apps reconnect after network blip and may re-issue queries. We use **jitter on backoff** in the SDK and short-term lenient bucket at gateway (`burst=2x` for 30s after first 429).
