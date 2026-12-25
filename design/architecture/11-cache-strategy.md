# 11 — Cache Strategy

## 1. Defense in Depth

```
Client → CDN → API Gateway response cache → Service in-process LRU → Redis cluster → Aerospike (hot inventory) → DB
```

Each layer absorbs a slice of traffic; the deeper layer is the last word on freshness.

## 2. Cache Inventory

| Layer | Tech | What's cached | TTL | Invalidation |
|---|---|---|---|---|
| CDN | CloudFront + Fastly | static assets, autocomplete JSON, popular search results | 60s static, 30s API | path-purge via API on releases |
| API Gateway | Kong cache plugin | rare — only un-personalised GETs | 10–30s | none, short TTL |
| In-process LRU | `hashicorp/golang-lru/v2` | per-pod hot reads, decoded protobuf, route metadata | 1–5s | TTL only |
| Redis (warm) | Redis Cluster | sessions, OTPs, locks, idempotency, search-result cache, price quotes | seconds–24h | TTL + event-based |
| Aerospike (hot) | Aerospike Enterprise | live seat-map per (trip,date) | 10s (or until next event) | event-driven CAS |
| DB | PG/Cassandra | source of truth | n/a | n/a |

## 3. Patterns

### 3.1 Cache-aside (read-through)

```go
func GetTrip(ctx, id) (*Trip, error) {
    if v, ok := lru.Get(id); ok { return v.(*Trip), nil }
    if v, err := redis.Get(ctx, "trip:meta:"+id); err == nil && v != "" {
        t := decode(v); lru.Add(id, t); return t, nil
    }
    t, err := db.GetTrip(ctx, id)
    if err != nil { return nil, err }
    redis.SetEX(ctx, "trip:meta:"+id, encode(t), 300*time.Second)
    lru.Add(id, t)
    return t, nil
}
```

### 3.2 Write-through (for hot-inventory)

Inventory writes go to Cassandra + Aerospike inside the same handler; on Aerospike failure we don't fail the write — Aerospike falls back to lazy refresh from Cassandra.

### 3.3 Write-behind (deferred)

Used only for non-critical aggregates (page-view counters): write to Redis incrementer, drain to ClickHouse every 30s.

### 3.4 Refresh-ahead

For "top routes" we pre-emptively refresh the cache 80% into TTL, avoiding stampedes. Uses XFetch:

```go
func shouldRefresh(remainingTTL, beta, delta time.Duration) bool {
    return float64(remainingTTL) < float64(delta)*-math.Log(rand.Float64())*float64(beta)
}
```

## 4. Stampede Prevention

| Mechanism | Where |
|---|---|
| `singleflight.Group` per cache key in service | hot DB reads |
| Probabilistic early expiration | search results |
| Lock + recompute | rare expensive reports |
| Negative caching (`_not_found_`, TTL 5s) | autocomplete missing prefixes, prevents DB hammering |

## 5. Invalidation Strategy

Push-based via Kafka:
- `operator.updated` → invalidate `operator:meta:{id}`, `search:` keys matching operator.
- `price.snapshot.updated` → invalidate `price:quote:{trip}:*`.
- `seat.inventory.snapshot` → publish to Aerospike CAS + Redis pub/sub `seat.update.{trip}`.

We use **versioned cache keys** for some entities — instead of deleting, we bump a version in DB, future reads see new key, old key TTLs out. Avoids race between cache write and invalidate.

```
key = "trip:{trip_id}:v{version}"
```

## 6. Redis Cluster Layout

| Cluster | Purpose | Shards × Replicas | Mode |
|---|---|---|---|
| `redis-locks` | seat locks, idempotency | 6×2 | Enterprise CRDB (active-active) |
| `redis-cache` | hot reads, search cache | 12×1 | OSS Cluster |
| `redis-sessions` | user sessions, JWT denylist | 4×2 | Cluster |
| `redis-rate-limit` | rate limit tokens | 3×1 | Cluster |
| `redis-pubsub` | realtime fanout | 6×1 | Cluster |

Total RAM ~600GB across clusters.

Why separated? Different access patterns, isolation of blast radius, separate scaling profiles.

## 7. Aerospike Use

Single namespace `inventory` configured `storage-engine device` (NVMe), `data-in-memory false`, `replication-factor 2`, `commit-to-device true`.

Performance budget: <300µs read p99 at 1M ops/sec/node. Cluster size: 6 nodes for ap-south-1.

## 8. Key Naming Conventions

```
{service}:{entity}:{id}[:variant]
e.g.  booking:meta:{booking_id}
      booking:state:{booking_id}
      operator:meta:{operator_id}
      route:rank:{route_id}
      price:quote:{quote_id}
```

All keys lowercase; underscores for sub-namespaces; hash-tags only where Lua atomicity requires.

## 9. Memory & Eviction

Each cache cluster uses `allkeys-lru` eviction. We avoid `noeviction` because we'd rather lose a cache hit than crash a service.

Hot keys monitored — top 100 keys by reads/writes, alerted if >1% of cluster traffic on a single key (hot-key risk).

## 10. Anti-Patterns Banned

- Boundless TTL.
- Caching mutable PII (raw email/phone) — never.
- Caching across users (one user's response served to another) — verify isolation in tests.
- Storing huge objects in Redis (>100KB) — split to S3 + Redis pointer.
- Synchronous cache writes blocking the response — use `go cache.set(...)` only when correctness allows.

## 11. Cache Observability

Metrics:
- `cache_get_total{cache,layer,result=hit|miss|negative}`
- `cache_set_total{cache,layer}`
- `cache_evict_total{cache}`
- `cache_latency_seconds{cache,op}`

Dashboards split hit-rate per service per cache layer; a drop of 10% triggers ops review.

## 12. Sample Latency Budget (search request)

| Stage | Budget | Reality |
|---|---|---|
| TLS + edge | 8ms | 5-15ms |
| CDN miss penalty | 0ms (hit) / 50ms (miss) | varies |
| API gateway | 2ms | 1-3ms |
| Auth check (JWT validate) | 1ms | 0.3ms |
| search-svc Go work | 5ms | 3-7ms |
| Redis cache hit | 1ms | 0.5-1.5ms |
| ES query (miss path) | 60ms | 40-80ms |
| Response serialise + return | 5ms | 3-6ms |
| **Total p99 target** | **150ms** | **avg 35ms, p99 130ms** |
