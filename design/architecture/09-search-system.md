# 09 — Search System

## 1. Workload Profile

| Dimension | Number |
|---|---|
| Search QPS at edge | 250K (peak) |
| QPS reaching ES (after cache) | 30K |
| Autocomplete QPS | 80K |
| Latency budget p99 | 150ms end-to-end |
| Index size | ~2 TB hot, ~12 TB warm |
| Trips indexed | 5M/day for next 90 days, refreshed continuously |
| Queries types | route+date, fuzzy city, geo radius, autocomplete, filters, sort |

## 2. CQRS Read Model

Search is a pure **read model** built from upstream events:

```
trip-svc / route-svc / operator-svc / pricing-svc / inventory-svc
        │
        ▼  Kafka topics
        │
   search-indexer (consumer group)
        │ bulk batches, retries
        ▼
   Elasticsearch indices (denormalised per query pattern)
```

We denormalise so reads need a single ES query — no joins.

## 3. Index Design

### 3.1 `trips-yyyymmdd` (one index per journey day)

```json
{
  "settings": {
    "number_of_shards": 12,
    "number_of_replicas": 2,
    "refresh_interval": "5s",
    "index.codec": "best_compression",
    "analysis": {
      "analyzer": {
        "city_analyzer": {
          "type": "custom",
          "tokenizer": "standard",
          "filter": ["lowercase", "asciifolding", "edge_ngram_2_15"]
        }
      },
      "filter": {
        "edge_ngram_2_15": { "type": "edge_ngram", "min_gram": 2, "max_gram": 15 }
      }
    }
  },
  "mappings": {
    "properties": {
      "trip_id":        { "type": "keyword" },
      "operator_id":    { "type": "keyword" },
      "operator_name":  { "type": "text", "analyzer": "city_analyzer", "fields": { "raw": { "type": "keyword" }}},
      "operator_rating":{ "type": "half_float" },
      "source_city":    { "type": "keyword" },
      "dest_city":      { "type": "keyword" },
      "source_geo":     { "type": "geo_point" },
      "dest_geo":       { "type": "geo_point" },
      "boarding_points":{ "type": "nested",
        "properties": {
          "name": { "type": "text", "analyzer": "city_analyzer", "fields": {"raw": {"type": "keyword"}}},
          "geo":  { "type": "geo_point" },
          "depart_ts": { "type": "date" }
        }},
      "dropping_points":{ "type": "nested", "properties": { /* mirror */ }},
      "journey_date":   { "type": "date", "format": "yyyy-MM-dd" },
      "departure_ts":   { "type": "date" },
      "arrival_ts":     { "type": "date" },
      "duration_min":   { "type": "integer" },
      "bus_type":       { "type": "keyword" },        // ac, non_ac, sleeper, semi_sleeper, ...
      "amenities":      { "type": "keyword" },        // wifi, charger, blanket
      "available_seats":{ "type": "integer" },
      "total_seats":    { "type": "integer" },
      "min_fare":       { "type": "scaled_float", "scaling_factor": 100 },
      "max_fare":       { "type": "scaled_float", "scaling_factor": 100 },
      "is_promoted":    { "type": "boolean" },
      "tags":           { "type": "keyword" },
      "updated_at":     { "type": "date" }
    }
  }
}
```

### 3.2 `routes` (autocomplete)

```json
{
  "mappings": {
    "properties": {
      "route_id":  { "type": "keyword" },
      "label":     { "type": "search_as_you_type", "max_shingle_size": 3 },
      "source":    { "type": "keyword" },
      "dest":      { "type": "keyword" },
      "popularity":{ "type": "rank_feature" },
      "geo_centroid": { "type": "geo_point" }
    }
  }
}
```

Uses `search_as_you_type` with shingles for typeahead.

### 3.3 `operators` (5K docs)

Light index with operator name, rating, fleet count, on-time %.

## 4. Query Patterns

### Search request
```
GET /v1/search?src=Bangalore&dst=Hyderabad&date=2026-05-20
                &filter[bus_type]=sleeper&filter[ac]=true
                &sort=departure_asc&page=1&limit=20
```

Resolved into ES DSL:

```json
{
  "query": {
    "bool": {
      "filter": [
        { "term": { "source_city": "BLR" }},
        { "term": { "dest_city":   "HYD" }},
        { "range": { "departure_ts": { "gte": "2026-05-20T00:00", "lt": "2026-05-21T00:00" }}},
        { "term": { "bus_type": "sleeper" }},
        { "term": { "amenities": "ac" }},
        { "range": { "available_seats": { "gt": 0 }}}
      ]
    }
  },
  "sort": [{ "departure_ts": "asc" }, { "min_fare": "asc" }, { "operator_rating": "desc" }],
  "from": 0,
  "size": 20,
  "track_total_hits": false
}
```

We disable `track_total_hits` to avoid full-count cost; pagination is cursor-based via `search_after`.

### Autocomplete

```json
{
  "size": 10,
  "query": { "multi_match": {
    "query": "ban",
    "type": "bool_prefix",
    "fields": ["label","label._2gram","label._3gram"]
  }},
  "sort": [{ "popularity": "desc" }]
}
```

p99 < 30ms warm cache; ES handles 80K rps easily across 6 nodes.

## 5. Caching Strategy

| Layer | Key | TTL | Hit rate |
|---|---|---|---|
| CDN | querystring normalised | 30s | 70% (autocomplete), 35% (search) |
| Redis | `search:{sha256(canonical_query)}` | 30s | 80% |
| In-process LRU (search-svc) | same | 5s | 60% (during burst) |

We use **probabilistic early expiration** (XFetch algorithm) to avoid stampede on hot keys.

```go
func shouldRefreshEarly(remaining, beta float64, delta float64) bool {
    return remaining < beta*math.Log(rand.Float64()) * delta
}
```

## 6. Ranking

Primary scoring is **rule-based** for fairness:
1. Departure time match (closer to user-asked time = better)
2. User-saved-operator boost
3. Operator rating
4. Price ascending
5. Conversion-rate prior (CTR×CVR per route, recomputed daily by ML pipeline)

We layer a **personalised re-ranker** for logged-in users:
- recommendation-svc returns a sparse `boost map` (trip_id → score).
- Applied as `function_score` over the base query.
- A/B tested vs default; rollback gates exist.

## 7. Indexing Pipeline

```mermaid
flowchart LR
    Kafka[Kafka: trip.*, price.*, operator.*, seat.inventory.snapshot] --> Idx[search-indexer]
    Idx -->|batch 5K, 2s flush| ES[(Elasticsearch)]
    Idx -->|DLQ for malformed| DLQ[(trip.indexing.dlq)]
```

- Bulk API with `_id = trip_id`.
- Partial updates via `update_by_query` for high-frequency fields (available_seats) to avoid full reindex.
- Throttling at 10K docs/s/cluster to protect coordinator.

## 8. Hot/Warm/Cold Architecture

| Tier | Hardware | Data |
|---|---|---|
| Hot | i3en.2xlarge NVMe | journeys T-0 to T+7 |
| Warm | r6gd.large EBS gp3 | T+7 to T+30 |
| Cold | snapshot in S3 | T+30 to T+90 (rare ops queries) |

ILM moves indices automatically. Hot reads use shard preference `_only_nodes:hot` for predictability.

## 9. Geo Search — "buses near me"

Boarding points are geo_point. Query:

```json
{
  "query": {
    "bool": {
      "filter": [
        { "nested": {
            "path": "boarding_points",
            "query": { "geo_distance": { "distance": "5km", "boarding_points.geo": [lat,lon] }}
        }}
      ]
    }
  }
}
```

For city-pair fuzzy ("Bengaluru" vs "Bangalore"), we pre-normalise to canonical city codes (BLR, HYD, …) in route-svc and search against keyword fields. Free-text variant uses `match` on `city_analyzer` with edge_ngram for typo tolerance.

## 10. Failure & Degradation

| Failure | Behaviour |
|---|---|
| ES cluster yellow (replica drop) | Serve from healthy primaries; alert |
| ES cluster red (primary loss) | Promote replica; reads continue; writes paused; consumer lag rises |
| Coordinator hot | Add more coordinator-only nodes; queries routed via ALB-style cluster client |
| Full outage | Fallback to last-good Aerospike denormalised cache of top routes; `<degraded mode>` banner shown |

## 11. SLO Dashboard

- p50/p99 search latency by route popularity bucket
- ES cluster health (green/yellow/red)
- Indexing lag (last update timestamp vs now)
- Cache hit ratio per layer
- Empty-result rate (a leading indicator of indexing bugs)

## 12. Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| Daily index rotation | Single rolling index | Faster rollover, simpler retention |
| ES over OpenSearch | Same engine, AWS managed | We self-host OSS ES 7.x for control, until OpenSearch parity confirmed |
| Denormalised docs | Star-schema joins | Latency demands single-shot read |
| 2 replicas | 1 replica | Survive AZ loss + bursty read load |
| `scaled_float` for fares | `double` | Indexing/storage savings |

## 13. Future Work

- **Vector search** for natural-language queries (e.g. "luxury overnight Mumbai-Pune") via OpenSearch k-NN, fed by an embedding service.
- **Federated search across modalities** (bus + train + flight) — coming product bet.
- **Edge compute** — push frequently-used filters to CloudFront via Lambda@Edge for sub-30ms autocomplete globally.
