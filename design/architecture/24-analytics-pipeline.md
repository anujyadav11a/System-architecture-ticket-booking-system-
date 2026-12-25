# 24 — Analytics Pipeline

## 1. Pipeline Overview

```mermaid
flowchart LR
    K[Kafka domain topics] --> F[Apache Flink]
    F --> CH[(ClickHouse cluster)]
    F --> Iceberg[(S3 + Iceberg lake)]
    Debezium[Debezium CDC] --> K
    SDK[App/Web SDK events] --> Edge[edge ingest] --> K
    Iceberg --> Spark[Spark on EMR]
    Spark --> FeatureS[Feast offline]
    CH --> BI[Metabase / Superset / Grafana]
    FeatureS --> ML[ML training]
```

## 2. Source Streams

| Source | Volume | Use |
|---|---|---|
| Domain events (Kafka) | ~50K msg/s peak | OLAP, ML, fraud |
| Web/mobile SDK clickstream | ~30K msg/s | funnel, behaviour |
| CDC from PG | ~5K rows/s | back-fill, audit |
| External (PSP webhooks, telematics) | ~25K msg/s | inventory updates, payments |
| Logs (Loki) | high | troubleshooting, security analytics |

Total ingestion budget: ~150K events/s sustained, 500K/s peak.

## 3. Flink Jobs

- `ingest-funnel` — landing pages + search + initiate + confirm → sessionised → funnel-fact table.
- `inventory-projection` — `seat.*` events → aggregated occupancy per trip, written to ClickHouse + Aerospike (real-time inventory snapshot for analytics).
- `payments-recon-stream` — match `payment.success` ↔ `booking.confirmed`; emit drift.
- `bus-track-aggregator` — windowed mean/variance of GPS points → ETA refinement.
- `fraud-feature-stream` — features for fraud model (velocity, BIN concentration).
- `topic-cdc-to-iceberg` — append-only Iceberg tables for ad-hoc analysis.

Each job:
- Checkpoints every 10s to S3.
- Exactly-once via Kafka source + idempotent sink (ClickHouse insert tokens or Iceberg upsert).
- Backpressure via async I/O for sinks.

## 4. ClickHouse Cluster

```
3 shards × 2 replicas × 4 nodes = 24 nodes (i3en.2xlarge NVMe)
+ 3 ZooKeeper / 3 keeper nodes
```

Schemas:
- `events.bookings_fact` — partition by month, order by (date, source_city, operator_id, booking_id).
- `events.payments_fact` — partition by month, order by (date, psp, method).
- `events.clickstream_fact` — partition by day, order by (date, user_id, ts).
- `events.occupancy_fact` — partition by month, order by (route_id, departure_ts).

Materialised views:
- `mv_dau` — daily active users.
- `mv_route_rpm` — revenue per mile by route.
- `mv_funnel_5m` — conversion funnel by 5-min window for live dashboards.

## 5. Data Modelling

Star-schema friendly:
- Fact tables — booking_fact, payment_fact, click_fact.
- Dimension tables — users_dim, operators_dim, routes_dim (slowly changing dim type 2 in Iceberg, type 1 mirror in ClickHouse).

ID mapping:
- All user_ids in analytics are pseudonymous (`pid` = HMAC(user_id, secret)) to limit re-identification risk.

## 6. Real-Time Dashboards

Grafana panels for executives:
- Live GMV (5-min window).
- Bookings per hour.
- Refund rate.
- Top routes today.
- p99 booking confirm latency.

Sourced from ClickHouse via Grafana ClickHouse plugin; QPS budget for dashboard usage isolated by read-only user accounts.

## 7. BI / Self-Serve

Metabase + Superset:
- Metabase: business users with SQL-friendly UI.
- Superset: power users, embeddable charts.
Connect to ClickHouse with row-level security per department.

## 8. Data Lake (Iceberg)

For long-term historical analysis and ML training:
- S3 buckets organised as `s3://redbus-lake/<table>/year=/month=/day=/`.
- Iceberg tables enable schema evolution, time travel, ACID-ish semantics.
- Query via AWS Athena (ad-hoc) and Spark (ETL).

Retention: 7 years per RBI; Glacier transition after 1 year.

## 9. Quality

- Great Expectations validates every batch.
- Data contracts enforced between producing service and analytics: schemas in registry, breaking changes blocked by CI.
- Anomaly detection on event volume (drop > 30% in 15m → page data oncall).

## 10. Cost Controls

- ClickHouse cold partitions to S3 via storage policy.
- ParquetSink in Flink uses Zstd compression.
- Athena workgroup quotas.
- Glacier transition.

## 11. Privacy

- PII stripped or hashed before lake / ClickHouse.
- Right-to-be-forgotten propagates: tombstone topic → Spark job rewrites Iceberg partitions to remove pseudonym; ClickHouse uses `ALTER TABLE DELETE` (rare, manageable).

## 12. Lineage

OpenLineage emitted by Spark + Flink → Marquez UI for data lineage. Crucial for impact-analysis during schema changes.

## 13. Sample Query — Daily KPIs

```sql
SELECT
    toDate(event_ts) AS dt,
    countIf(state='CONFIRMED') AS bookings,
    sumIf(amount, state='CONFIRMED') AS gmv,
    countIf(is_refund=1) AS refunds,
    avg(payment_latency_ms) AS avg_pay_latency
FROM events.bookings_fact
WHERE event_ts >= now() - INTERVAL 30 DAY
GROUP BY dt
ORDER BY dt;
```

## 14. ML Integration

- Daily Spark jobs compute features → Feast offline.
- Online features pre-computed on streaming (Flink → Feast online).
- Inference path described in `22-ai-recommendation-engine.md`.

## 15. Alerting on Business Metrics

| Alert | Threshold |
|---|---|
| Hourly GMV drop > 30% YoY | page CRO + ENG |
| Booking confirm success < 99% (rolling 15m) | page eng-oncall |
| Refund rate > 5% (1h rolling) | page payments oncall |
| Drift in payment success per PSP | route auto-failover via payment-svc |

## 16. Why ClickHouse?

- 50-100x faster than Postgres for aggregations on 10B-row tables.
- Cheap (commodity hardware vs Snowflake/BigQuery on hot workloads).
- Vectorised execution + columnar storage.
- Native Kafka engine + S3 disks.

Drawbacks:
- Limited transactions (we don't need them analytically).
- Eventual consistency on replicas.
- Tuning skill required.

## 17. Why Not Snowflake/BigQuery?

Considered. Their elastic compute is excellent but cost-per-query at our QPS would be order of magnitude higher. We do export aggregates to a small Snowflake instance for the data-science team's ad-hoc use, with strict cost guards.
