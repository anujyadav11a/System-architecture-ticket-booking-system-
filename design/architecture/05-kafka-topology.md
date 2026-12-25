# 05 — Kafka Topology

## 1. Cluster Layout

We run **Amazon MSK** (Apache Kafka 3.6) with KRaft (no ZooKeeper) — one logical cluster per region, plus a tertiary cold-DR cluster.

| Region | Brokers | Instance | Storage | EBS Throughput |
|---|---|---|---|---|
| ap-south-1 (primary) | 9 → 18 auto-scale | kafka.m5.4xlarge | 3 TB gp3 each | 750 MB/s per broker |
| ap-southeast-1 (active) | 6 → 12 | kafka.m5.2xlarge | 2 TB gp3 | 500 MB/s |
| us-east-1 (cold DR) | 3 | kafka.m5.large | 1 TB | 250 MB/s |

Replication factor **3**, `min.insync.replicas=2`, spread across 3 AZs. Each AZ has 3+ brokers.

## 2. Cluster Settings (broker level)

```
auto.create.topics.enable=false
num.partitions=24
default.replication.factor=3
min.insync.replicas=2
log.retention.hours=72            # overridden per topic
log.segment.bytes=1073741824      # 1GB
log.cleaner.enable=true
unclean.leader.election.enable=false   # no data loss
compression.type=producer         # producers must compress
message.max.bytes=10485760        # 10MB hard cap
group.initial.rebalance.delay.ms=3000
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
```

## 3. Producer Configuration (Go — `confluent-kafka-go` or `franz-go`)

```go
cfg := kgo.NewClient(
    kgo.SeedBrokers(brokers...),
    kgo.ProducerLinger(20*time.Millisecond),
    kgo.ProducerBatchMaxBytes(1<<20),
    kgo.RequiredAcks(kgo.AllISRAcks()),     // acks=all
    kgo.DisableIdempotentWrite(false),       // idempotent on
    kgo.ProducerBatchCompression(kgo.LzCompression()),
    kgo.MaxProduceRequestsInflightPerBroker(5),
    kgo.RetryBackoffFn(func(attempt int) time.Duration {
        return jitterExp(50*time.Millisecond, 30*time.Second, attempt)
    }),
)
```

We use `franz-go` over `sarama` for: lower CPU, single allocation produce path, cooperative-sticky support, simpler async producer.

## 4. Consumer Defaults

```go
client := kgo.NewClient(
    kgo.SeedBrokers(brokers...),
    kgo.ConsumerGroup(group),
    kgo.ConsumeTopics(topics...),
    kgo.DisableAutoCommit(),                 // we commit after handler success
    kgo.SessionTimeout(10*time.Second),
    kgo.HeartbeatInterval(3*time.Second),
    kgo.RebalanceTimeout(60*time.Second),
    kgo.FetchMaxBytes(50<<20),
    kgo.FetchMaxWait(500*time.Millisecond),
    kgo.Balancers(kgo.CooperativeStickyBalancer()),
)
```

## 5. Topic Provisioning (Terraform module)

```hcl
module "topic_booking_confirmed" {
  source             = "../modules/kafka-topic"
  name               = "booking.confirmed"
  partitions         = 96
  replication_factor = 3
  configs = {
    "cleanup.policy"   = "compact,delete"
    "retention.ms"     = "7776000000"   # 90d
    "segment.ms"       = "86400000"
    "min.insync.replicas" = "2"
    "min.cleanable.dirty.ratio" = "0.1"
  }
}
```

Topic creation is **gated by PR review**, never ad-hoc.

## 6. Partition Strategy

Key = aggregate id (booking_id, trip_id, user_id) → ordering per aggregate is preserved.

Hot key avoidance:
- For `seat.*` topics, key = `hash(trip_id, journey_date_bucket)` where bucket = trip_id XOR date — spreads hot-route load.
- For `bus.location.updated`, key = `trip_id` ensures per-trip ordering; but we add a `salt` for active routes >X msg/s.

## 7. Compaction vs Deletion

| Use case | Cleanup |
|---|---|
| `booking.confirmed` — latest state desired | compact (long retention) |
| `seat.inventory.snapshot` — only latest matters | compact (6h) |
| Audit/event logs | delete (30-365d) |
| `*.dlq` | delete (14d) |

## 8. Schema Registry

- Self-hosted Confluent Schema Registry, 3 instances behind ALB.
- Subjects: `<topic>-value`, `<topic>-key`.
- Compatibility: `BACKWARD` (default) for most; `FULL_TRANSITIVE` for `payment.*`, `wallet.*`, `booking.*` (financial).
- CI gate runs `mvn schema-registry-maven-plugin:test-compatibility` on every PR.

## 9. MirrorMaker 2 (Cross-Region)

```
ap-south-1 (active)  ←→  ap-southeast-1 (active)
              ↘
            us-east-1 (DR — read-only)
```

- `replication.factor=3` on target.
- `offset.translation.topics.replication.factor=3`.
- `tasks.max=24` per topic group.
- Bi-directional for cross-region read scaling; we tag origin via `__mm2_origin` header to prevent loops.

## 10. Connect Cluster

Separate Kafka Connect cluster (Strimzi on EKS) running:
- Debezium PostgreSQL connectors (per service DB) → `outbox.*` topics
- ClickHouse sink connectors → `events.bookings_fact` etc.
- S3 sink (Avro+Snappy) for long-term archive of every domain topic.
- Elasticsearch sink (for `reviews`, `tickets`).

Connectors deployed via `KafkaConnector` CRDs in GitOps repo.

## 11. ACLs & Security

- mTLS between every broker and client; client cert issued by internal CA (cert-manager).
- ACLs enforced — each service identity has explicit Read on topics it consumes and Write on topics it produces.
- Encrypted at rest (KMS) and in transit.
- Schema Registry behind OAuth2 with service-account scopes.

## 12. Operational Playbook

| Symptom | Action |
|---|---|
| ISR shrink alert | check broker health, network; bounce broker if disk pressure |
| Consumer lag > 1M | scale consumer pods 2×; inspect handler latency |
| Under-replicated partitions | trigger preferred leader election; investigate broker CPU |
| Producer `RecordTooLarge` | violator service must publish ID + fetch fat payload; raise PR |
| Skew (one partition 10× others) | re-partition topic in shadow mode; switch consumers; deprecate old topic |

## 13. Capacity Math

Peak ingress:
- `bus.location.updated`: 20K msg/s × 200B ≈ 4 MB/s
- `seat.*`: 8K msg/s × 300B ≈ 2.4 MB/s
- `booking.*`: 5K msg/s × 800B ≈ 4 MB/s
- Others: ~2 MB/s

Total ≈ 13 MB/s peak ingress × replication 3 = 39 MB/s broker write.

At 9 brokers, per-broker write load ≈ 4.5 MB/s, well below the 750 MB/s ceiling. **Headroom = 150×**, planned for festival burst.

## 14. Observability for Kafka

- JMX exporter → Prometheus → Grafana ("Kafka Cluster Health" dashboard).
- Lag exporter (Burrow) → Prometheus.
- Topic-level RED metrics emitted by producers and consumers via OpenTelemetry.
- Tracing: producer adds `traceparent` header → consumer continues span → end-to-end trace in Tempo.

## 15. Cost Notes

- Compression `lz4` on producer → 4× compression on JSON-like payloads, 2× on protobuf.
- 90-day retention only where legally required; everything else ≤ 30d.
- Tiered storage (MSK Connect to S3) for cold replays — 60% cheaper than EBS hot.
