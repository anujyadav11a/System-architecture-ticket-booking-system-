# 18 — Cost Optimization

## 1. Cost Center Map (illustrative)

| Bucket | Share of monthly bill | Drivers |
|---|---|---|
| EKS compute (Karpenter + on-demand) | 28% | pod density, idle time |
| Aurora + RDS | 14% | writer size, reader count, IOPS |
| Kafka MSK | 9% | brokers + storage + cross-AZ |
| Aerospike + Cassandra | 11% | NVMe + memory tiers |
| Elasticsearch | 7% | hot nodes + replicas |
| ClickHouse | 4% | storage + queries |
| Network (egress, NAT, peering) | 12% | cross-AZ, cross-region, internet egress |
| S3 + Glacier | 3% | retention |
| Observability (Prom, Loki, Tempo) | 6% | sampling, retention |
| External SaaS (PagerDuty, Datadog backup, LaunchDarkly, etc.) | 6% | seat counts |

Targets: <8% YoY cost-per-booking growth despite traffic doubling.

## 2. Compute Levers

| Lever | Saving |
|---|---|
| Move workloads to Graviton (arm64) | 18–22% |
| Spot for batch + dev | 70% on those nodes |
| Karpenter consolidation | 15–25% headroom recovered |
| Right-sizing via VPC (recommendation only) | 10–18% |
| Reserved Instances / Savings Plans (1y) on steady baseline | 25% |
| Off-hours scale-down for non-prod | 60% on those envs |

## 3. Storage Levers

| Lever | Saving |
|---|---|
| Aurora storage auto-pause on dev | 50% off when idle |
| gp3 over gp2 | 20%, more IOPS |
| S3 Intelligent Tiering for archives | 30–60% on cold data |
| Lifecycle to Glacier for >90d audit logs | 80% |
| ClickHouse TTL move to S3 storage policy | 70% on cold partitions |

## 4. Network Levers

- Same-AZ scheduling for chatty pods (topology aware routing in Istio).
- VPC endpoints (S3, SQS, KMS, ECR) to avoid NAT GW + internet egress charges.
- Compress payloads (gzip/zstd) — 4× on egress for JSON-ish.
- Cache aggressively at CDN — reduces origin GB out.

## 5. Database Levers

- Connection pooling via pgbouncer (1:200 conn ratio).
- Read replicas in cheaper instance classes than writer.
- Drop unused indexes (audited monthly).
- Partition pruning ensures we don't scan history needlessly.
- Aerospike `data-in-memory false` for inventory; cuts RAM cost in half.

## 6. Messaging Levers

- Kafka compression `lz4` mandatory.
- Topic retention right-sized (not blanket 7d).
- Tiered Storage (MSK to S3) for cold messages — 70% cheaper than EBS.
- Avoid cross-region replication for low-value topics.

## 7. Observability Levers

- Trace sampling 1% + tail-based on errors → 50× cost reduction.
- Log retention 30d hot, then S3 cold.
- Prom remote-write to Thanos with downsampling.
- Cardinality watchdog.

## 8. FinOps Practice

- Kubecost: per-namespace per-team chargeback.
- Monthly cost review with engineering leads.
- "Top 10 spending workloads" report + action items.
- Cost-affecting PRs (new resource categories) require FinOps approval.

## 9. SaaS / 3rd-Party

- Annual contracts with negotiated discount tiers.
- Audit licenses quarterly.
- Decommission unused tools.

## 10. Engineering Practices

- Lazy-loading heavy dependencies; avoid CGO unless needed.
- Coalesce small writes into batches (Kafka, ClickHouse).
- Avoid synchronous fan-out where async will do.
- Implement caching before scaling vertically.

## 11. Cost-Per-Booking Metric

Track `infra_cost_inr_per_booking` weekly. Below 0.50₹ is target. Includes:
- Compute share of booking path.
- DB share.
- Messaging share.
- Observability share.

## 12. Examples of Realised Savings (hypothetical)

| Initiative | Estimated annual saving |
|---|---|
| Graviton migration (60% of workloads) | $1.2M |
| Karpenter consolidation | $700K |
| Aurora I/O optimised tier + read scaling | $400K |
| Loki retention trim | $250K |
| MSK Tiered Storage | $180K |
| NAT GW reduction via VPC endpoints | $150K |
| **Total** | **≈ $2.9M / yr** |

## 13. Trade-offs

- More caching reduces DB cost but increases stale-data risk; we manage via short TTL + event invalidation.
- Spot is cheap but risky for stateful or latency-critical; we keep tier-0 on on-demand.
- Reserved instances tie us in 1-3y; we cover only steady baseline, not bursts.

## 14. Future Optimisations

- **Workload-aware autoscaler**: use ML to predict festival days, pre-scale 2h earlier.
- **Multi-AZ rebalancing during off-peak** to compress nodes.
- **Aurora I/O-Optimised** for hot DBs.
- **Replace ElastiCache with self-managed Redis** when scale justifies.
- **OpenSearch over self-managed ES** — re-evaluate annually.
