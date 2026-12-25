# 17 — Disaster Recovery

## 1. RPO / RTO Targets

| Domain | RPO | RTO |
|---|---|---|
| Payments / Wallet | ≤ 60s | ≤ 15m |
| Bookings | ≤ 60s | ≤ 15m |
| Inventory | ≤ 5m | ≤ 30m |
| Search | ≤ 30m | ≤ 60m (re-index from upstream) |
| Analytics | ≤ 6h | ≤ 4h |
| Realtime | n/a (best-effort) | ≤ 5m |

## 2. Region Strategy

```
Primary  ap-south-1  (Mumbai)  — active, 85% traffic
Active   ap-southeast-1 (Singapore) — active, 15% non-IN traffic + IN reads
Cold DR  us-east-1 (Virginia) — daily backups only
```

Active-active means a region failure does not require human action for read traffic; writes failover via DNS within 15 minutes.

## 3. Failure Domains & Containment

| Failure | Blast radius | Containment |
|---|---|---|
| Single pod | 1 service replica | k8s replaces, HPA |
| Single node | <50 pods | Karpenter replaces; PDB protects |
| Single AZ | ~33% of cluster | multi-AZ topology spread + HA storage |
| Single region | 100% in-region | active-active failover |
| Multi-region | catastrophic | cold DR + global Aurora promote |

## 4. Backup Catalogue

| Asset | Mechanism | Frequency | Retention |
|---|---|---|---|
| Aurora MySQL/Postgres | Continuous WAL + snapshots | continuous + daily | 35d PITR + 7y Glacier |
| Cassandra | Medusa snapshot + incremental | nightly | 30d |
| Aerospike | XDR async + S3 dump | continuous + nightly | 30d |
| Kafka | MM2 + S3 sink connector | continuous | 90d S3 |
| Elasticsearch | Snapshot to S3 | every 6h | 90d |
| ClickHouse | clickhouse-backup → S3 | daily | 2y |
| Redis | RDB + AOF | every 15m | 7d |
| K8s state | Velero | daily | 30d |
| Configs (GitOps) | Git repo backups | continuous + nightly mirror | indefinite |

All backups encrypted (KMS), immutable via S3 Object Lock for compliance subsets.

## 5. Restore Validation

Quarterly restore drill: pick one asset, restore to isolated env, run integrity checks. Failure → P1 ticket.

## 6. Failover Playbook — Region Loss

```mermaid
flowchart TB
    D[Detect: 3+ probes failing 2m] --> A[Page on-call IC + Eng-leader]
    A --> C[Convene war room - WebEx + Slack]
    C --> V[Verify failure: AWS health, internal probes]
    V --> DE{Decide: Failover?}
    DE -->|yes| F1[Promote Aurora secondary]
    F1 --> F2[Failover MM2 Kafka consumers]
    F2 --> F3[Update Route53 → single-region]
    F3 --> F4[Drain Argo CD apps in failed region]
    F4 --> F5[Bring traffic to surviving region]
    F5 --> S[Validate SLOs]
    S --> C2[Customer comms via status page]
```

Decision SLA: 10 min from detection. Failover SLA: 15 min from decision.

## 7. Data Consistency Across Failover

- Aurora Global writes have ≤1s replication; promote loses at most a second of writes.
- Kafka MM2 may have a few seconds of consumer-offset lag; idempotent consumers absorb dupes.
- Outstanding sagas: a startup reconciler in booking-svc inspects `booking_saga` rows older than `last_heartbeat + 30s` and resumes.

## 8. Reconciliation After Failover

Within 24h of failover:
1. Payment recon checks PSP webhooks delivered during outage; re-process from S3.
2. Booking-saga reconciler resumes stuck workflows.
3. Idempotency tables purge duplicates.
4. Customer comms: refund any orphaned charge; credit goodwill if booking failed mid-flight.

## 9. Chaos Engineering Program

- **Game Days** quarterly with simulated outages on staging mirror of prod.
- **Continuous chaos** (5% of staging fleet) via Litmus:
  - Pod kill
  - Network packet loss 5–20%
  - CPU stress
  - Kafka broker stop
  - Redis primary failover
  - DNS resolution failure on a downstream
- All experiments time-boxed and reverted; results logged.

## 10. Runbooks

Each Tier-0 alert links a runbook. Key runbooks:

| Runbook | Owner |
|---|---|
| Aurora failover | DBA on-call |
| Kafka broker rotate | Streaming squad |
| EKS node-pool resize | Platform |
| PSP outage (any) | Payments on-call |
| Region failover | IC + Eng leader |
| DDoS mitigation | Security on-call |

Runbooks are markdown in `infra/runbooks/`, mirrored to Confluence; tested in game days.

## 11. Status Page & Comms

- Statuspage.io for external customers, auto-updated by `incident-bot` based on tier-0 alerts.
- Email + WhatsApp notifications to active users with bookings within 48h of failure.
- Operator portal banner.
- Internal: dedicated Slack channel `#incidents-live`.

## 12. SLA Credits

When uptime SLA breached, automatic credit issuance via `wallet-svc` for affected users (those with bookings during downtime). Audit trail in ledger.

## 13. BCP — Business Continuity

- Engineering ops handbook in shared drive.
- Quarterly tabletop with leadership: ransomware, supply-chain compromise, region loss, key-personnel loss.

## 14. Lessons Loop

After every Sev1/Sev2:
- Blameless postmortem within 5 business days.
- Action items in Jira with owner + due date.
- Compounded into "Things We Burned On" runbook.
- Quarterly review: which categories repeat?
