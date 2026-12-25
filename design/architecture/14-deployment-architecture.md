# 14 — Deployment Architecture

## 1. Topology

| Layer | Tech | Purpose |
|---|---|---|
| Cloud | AWS (primary) | EKS, Aurora, MSK, Aerospike, ES, ElastiCache (only for tiny clusters), DynamoDB, S3 |
| IaC | Terraform + Terragrunt | Stateful infra |
| K8s | EKS 1.30 | Containers |
| GitOps | Argo CD | Cluster state from Git |
| CI | GitHub Actions self-hosted runners (ARC on EKS) | Build, test, scan |
| CD | Argo Rollouts | Canary, blue/green |
| Image registry | ECR (private) | All images signed (cosign) |
| Service mesh | Istio | mTLS, traffic shifting |
| API gateway | Kong on EKS | external ingress |
| Secrets | External Secrets → Vault | Mounted to pods |

## 2. Environment Matrix

| Env | Account | Region | Purpose |
|---|---|---|---|
| `dev` | aws-dev | ap-south-1 | per-PR ephemeral envs via Argo + Helm |
| `staging` | aws-staging | ap-south-1 + ap-southeast-1 | mirrors prod topology at 10% size |
| `pre-prod` | aws-preprod | ap-south-1 | smoke tests with prod-like data masking |
| `prod` | aws-prod | ap-south-1 (primary) + ap-southeast-1 (active) + us-east-1 (DR cold) | live |
| `dr-test` | aws-prod | quarterly cold-standby exercise | |

Network: VPC peering + Transit Gateway between accounts for telemetry only.

## 3. Multi-Region Active-Active

```mermaid
flowchart TB
    R[Route53 latency policy] --> A[ALB ap-south-1]
    R --> B[ALB ap-southeast-1]
    A --> K1[EKS Mumbai]
    B --> K2[EKS Singapore]
    K1 <-->|Kafka MM2| K2
    K1 -->|Aurora Global| GDB[(Aurora Global Cluster)]
    GDB --> K2
```

Writes are pinned per booking_id to a home region (consistent-hash router in API gateway). Reads served locally.

Failover playbook:
1. Confirm region failure via 2+ external monitors.
2. Flip Route53 to single-region (5 min TTL).
3. Promote Aurora secondary in surviving region (RPO ≤ 1m).
4. Promote Kafka MM2 consumers to surviving region.
5. Notify status page.

## 4. Cluster Layout

Per region, two EKS clusters:
- `prod-edge` — API gateway, auth, search, realtime (stateless, scale to spikes)
- `prod-core` — booking, payment, wallet, inventory (stricter SG, PCI scope)

Plus shared `prod-data-mesh` cluster running Kafka Connect, Debezium, Flink jobs.

## 5. Node Pools

| Pool | Instance | Use |
|---|---|---|
| general | c6g.xlarge | most stateless services |
| memory-opt | r6g.xlarge | search-svc (ES clients with caches) |
| compute-opt | c7g.2xlarge | analytics ingestion |
| graviton-spot | mixed graviton spot | non-critical batch (ML training) |
| pci | dedicated c6g.large | payment + wallet pods only |
| gpu | g5.xlarge | recommendation-svc inference (Triton) |

Karpenter for autoscaling node groups; tag-based binpacking; spot interruption handler.

## 6. Image Pipeline

```mermaid
flowchart LR
    PR[Pull Request] --> CI[GitHub Actions]
    CI --> T[Test + Lint]
    T --> B[Build Docker]
    B --> S[Scan Trivy + Snyk]
    S --> SG[Sign cosign]
    SG --> R[ECR]
    R --> ARGO[Argo CD]
    ARGO --> EKS[EKS clusters]
```

- Multi-arch (arm64 + amd64) where possible.
- Distroless base, non-root, read-only FS.
- Image SHA pinned in manifests (no `:latest`).

## 7. Helm + Kustomize

Each service has a Helm chart in its repo. A central `gitops` repo overlays per env using Kustomize. Argo CD watches `gitops` and reconciles.

Hierarchy:
```
charts/booking-svc/
  templates/
    deployment.yaml
    service.yaml
    hpa.yaml
    pdb.yaml
    servicemonitor.yaml
  values.yaml

gitops/
  prod/ap-south-1/
    booking-svc/
      kustomization.yaml
      values-override.yaml
```

## 8. Deployment Strategies

### 8.1 Canary (default for booking, payment, search)

Argo Rollouts with weighted traffic split:
```
10% → wait 5m → analysis on SLO → 25% → 5m → 50% → 100%
```
Analysis Template checks p99 latency and error rate via Prometheus; failure auto-rolls-back.

### 8.2 Blue/Green (rare; for breaking DB migrations)

Two stacks; traffic flipped at gateway after green is fully ready.

### 8.3 Feature flags

LaunchDarkly (or open-source: Unleash) for runtime toggles. Decouples deploy from release.

## 9. Database Migrations

- Backward-compatible only. Two-step deploys for schema breaks:
  1. Migration adds new columns/tables (compat).
  2. Code uses new schema.
  3. Cleanup migration removes old columns (after one stable release).
- Migrations applied by **Atlas** or **golang-migrate** in a dedicated job, separate from app start.
- Long-running migrations run in `online` mode via `pg_repack` / `pt-online-schema-change`.

## 10. Disaster Recovery

| Asset | Backup | Recovery |
|---|---|---|
| Aurora | continuous + 35d PITR + cross-region | promote secondary, < 5m |
| Cassandra | Medusa snapshots to S3 daily | restore from snapshot, < 4h |
| Aerospike | XDR + nightly S3 dump | rebuild from Cassandra |
| Kafka | MM2 to second region + S3 sink | promote MM2 |
| ES | snapshot every 6h | restore to new cluster |
| K8s state | Velero daily | re-apply manifests |

DR drill quarterly: simulated region-loss, full failover, verify business KPIs, return to primary.

## 11. Zero-Downtime Deployment Tactics

- Rolling updates with `maxSurge=25% maxUnavailable=0`.
- PDB minAvailable=80%.
- Pre-stop hook drains in-flight requests (15s).
- Readiness probe gates traffic.
- Connection draining in mesh: graceful goaway + retry budget.

## 12. Cost Optimisation Hooks

- Spot for batch + dev/staging.
- Graviton everywhere we can (~20% cheaper).
- Karpenter consolidation.
- Right-sizing recommendations from kubecost weekly.
- S3 Intelligent Tiering for archives.

## 13. Network Architecture

```
Internet -> CloudFront -> Shield -> WAF -> ALB -> Kong (Edge cluster) -> Istio Ingress -> Pods
                                                                       -> egress -> NAT GW -> PSP/3rd-party
```

VPC CIDR /16 per region; subnets per AZ; Transit Gateway for hub-and-spoke. No direct internet access from data subnets.

## 14. Observability Plane Deploy

`observability` namespace per cluster runs:
- Prometheus (with remote-write to Thanos)
- Loki (per-cluster compactor)
- Tempo
- Grafana
- OpenTelemetry Collector daemonset
- Alertmanager → PagerDuty/Slack

Centralised Grafana in one cluster federates across all.

## 15. Why Not Multi-Cloud?

Considered (AWS+GCP). Rejected for now: ops complexity, identity stitching, networking cost between clouds. Single-cloud multi-region gives us 99.99% with bearable complexity. Re-evaluate at scale or compliance ask.
