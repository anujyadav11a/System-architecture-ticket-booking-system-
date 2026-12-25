# 15 — Kubernetes Design

## 1. Namespaces

| Namespace | Purpose | Pods |
|---|---|---|
| `edge` | API GW, auth, search, realtime | ~600 |
| `core` | booking, payment, wallet, inventory, seat | ~500 |
| `supply` | operator, route, trip, pricing | ~150 |
| `engagement` | notification, review, support | ~120 |
| `ml` | recommendation, feast, triton | ~80 |
| `data-platform` | kafka-connect, debezium, flink, schema-registry | ~60 |
| `observability` | prom, loki, tempo, grafana, otel | ~50 |
| `platform` | argo, ingress, cert-manager, vault-agent | ~40 |
| `pci` | payment, wallet (isolated) | ~60 |

Network policies: deny-all by default; explicit allow per namespace pair.

## 2. Workload Templates

Each service Deployment has:
- `requests` = baseline, `limits` ≥ requests (no oversubscription on prod).
- `topologySpreadConstraints` across AZs.
- `podAntiAffinity` to avoid same-node colocation.
- `PriorityClass`: tier-0 (booking, payment) = high, tier-1 = default, tier-2 = low.
- `terminationGracePeriodSeconds=60` + pre-stop hook.

Example sketch:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: booking-svc, namespace: core }
spec:
  replicas: 80
  strategy: { rollingUpdate: { maxSurge: 25%, maxUnavailable: 0 }}
  template:
    spec:
      priorityClassName: tier-0
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: ScheduleAnyway
          labelSelector: { matchLabels: { app: booking-svc }}
      containers:
        - name: app
          image: 1234.dkr.ecr.ap-south-1.amazonaws.com/booking-svc@sha256:...
          ports: [{ containerPort: 8080, name: http }, { containerPort: 9090, name: grpc }]
          resources:
            requests: { cpu: "1", memory: "2Gi" }
            limits:   { cpu: "2", memory: "2Gi" }
          readinessProbe:
            httpGet: { path: /readyz, port: http }
            periodSeconds: 5
            failureThreshold: 2
          livenessProbe:
            httpGet: { path: /healthz, port: http }
            periodSeconds: 10
            failureThreshold: 3
          startupProbe:
            httpGet: { path: /healthz, port: http }
            failureThreshold: 30
            periodSeconds: 2
          envFrom: [{ secretRef: { name: booking-svc-env }}]
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
        - name: istio-proxy   # sidecar auto-injected
      volumes:
        - name: tmp
          emptyDir: { sizeLimit: 100Mi }
      serviceAccountName: booking-svc
```

## 3. HPA + KEDA

HPA on CPU/RAM + custom metric (RPS, queue depth). Example:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: { name: booking-svc }
spec:
  scaleTargetRef: { kind: Deployment, name: booking-svc, apiVersion: apps/v1 }
  minReplicas: 80
  maxReplicas: 500
  metrics:
    - type: Resource
      resource: { name: cpu, target: { type: Utilization, averageUtilization: 60 }}
    - type: Pods
      pods:
        metric: { name: http_requests_per_second }
        target: { type: AverageValue, averageValue: 800 }
  behavior:
    scaleUp:   { policies: [{ type: Percent, value: 100, periodSeconds: 30 }]}
    scaleDown: { stabilizationWindowSeconds: 600 }
```

KEDA scales consumers from Kafka lag (`kafka.lag.consumer_offset` per partition).

## 4. VPA (recommendation mode only)

VPA in recommender mode for sizing guidance; we apply manually on PR after review. Auto-update only on dev.

## 5. Cluster Autoscaler / Karpenter

Karpenter provisions nodes from a Provisioner CRD per pool, mixing instance types, AZs, on-demand vs spot per pool policy. Consolidation enabled — packs pods on fewer nodes during low traffic.

## 6. Ingress + Service Mesh

- Ingress controller: Kong (DB-less) on `edge` namespace, exposed via NLB.
- East-west: Istio (Ambient mesh for stateless, sidecar for compatibility).
- AuthorizationPolicy: deny-all default; allow per source-namespace.
- mTLS STRICT mode.

## 7. Resource Quotas + Limit Ranges

Per namespace:
```yaml
apiVersion: v1
kind: ResourceQuota
metadata: { name: namespace-quota }
spec:
  hard:
    requests.cpu: "1000"
    requests.memory: "2000Gi"
    pods: "1500"
    services: "200"
```

LimitRange enforces min/max per container; prevents pods scheduled with no requests.

## 8. PodDisruptionBudget

PDB per service:
```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
spec:
  minAvailable: 80%
  selector: { matchLabels: { app: booking-svc }}
```

Karpenter respects PDB during consolidation.

## 9. ServiceAccount + IRSA (IAM Roles for SA)

Each service has dedicated SA bound to fine-grained IAM role. No long-lived AWS keys in pods.

## 10. Storage

- **Stateful** services (Kafka, Aerospike, Cassandra) run on dedicated nodes (`taints` + `tolerations`).
- StorageClass `gp3-encrypted` default; `io2-block-express` for DB hot volumes.
- StatefulSets with antiAffinity per AZ; PVCs auto-provisioned.
- Backup: Velero + storage-native snapshots.

## 11. Cert-Manager

- ClusterIssuer Let's Encrypt for external.
- ClusterIssuer internal PKI via Vault for service mesh + workload identities.
- cert-manager renews 30d before expiry.

## 12. Secret Delivery

External Secrets Operator polls Vault → creates K8s Secrets → pods mount as files (preferred over env vars).

## 13. Pod Security

Pod Security Standards: `restricted` namespace label. Means: non-root, read-only root FS, no privileges, drop all capabilities, seccomp `RuntimeDefault`.

## 14. Admission Controllers

- Gatekeeper (OPA) policies: image registry allow-list, no `:latest`, required labels (`app`, `team`, `costCenter`, `dataClass`).
- Kyverno: auto-mutate to inject sidecar config when needed.

## 15. Network Policies

`default-deny-all` per namespace, then:
```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: allow-edge-to-core, namespace: core }
spec:
  podSelector: {}
  ingress:
    - from:
        - namespaceSelector: { matchLabels: { name: edge }}
      ports:
        - { protocol: TCP, port: 8080 }
        - { protocol: TCP, port: 9090 }
```

## 16. Logging Sidecars

Each pod streams JSON to stdout; OTel collector daemonset tails and ships to Loki + Splunk. No sidecar required.

## 17. Cluster Upgrades

- Quarterly minor upgrade.
- Use canary cluster first: green-path traffic 5%, observe 7 days.
- Rolling node replacement; Karpenter respects PDB.
- Test K8s API deprecations via Pluto in CI.

## 18. Multi-Tenant Isolation

Operator portal traffic isolated via dedicated namespace + ingress + rate-limit profile; never colocates with user-facing booking pods.

## 19. CRDs Used

- Argo CD `Application`, `AppProject`
- Argo Rollouts `Rollout`, `AnalysisTemplate`
- Cert-Manager `Certificate`, `ClusterIssuer`
- ExternalSecrets `ExternalSecret`, `SecretStore`
- Strimzi `Kafka`, `KafkaConnector` (only in data-platform cluster)
- Karpenter `Provisioner`, `NodeTemplate`
- KEDA `ScaledObject`, `TriggerAuthentication`
- Istio `VirtualService`, `DestinationRule`, `AuthorizationPolicy`, `PeerAuthentication`

## 20. Cluster Sizing Snapshot (Mumbai)

| Pool | Nodes | Total vCPU | Total RAM |
|---|---|---|---|
| general | 80 | 320 | 640 GB |
| memory-opt | 30 | 120 | 960 GB |
| compute-opt | 20 | 160 | 320 GB |
| pci | 12 | 24 | 48 GB |
| gpu | 8 | 32 | 256 GB + 8×24GB VRAM |

Total ≈ 656 vCPU, 2.2 TB RAM steady; scales to ~1500 vCPU peak.
