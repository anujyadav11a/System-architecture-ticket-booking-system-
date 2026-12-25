# 13 — Observability

## 1. The Three Pillars + One

| Pillar | Tech | Purpose |
|---|---|---|
| Metrics | Prometheus + Thanos | counters, gauges, histograms; long-term storage in S3 |
| Logs | Loki (warm, 30d) → S3 (cold, 1y) | structured JSON logs |
| Traces | Tempo + OTel Collector | end-to-end request flow |
| **Profiles** | Pyroscope | continuous CPU/memory profiling per service |

All shipped via **OpenTelemetry Collector** sidecar (or daemonset for tracing, sidecar for metrics push).

## 2. Logging Standard

Every service uses `zerolog` or `slog` with this baseline:

```json
{
  "ts": "2026-05-14T18:32:11.214Z",
  "level": "info",
  "service": "booking-svc",
  "version": "1.42.3",
  "env": "prod",
  "region": "ap-south-1",
  "pod": "booking-svc-7d8f-x9k2",
  "trace_id": "b9a1...",
  "span_id": "f23c...",
  "msg": "booking confirmed",
  "user_id": "u_abc",
  "booking_id": "b_xyz",
  "duration_ms": 87
}
```

Rules:
- No raw PII; use redactor.
- `level=info` for happy path, `warn` for retryable failures, `error` for actionable.
- Sample debug logs at 0.1% in prod, 100% in staging.
- Logger built once, passed via `context.Context`.

## 3. Metrics — RED & USE

### 3.1 RED (per service)

Each service emits:
- **Rate**: `http_requests_total{service,route,method,status}`
- **Errors**: `http_request_errors_total{...}`
- **Duration**: `http_request_duration_seconds_bucket{...}` (le-buckets)

Plus gRPC equivalents `grpc_server_handled_total{...}`.

### 3.2 USE (per resource)

For DBs, Kafka, Redis: utilization, saturation, errors. Exporters per system push to Prometheus.

### 3.3 Custom domain metrics

- `booking_initiated_total{region}`, `booking_confirmed_total`, `seat_lock_failed_total{reason}`
- `payment_success_rate{psp,method}` recording rule
- `cache_hit_total{cache,key_class}`

## 4. SLOs & Error Budgets

| Service | SLI | SLO | Budget |
|---|---|---|---|
| seat-svc LockSeats | success rate | 99.99% | 4.32 min/month |
| booking-svc init | p99 latency < 300ms | 99% time | — |
| booking-svc confirm | success rate | 99.95% | 21.6 min/month |
| payment-svc | success rate (excluding bank declines) | 99.9% | 43.2 min/month |
| search-svc | p99 < 150ms | 99% time | — |
| notification-svc | delivery within 60s | 99% | — |

Error budgets feed into Sloth-generated burn-rate alerts (multi-window multi-burn-rate per Google SRE workbook).

## 5. Alerting

- Tier-0 alerts (booking, payment) — page on-call via PagerDuty, < 5m response.
- Tier-1 — paging during business hours.
- Tier-2 — ticket only.

Alert routing keyed by service-owner team via OpsGenie/Slack.

Burn-rate examples:
```
14.4 * 5m budget consumed → page (very fast burn)
6 * 1h budget consumed → page
1 * 6h budget consumed → ticket (slow burn)
```

## 6. Tracing

- OTel SDK in every Go service.
- Sampling: head-based 1% in prod, plus tail-sampling for any trace containing an error or > p95 latency.
- Span attributes: standardised semantic conventions + `user.id` (hashed), `booking.id`.
- Mandatory propagation: gRPC, HTTP, Kafka headers (`traceparent` + `tracestate`), DB query comments (`/* trace_id=... */`).

We can pull "the trace of a specific booking_id" via Tempo's TraceQL:
```
{ resource.service.name="booking-svc" && booking.id="b_xyz" }
```

## 7. Profiling

Pyroscope continuous profiles every pod every 30s. Useful for "this service is slow at 4am" — diff profiles over time.

## 8. Synthetic Monitoring

- 8 geo-distributed probes (AWS CloudWatch Synthetics + custom k6 cron) hitting `/healthz`, search, booking initiation (in test-mode).
- Failure → critical alert if 3 of 8 probes fail.

## 9. Dashboards

Mandatory per service:
1. RED summary
2. SLO burn-down
3. Top errors (last 5m)
4. p50/p99 latency by endpoint
5. Dependency health (DB, Kafka lag, cache hit-rate)
6. Cost panel (estimated compute + storage)

Plus business dashboards: GMV/hour, conversion funnel, refund rate.

## 10. Log → Metrics, Logs → Traces

- Loki rules synthesise metrics from log patterns (e.g. count of `level=error`).
- Trace IDs in logs allow click-through Loki → Tempo.
- Exemplars on Prometheus histograms link metrics → traces in Grafana.

## 11. Cardinality Discipline

Forbidden labels: user_id, booking_id, IP. We get rate by aggregating.
Allowed high-cardinality: route, operator_id (5K), endpoint (~200).
Watchdog: weekly job lists top-cardinality metrics, alerts > 100K series.

## 12. Audit & Compliance Logs

Separate pipeline:
- `audit.events` Kafka topic → S3 Object Lock (WORM) → Athena for queries.
- Retention 7 years (financial); access logged.

## 13. Cost Controls for Telemetry

| Lever | Impact |
|---|---|
| Sampling traces at 1% (tail-sampling on errors) | 50× cost reduction vs 100% |
| Log retention 30d hot, S3 cold | 80% cheaper |
| Prometheus remote-write to Thanos S3 | unlimited retention at S3 cost |
| Drop debug logs at ingest in prod | 60% log volume reduction |

## 14. Tooling

| Tool | Why |
|---|---|
| Grafana (single pane) | dashboards across metrics/logs/traces/profiles |
| Prometheus + Thanos | metrics + global query + long retention |
| Loki | logs at scale, label-based |
| Tempo | distributed tracing, integrates with Grafana exemplars |
| Pyroscope | continuous profiling |
| PagerDuty | paging + incident response |
| Slack | secondary notifications |
| Statuspage | external customer-facing status |

## 15. Runbooks

Every alert has a runbook URL in its annotation. Runbooks are markdown in `infra/runbooks/` repo, mirrored to Confluence.

## 16. Game Days

Quarterly: planned chaos exercises against staging clones of prod traffic. Inject Kafka broker death, Redis failover, DB failover. Validate on-call SLA.
