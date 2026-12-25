# 22 — AI Recommendation Engine

## 1. Use Cases

| Surface | Goal | Model |
|---|---|---|
| Search re-ranker | Boost trips most likely to convert for this user | Pairwise LambdaMART / Transformer ranker |
| "You may also like" routes | Cross-sell return trip or related route | Item-item collaborative filtering |
| Personalised home feed | Best route options first | Two-tower retrieval + ranking |
| Operator/bus type preference inference | Faster checkout (pre-select preferred) | User profile embedding |
| Fraud risk score (helper to payment) | Block bad actors | XGBoost classifier |
| Dynamic pricing input | Demand prediction | LightGBM regression |

## 2. Architecture

```mermaid
flowchart LR
    subgraph Offline
        BQ[Kafka history → S3 Parquet] --> SP[Spark / Airflow daily training]
        SP --> MR[Model Registry MLflow]
        SP --> FS[Feast Offline Store - S3]
    end
    subgraph Online
        Pred[recommendation-svc] --> FO[Feast Online Store - Redis]
        Pred --> TR[Triton Inference Server]
        TR --> MR
        Search[search-svc] --> Pred
        Booking[booking-svc] --> Pred
    end
    subgraph Realtime
        K[Kafka] --> FL[Flink feature pipelines] --> FO
    end
```

## 3. Feature Store (Feast)

Online store: Redis Cluster (`feast-online`), TTL based.
Offline store: S3 + Parquet, queried with Spark.

Feature views examples:
- `user_30d_route_count` — sum of bookings per (user, route) in trailing 30d.
- `user_avg_ticket_price`
- `route_7d_demand` — booking velocity per route_id last 7d.
- `time_to_departure_mins` — request-time derived.
- `user_operator_affinity` — embeddings 64-dim, refreshed nightly.
- `device_risk_score` — fraud feature, refreshed every 6h.

## 4. Model Lifecycle

| Stage | Tool |
|---|---|
| Data prep | Spark on EMR |
| Training | PyTorch (rankers) / LightGBM (tabular) |
| Tracking | MLflow |
| Validation | offline metrics (NDCG, AUC, recall@k) + statistical significance |
| Deployment | Triton — multiple versions side-by-side |
| Online eval | A/B harness, exposure split via feature flags |
| Monitoring | data drift (Evidently), concept drift, latency, error rate |
| Rollback | flag flip back to previous model version |

## 5. Serving Path

```
search-svc receives query → call recommendation-svc with (user_id, trip_list) gRPC
recommendation-svc:
  - look up online features from Feast
  - assemble feature vector (~120 features)
  - call Triton predict() with model name + version
  - return boost scores per trip
search-svc combines base ES score with personalised boost → final ranking
```

Latency budget for reco call: 25 ms p99. Triton on GPU (g5.xlarge); batching enabled.

## 6. A/B Testing

- Feature flag selects model variant per user (sticky by user_id mod 100).
- Metrics: conversion rate, bookings per session, RPM, refund rate (guardrail).
- Statistical significance threshold and minimum sample size codified; automated rollouts on success.

## 7. Cold-Start Strategy

- New user → use device, location, popular routes for that geo.
- New route → fall back to operator priors + global popularity.

## 8. Training Cadence

- Ranker: nightly retrain on previous 30d data.
- Two-tower retrieval: weekly.
- Fraud model: weekly + on-demand for emerging patterns.
- Demand model: nightly.

## 9. Data Quality

- Schema validation in feature pipelines (Great Expectations).
- Drift detection thresholds → alert + auto-block deployment.
- Bias checks: ensure no operator/route is unfairly suppressed beyond statistical confidence.

## 10. Privacy

- Models trained on **anonymised** user data (user_id → pseudonym).
- No PII in features (no email, phone, name).
- Differential privacy noise considered for highly sensitive aggregates.
- DPDP "delete my data" propagates to feature store via tombstone topic.

## 11. Infrastructure

- Triton Inference Server on EKS with GPU node pool (g5.xlarge, 8 GPUs total).
- gRPC interface.
- Dynamic batching with max-batch-size 32 and max-queue-delay 5ms.
- Health checks + model warmup on rollout.

## 12. Observability

- Per-model latency p50/p99.
- Feature freshness lag (Feast online).
- Prediction distribution shift (KL divergence vs baseline).
- Conversion lift dashboards.

## 13. Failure Modes

| Failure | Behaviour |
|---|---|
| Reco service slow | search-svc applies 25ms timeout, falls back to base ES ranking |
| Triton unavailable | same fallback |
| Feature store down | model serves with imputed defaults |
| Bad model deployed | flag flip + Triton load previous version |

## 14. Why Not LLMs Everywhere?

For ranking and tabular tasks, gradient boosted trees / two-tower nets beat LLMs on latency, cost, and accuracy. We use LLMs only for:
- Support chatbot (multi-turn).
- Review summarisation (per-operator).
- Internal copy generation (templates).

LLM stack: AWS Bedrock (Claude Haiku/Sonnet) with prompt caching, RAG over internal docs in OpenSearch k-NN.

## 15. Roadmap

- Session-aware ranker (transformer over user's recent clicks).
- Cross-modal embeddings (text+structured).
- Cost-aware bidding for sponsored placements.
- Causal modelling for incrementality.
