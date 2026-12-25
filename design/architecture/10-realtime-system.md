# 10 — Real-Time System

## 1. What's Real-Time Here

| Channel | Source | Subscribers | Volume |
|---|---|---|---|
| Live seat-map updates (lock/release) | seat-svc → Kafka `seat.locked/released` | viewers of a trip's seat selection page | ~10K msg/s peak |
| Live bus tracking (GPS) | telematics ingestion → Kafka `bus.location.updated` | passengers/relatives of trips in progress | ~20K msg/s peak |
| ETA updates | trip-svc | passengers/relatives | ~5K msg/s |
| Booking status push | booking-svc | the booker | ~5K msg/s |
| Support chat | support-svc | user + agent | ~500 concurrent |

## 2. Architecture Overview

```mermaid
flowchart LR
    K[Kafka topics] --> RTG[realtime-svc gateway pods]
    RTG -.WebSocket / SSE.- Clients
    Clients --> ALB[ALB / NLB]
    ALB --> RTG
    RTG <--> RD[Redis Cluster pub/sub + presence]
    RTG --> M[Prometheus metrics]
```

**realtime-svc** is a stateless-ish Go gateway. It owns long-lived TCP connections from clients and forwards events. State (subscriptions, presence) lives in Redis so any pod can answer.

## 3. Why Both WebSocket and SSE?

| Protocol | Use case | Pros | Cons |
|---|---|---|---|
| **WebSocket** | Mobile apps, web app authenticated sessions | Bidirectional, low overhead | Stateful, harder LB |
| **SSE** | Public seat-map page (anonymous), low-trust networks | Plain HTTP, firewall-friendly, auto-reconnect | One-way |
| **Long polling** | Last-resort fallback (10% of users behind corporate firewalls) | Works anywhere | Higher cost |

The client SDK negotiates from best (WS) → SSE → long-polling automatically.

## 4. Connection Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API Gateway
    participant R as realtime-svc pod
    participant RD as Redis
    participant K as Kafka consumer

    C->>A: HTTP Upgrade → /v1/ws?token=jwt
    A->>R: route by user_id hash (sticky)
    R->>R: validate JWT (offline JWKS)
    R->>RD: HSET conn:{conn_id} user=..., pod=..., started_at
    R-->>C: 101 Switching Protocols
    C->>R: {action:"subscribe", topic:"seatmap:trip:T123:2026-05-20"}
    R->>RD: SADD sub:T123:2026-05-20 conn_id
    R->>RD: SUBSCRIBE seat.update.T123  (one subscription per pod, multiplexed)
    K-->>R: msg trip=T123
    R->>RD: PUBLISH seat.update.T123 payload
    RD-->>R: msg
    R-->>C: WS frame {type:"seat_update", ...}
```

## 5. Sharding & Stickiness

- LB tier: AWS NLB with `client_ip` stickiness (TCP-level). Backend ALB then uses `cookie`-based stickiness from the WS upgrade handshake.
- Pod consistent hashing on `user_id` keeps a user's reconnects on the same pod when possible — preserves message ordering.
- Maximum 50K connections per pod (c6g.xlarge), 20 pods per AZ → 1M per region.

## 6. Pub/Sub Backbone

For low-latency fanout we use **Redis pub/sub** between pods (not Kafka, which is durable but adds 5-50ms). Kafka is the producer side; a Redis adapter inside the realtime-svc pod consumes Kafka and re-publishes locally:

```
Kafka → consumer (in realtime pod) → Redis publish → all subscribed pods → fanout to clients
```

We deliberately accept **best-effort delivery** for realtime — a missed seat-update is fixed by the next periodic snapshot.

## 7. Presence

Stored in Redis sorted-set per user: `presence:user:{user_id}` with members = `conn_id`, score = epoch ms. Heartbeats every 30s update the score; entries older than 90s pruned.

Used by support-svc to know "is the user online now?" and to push outage notifications.

## 8. Backpressure

Per-connection bounded outbound buffer (default 1024 messages). On overflow:

- Critical message (booking_status) → block briefly with 100ms timeout then drop oldest non-critical.
- Non-critical (location/eta) → drop oldest first.

Client SDK reacts to the `seq` gap and requests a snapshot via REST.

## 9. Snapshot + Delta Pattern

For seat-map and bus location, the client first calls a REST endpoint to fetch the **current snapshot**, then subscribes to the WS topic for deltas.

```
GET  /v1/trips/{trip_id}/seatmap                  → snapshot + seq
WS   subscribe seatmap:trip:{trip_id}              → deltas with seq+1, seq+2, ...
```

If client detects gap, it re-fetches snapshot. This pattern means we never need to replay long histories on reconnect.

## 10. Auth on Long-Lived Connections

- Token validated on upgrade.
- Periodic re-auth: server pushes `auth_required` at 50m → client refreshes JWT → server validates → 24h max.
- Revocation: server subscribes to `auth.revoke` Redis channel; closes any matching connection within 500ms.

## 11. Public (anonymous) Seat-Map View

We let users view a trip's seat-map without login (helps SEO + conversion). For anonymous viewers we use **SSE only** (read-only), no presence, and rate-limit per IP. Authenticated viewers get WS with subscribe-anything (within their authz).

## 12. Cross-Region

Each region has its own realtime-svc cluster. Kafka MirrorMaker replicates relevant topics. A user pinned to ap-south-1 will not be served by ap-southeast-1 pods unless the entire region fails over — keeping latency local.

## 13. Failure Modes

| Failure | Impact | Mitigation |
|---|---|---|
| Pod crash | Connections drop | Client SDK reconnects with exponential backoff (≤30s) |
| Redis cluster partition | Cross-pod fanout pauses | Each pod still serves its own Kafka-consumed events, slightly inconsistent until heal |
| Kafka lag | Stale realtime data | Realtime is best-effort; correctness via snapshot endpoint |
| Storm of reconnects (after outage) | Stampede on auth + Redis | "Reconnect-storm dampener" — server sends `retry-after-jitter` directive |

## 14. Observability

Metrics:
- `realtime_connections_total{region,az}`
- `realtime_messages_sent_total{type}`
- `realtime_messages_dropped_total{reason}`
- `realtime_handshake_duration_seconds`
- `realtime_kafka_lag_messages{topic}`

Each connection emits one trace span per session for sampled debugging.

## 15. Capacity Plan

| Region | Pods | Mem | Connections | Headroom |
|---|---|---|---|---|
| ap-south-1 | 60 | 8GB each | 1M | 2× peak |
| ap-southeast-1 | 30 | 8GB | 500K | 2× peak |

Autoscaling: HPA on `connections_per_pod > 30K` + CPU > 60%.

## 16. Wire Protocol

Lightweight JSON for v1; protobuf-over-WS for v2 (mobile apps already protobuf for gRPC, reuse codec).

```json
// inbound
{"id":"a1","action":"subscribe","topic":"seatmap:trip:T123:2026-05-20"}
// outbound
{"id":"a1","event":"seat_update","seq":42,"data":{"trip_id":"T123","seat_no":"L7","state":"BOOKED"}}
```

## 17. Why Not MQTT / NATS / SignalR?

| Considered | Rejected because |
|---|---|
| MQTT | Useful for IoT; overkill for our app traffic; QoS complexities |
| NATS JetStream | Strong option but adds another data plane; we already have Kafka + Redis |
| SignalR | .NET-centric; Go ecosystem weaker |
| Centrifugo | Solid OSS but trades flexibility for opinionatedness; we want native Go |

## 18. Edge: WebRTC for Voice Support

For voice/video customer support, we use a third-party (Twilio Voice/Vonage) and only push event signals through realtime-svc. We do not run a media server in-house.
