# 26 — Go Monorepo Structure

## 1. Why Monorepo

- Single source of truth for shared protobuf, libraries, infrastructure.
- Cross-service refactors atomic.
- Easier ownership boundaries via CODEOWNERS + per-folder OWNERS files.
- Build tooling (Bazel or Mage + `go.work`) supports incremental builds.

We use **`go.work` workspaces** + Mage tasks + a thin Bazel layer for big-bang builds. (Pure Bazel was considered; team velocity won.)

## 2. Top-Level Layout

```
redbus/
├── README.md
├── go.work
├── go.work.sum
├── Makefile                  # umbrella; per-service Makefiles too
├── Magefile.go               # build/test/deploy automation
├── .github/
│   ├── workflows/
│   ├── CODEOWNERS
│   └── ISSUE_TEMPLATE/
├── proto/                    # shared protobuf — gRPC + events
│   ├── booking/v1/*.proto
│   ├── payment/v1/*.proto
│   ├── seat/v1/*.proto
│   ├── search/v1/*.proto
│   ├── notification/v1/*.proto
│   ├── events/                # event envelopes per topic
│   └── buf.yaml + buf.gen.yaml
├── pkg/                      # shared, importable libraries
│   ├── auth/                 # JWT verify, scopes
│   ├── cache/                # singleflight, lru, redis client wrapper
│   ├── config/               # viper-based loader
│   ├── db/
│   │   ├── pgx/              # pgxpool + tx helpers
│   │   ├── cassandra/        # gocql wrapper
│   │   ├── aerospike/
│   │   └── migrate/
│   ├── http/                 # chi/gin shared middleware
│   ├── grpc/                 # interceptors: auth, tracing, rate-limit, metrics
│   ├── kafka/                # franz-go wrapper, outbox relay client
│   ├── observability/        # otel init, slog wrappers, prom metrics
│   ├── outbox/               # transactional outbox helpers
│   ├── retry/                # backoff + jitter
│   ├── ratelimit/            # client-side limiter
│   ├── ids/                  # ulid, snowflake, pnr generator
│   ├── crypto/               # KMS envelope, hashing
│   ├── feature/              # LaunchDarkly client + local fallback
│   ├── opa/                  # OPA SDK wrapper
│   └── testkit/              # test helpers, fakes, builders
├── services/
│   ├── auth-svc/
│   ├── user-svc/
│   ├── search-svc/
│   ├── inventory-svc/
│   ├── seat-svc/
│   ├── booking-svc/
│   ├── payment-svc/
│   ├── wallet-svc/
│   ├── notification-svc/
│   ├── review-svc/
│   ├── operator-svc/
│   ├── admin-svc/
│   ├── analytics-svc/
│   ├── pricing-svc/
│   ├── route-svc/
│   ├── trip-svc/
│   ├── realtime-svc/
│   ├── recommendation-svc/
│   └── support-svc/
├── platform/                 # shared platform pieces
│   ├── outbox-relay/
│   ├── webhook-receiver/
│   ├── cron-runner/
│   ├── bulk-export-svc/
│   └── idempotency-svc/
├── deployments/
│   ├── helm/                 # charts/<service>/...
│   └── k8s/                  # raw manifests for bootstrap
├── gitops/                   # Argo CD apps (per env)
│   ├── dev/
│   ├── staging/
│   └── prod/
├── infra/
│   ├── terraform/            # modules + envs
│   ├── runbooks/             # markdown
│   └── kafka-topics/         # declarative topic defs (Strimzi/MSK)
├── tests/
│   ├── e2e/
│   ├── load/
│   ├── contract/
│   └── chaos/
├── tools/                    # dev tools (linter configs, codegen, etc.)
└── docs/
    ├── architecture/         # this set of docs
    ├── adrs/                 # ADRs
    ├── runbooks/
    └── guides/
```

## 3. Per-Service Layout (Hexagonal/Clean)

```
services/booking-svc/
├── README.md
├── go.mod
├── cmd/
│   └── booking-svc/
│       └── main.go           # wiring
├── internal/
│   ├── domain/
│   │   ├── booking/          # entities, value objects, domain events
│   │   ├── policy/           # cancellation policy etc.
│   │   └── errors.go
│   ├── application/          # use-cases / orchestration
│   │   ├── initiate.go
│   │   ├── confirm.go
│   │   ├── cancel.go
│   │   └── ports.go          # interfaces (Pricing, Seat, Payment, Outbox, Clock)
│   ├── adapters/
│   │   ├── grpc/             # gRPC server (transport)
│   │   ├── rest/             # REST handlers (transport)
│   │   ├── pg/                # postgres repos
│   │   ├── kafka/             # producers + consumers
│   │   ├── grpcclients/       # seat-svc, payment-svc clients
│   │   └── outbox/            # outbox writer
│   ├── saga/                  # saga runner
│   └── config/                # env-bound config
├── api/
│   └── openapi.yaml
├── deployments/
│   └── helm/                  # values, chart override
├── migrations/                # SQL migrations
├── scripts/                   # local-dev scripts
├── test/
│   ├── integration/
│   └── load/
└── Makefile
```

Hexagonal rules:
- `internal/domain` has zero external imports beyond stdlib.
- `internal/application` depends on `domain` + ports interfaces.
- `adapters/*` implement the ports.
- Wiring is in `cmd/`.

## 4. Protobuf Strategy

- All `.proto` files live in `/proto`.
- Generated code committed to `/proto/gen/go` (faster CI; reviewable diffs).
- `buf lint` + `buf breaking` gate every PR.
- Per-domain packages: `redbus.booking.v1`, `redbus.payment.v1`, …

`buf.gen.yaml`:
```yaml
version: v1
plugins:
  - plugin: buf.build/protocolbuffers/go
    out: proto/gen/go
    opt: paths=source_relative
  - plugin: buf.build/grpc/go
    out: proto/gen/go
    opt: paths=source_relative,require_unimplemented_servers=false
  - plugin: buf.build/grpc-ecosystem/grpc-gateway
    out: proto/gen/go
    opt: paths=source_relative,allow_repeated_fields_in_body=true
  - plugin: buf.build/grpc-ecosystem/openapiv2
    out: proto/gen/openapi
```

## 5. `go.work`

```
go 1.22

use (
    ./pkg/auth
    ./pkg/cache
    ./pkg/config
    ./pkg/db/pgx
    ./pkg/grpc
    ./pkg/http
    ./pkg/kafka
    ./pkg/observability
    ./pkg/outbox
    ./services/auth-svc
    ./services/booking-svc
    ./services/payment-svc
    ...
)
```

Pros: incremental builds, local edits across modules without `replace` directives.

## 6. CODEOWNERS

```
/services/booking-svc/    @redbus/booking-team
/services/payment-svc/    @redbus/payments-team
/services/seat-svc/       @redbus/inventory-team
/proto/payment/           @redbus/payments-team @redbus/architecture
/infra/                   @redbus/platform
/.github/                 @redbus/platform
```

## 7. Per-Service Makefile (template)

```Makefile
.PHONY: build test integration lint run docker

APP := booking-svc
PKG := github.com/redbus/services/$(APP)
VERSION ?= $(shell git rev-parse --short HEAD)

build:
	go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/$(APP) ./cmd/$(APP)

test:
	go test -race -coverprofile=coverage.out ./...

integration:
	go test -tags=integration -race ./test/integration/...

lint:
	golangci-lint run ./...

run:
	go run ./cmd/$(APP)

docker:
	docker buildx build --platform=linux/arm64 -t $(APP):$(VERSION) -f Dockerfile .
```

## 8. Dockerfile (multi-stage, distroless)

```Dockerfile
# syntax=docker/dockerfile:1.6
FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.work go.work.sum ./
COPY pkg/ pkg/
COPY proto/gen/ proto/gen/
COPY services/booking-svc/ services/booking-svc/
ENV CGO_ENABLED=0
ARG VERSION
RUN --mount=type=cache,target=/go/pkg/mod \
    cd services/booking-svc && \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/booking-svc ./cmd/booking-svc

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /out/booking-svc /booking-svc
USER nonroot:nonroot
ENTRYPOINT ["/booking-svc"]
```

## 9. Module Boundaries

- `pkg/*` modules are versioned via tags, semver. Services pin `pkg` via `go.work` for local dev, `require` for releases.
- No service imports another service's `internal/` package — communication is via proto/gRPC.

## 10. Code Generation Hooks

- `make generate` runs:
  - `buf generate`
  - `sqlc generate`
  - `mockery` for testify mocks
  - `oapi-codegen` for any REST that's OpenAPI-first
- Generated files committed; CI verifies `go.work` + `git diff` is clean post-generate.

## 11. Branching & Commits

- Conventional Commits (`feat:`, `fix:`, `chore:`, `refactor:`).
- Squash-merge to `main`.
- Auto-bump service version in `cmd/<svc>/version.go` via release script.

## 12. Build Performance

- Go build caches mounted in CI runners.
- `go test -count=1 -p=$(nproc) ./...`.
- Service-scoped CI: only services whose paths changed are tested (with shared pkgs as transitive triggers).
- Bazel layer (optional) for incremental builds; default uses Mage.

## 13. ADRs

Architecture Decision Records in `/docs/adrs/`. Numbered, immutable, with status (Proposed/Accepted/Deprecated). Examples:
- `ADR-001-go-monorepo.md`
- `ADR-002-event-driven-architecture.md`
- `ADR-003-aerospike-for-hot-inventory.md`
- `ADR-004-cassandra-lwt-for-seat-confirm.md`

## 14. Why Not Polyrepo?

Polyrepo creates:
- Drift in shared libs.
- Cross-cutting refactors are 30-PR exercises.
- Versioning hell on proto contracts.

Monorepo cost: CI sophistication. We accept it; ROI is huge for a multi-team org.

## 15. Sharing Across Languages

- `proto/` includes Java/Python codegen for select services that touch JVM/Python (Flink, ML).
- `infra/runbooks/` accessible to all teams.
- We do not enforce a single language; we strongly prefer Go for backend services.
