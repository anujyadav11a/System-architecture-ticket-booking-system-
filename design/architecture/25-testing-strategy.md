# 25 — Testing Strategy

## 1. Test Pyramid

```
            ┌──────────────────────┐
            │   E2E (Playwright)   │  ← few, slow, critical paths
            ├──────────────────────┤
            │   Contract (Pact)    │
            ├──────────────────────┤
            │ Integration (testcontainers) │
            ├──────────────────────┤
            │  Unit + race detector│  ← thousands, fast
            └──────────────────────┘
```

Targets:
- ≥80% line coverage on changed lines (CI gate).
- ≥40% mutation score on `core/`, `payment/`, `wallet/`.
- 100% of public APIs have contract tests.
- 100% of saga compensations covered by integration tests.

## 2. Unit Tests

- Go standard `testing` + `testify/assert`.
- Table-driven tests required for any function with branching.
- `go test -race` mandatory.
- Time + uuid + clock injected to make tests deterministic.

Example pattern for handler:
```go
func TestInitiateBooking(t *testing.T) {
    cases := []struct {
        name string
        req  *pb.InitiateBookingReq
        mock func(*mocks.SeatService, *mocks.PricingService)
        want *pb.InitiateBookingResp
        err  string
    }{...}
    for _, tc := range cases {
        t.Run(tc.name, func(t *testing.T) {
            ss := mocks.NewSeatService(t); ps := mocks.NewPricingService(t)
            tc.mock(ss, ps)
            h := booking.NewHandler(ss, ps, fakeClock, fakeUUID, slog.Default())
            got, err := h.Initiate(ctx, tc.req)
            if tc.err != "" { require.ErrorContains(t, err, tc.err); return }
            require.NoError(t, err)
            require.True(t, proto.Equal(tc.want, got))
        })
    }
}
```

## 3. Integration Tests (testcontainers)

Each service has `internal/integration_test.go` spinning up:
- Postgres
- Redis
- Kafka (Redpanda for speed)
- Mock PSP server (custom)
- ES (when needed)

Tests interact via the service's public APIs (gRPC + REST) to maximise realism.

Time budget: < 10 min per service in CI.

## 4. Contract Tests (Pact)

- Producers publish contracts; consumers verify against published contracts.
- Pact broker runs in `platform` namespace.
- Pipeline gates promotion only when consumer + producer contracts compatible.

## 5. End-to-End

- Playwright covers consumer web: search → book → pay (test PSP) → cancel → refund.
- Mobile E2E via Appium (selected critical flows).
- Run nightly + before release.

## 6. Load Testing (k6)

- Scripts in `tests/load/`:
  - `search_storm.js` — 50K rps search.
  - `booking_funnel.js` — 5K bookings/sec mix.
  - `seat_lock_contention.js` — 10K rps to same trip.
- Run weekly against staging mirror.
- Output to k6 Cloud or InfluxDB + Grafana.

Acceptance criteria: SLOs unchanged + no error budget burn.

## 7. Chaos Engineering

Tools: Litmus + Chaos Mesh. Catalogue:
- Pod kill (5% / 30% / 50%).
- Network packet loss / latency injection.
- Kafka broker stop.
- Redis primary failover.
- DB failover via Aurora reboot.
- DNS failure injection on a downstream.

Weekly in staging; quarterly game-day on prod-mirror.

## 8. Property-Based Tests

- `gopter` or `rapid` for invariants.
- Critical examples:
  - Wallet ledger invariant: random sequences of debit/credit produce zero net.
  - Seat-lock state machine: any sequence of (lock, extend, release, confirm) never yields two confirmed bookings on same seat.
  - Idempotency: replaying any prefix of API calls yields same final state.

## 9. Fuzz Testing

- `go test -fuzz=Fuzz` for input parsers (PNR generator, query string parser, webhook signature verifier).

## 10. Static Analysis

- `golangci-lint` with strict configuration.
- `staticcheck`, `gosec`, `gocritic`, `revive`, `errcheck`, `ineffassign`, `unconvert`.
- `nilaway` for nil-deref discovery.

## 11. Database Tests

- Migration up + down roundtrip on disposable PG instance.
- `pg_repack`/`pt-osc` rehearsal for breaking migrations.
- Index usage validated by `EXPLAIN ANALYZE` snapshot tests.

## 12. Performance Regression

Microbenchmarks (`testing.B`) on hot paths:
- Lock acquisition.
- PNR generation.
- Saga step execution.
- ES query builder.

CI fails build if any hot benchmark regresses > 5%.

## 13. Security Tests

- OWASP ZAP nightly against staging.
- Burp Suite manual quarterly.
- Dependency vuln scans on every PR.
- Secret-scan on every commit.

## 14. Compliance Tests

- DPDP / GDPR: integration tests verify user-delete propagates within SLA.
- PCI: scope verification tests + ASV scans.
- Audit-log tamper test: any modification to S3 Object-Lock object must fail.

## 15. Resilience Patterns Covered

| Pattern | Test |
|---|---|
| Circuit breaker | inject 50% errors → breaker opens → downstream protected |
| Retry with jitter | log analyses show backoff distribution |
| Bulkhead | unrelated pool unaffected by hot pool exhaustion |
| Timeout | downstream sleep > timeout → propagation handled |
| Graceful shutdown | pre-stop hook drains in-flight (verified with k6 traffic during rolling) |

## 16. Test Data

- Synthetic generators for users, trips, bookings, payments.
- Anonymised prod snapshots (PII scrubbed via Faker) into staging.
- "Golden test data" set for stable assertions.

## 17. Quality Dashboards

- Coverage trend per service.
- Flake rate per test.
- Mutation score on financial modules.
- Mean time to recovery from broken CI.

## 18. Anti-Patterns Banned

- Shared mutable state in tests (parallelism breaks).
- `sleep` for synchronisation → use channels / poll with timeout.
- Hitting real PSP from tests (we run a faithful mock service).
- Testing the framework rather than business logic.

## 19. Why Not Buy a Test Mgmt Platform?

For unit/integration we rely on Go's tooling. We use TestRail for QA-managed manual test cases on release candidates. The ROI of fully buying a platform diminishes once CI is fast and reliable.

## 20. Sample Flake Rate Target

< 0.5% flake rate; offenders are auto-quarantined and assigned a Jira within 24h.
