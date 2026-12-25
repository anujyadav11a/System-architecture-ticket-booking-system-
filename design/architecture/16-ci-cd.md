# 16 — CI/CD Pipeline

## 1. Pipeline Stages

```mermaid
flowchart LR
    PR[Pull Request] --> L[Lint + Format]
    L --> U[Unit + Race]
    U --> CT[Contract Tests]
    CT --> IT[Integration testcontainers]
    IT --> SEC[Security Scan]
    SEC --> SBOM[SBOM + Image Sign]
    SBOM --> ECR[Push to ECR]
    ECR --> ARGO[Argo CD detects manifest bump]
    ARGO --> ROLL[Argo Rollout: 10/25/50/100% canary]
    ROLL --> ANL[Analysis Templates SLO check]
    ANL --> PROD[Promoted to prod]
```

## 2. Tooling

| Stage | Tool |
|---|---|
| CI engine | GitHub Actions (self-hosted runners on EKS via ARC) |
| Linting | golangci-lint (revive, gosec, gocyclo, govet, staticcheck) |
| Tests | `go test -race`, `gotestsum` |
| Coverage | `gocov` → SonarCloud, gate 80% on changed lines |
| Contract tests | Pact (consumer-driven) |
| Integration | testcontainers-go (PG, Kafka, Redis, ES) |
| E2E | Playwright + custom Go harness against staging |
| Load | k6 nightly + before release |
| Chaos | Litmus / Chaos Mesh weekly in staging |
| SAST | Semgrep + CodeQL |
| SCA | Snyk + Dependabot |
| Container scan | Trivy + Grype |
| Secret scan | gitleaks + GitHub Advanced Security |
| Signing | cosign (Sigstore), keyless OIDC |
| SBOM | Syft → uploaded to OSS Review Toolkit |
| Image registry | ECR private |
| Deploy | Argo CD + Argo Rollouts |

## 3. Branch Strategy

- `main` — protected, only fast-forward merges from PRs.
- Feature branches: `feat/*`, `fix/*`, `chore/*`.
- Release tags: `vX.Y.Z` cut from `main`.
- Hot-fix branch: `hotfix/vX.Y.Z+1`.

## 4. PR Checks (required)

1. `lint` ✅
2. `unit-test` ✅ (coverage ≥80% on diff)
3. `vet + race` ✅
4. `build` ✅
5. `vuln-scan` ✅ (no critical)
6. `contract-test` ✅
7. `integration-test` ✅
8. `helm-lint + kubeconform` ✅
9. `terraform-plan` posted as PR comment for infra PRs
10. Approvals: 1 required code owner; 2 for changes in `core/`, `payment/`, `wallet/`

CODEOWNERS enforces routing of reviews.

## 5. Build Reproducibility

Go binaries built with:
```
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w -X main.version=$(git rev-parse HEAD)"
```

Docker uses multi-stage with distroless final image. SBOM attached to image manifest.

## 6. Release Train

- Standard release: every Tuesday + Thursday from `main`.
- Hot-fix: ad-hoc, requires VP-Eng sign-off.
- Code freeze: 24h before festival peak (defined calendar).

## 7. Argo CD Setup

- App-of-apps pattern; each environment has a `root` Argo Application that templates child apps.
- Sync waves order: CRDs → secrets → workloads → ingress.
- Auto-sync enabled on `dev`/`staging`; manual sync gate on `prod` (or via release pipeline).

## 8. Argo Rollouts — Canary Recipe

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata: { name: booking-svc }
spec:
  strategy:
    canary:
      canaryService: booking-svc-canary
      stableService: booking-svc-stable
      trafficRouting:
        istio:
          virtualService: { name: booking-svc, routes: [primary] }
      steps:
        - setWeight: 10
        - pause: { duration: 5m }
        - analysis:
            templates: [{ templateName: slo-booking-canary }]
        - setWeight: 25
        - pause: { duration: 5m }
        - setWeight: 50
        - pause: { duration: 10m }
        - setWeight: 100
```

AnalysisTemplate runs PromQL:
```
sum(rate(http_requests_total{service="booking-svc",status=~"5..", canary="true"}[2m])) /
sum(rate(http_requests_total{service="booking-svc", canary="true"}[2m])) < 0.005
```

If fails → automatic rollback.

## 9. Database Migration Pipeline

- Migrations in `db/migrations/` with sqlc/goose.
- CI runs migration up + down on disposable PG instance to verify reversibility.
- Production: a one-shot K8s Job (`pre-install,post-install` Helm hook) runs migrations before deploy proceeds.
- Long migrations gated behind separate "schema-migration" PR with DBA approval.

## 10. Feature Flags

- LaunchDarkly SDK in every service.
- Naming convention: `bk_<area>_<feature>`.
- Rollouts: gradual %, geo, segment.
- All flag changes audited; kill-switch SLA: <30s propagation.

## 11. Secrets in Pipeline

- GitHub Actions secrets stored in GitHub but redacted in logs.
- AWS access via OIDC federation (no static keys).
- Vault tokens issued via ARC runner identity.

## 12. Quality Gates

- Mutation testing on `core/`, `payment/`, `wallet/` (go-mutesting), require ≥40% mutation score.
- Performance regression: every PR runs micro-benchmarks; >5% regression on hot paths blocks merge.

## 13. Rollback Strategy

- **Code rollback** via Argo Rollouts: previous ReplicaSet kept; `kubectl argo rollouts undo` instant.
- **DB rollback** by forward-fix migration; we never run `down` in prod.
- **Feature-flag rollback**: instant.
- **Bad config**: GitOps revert PR auto-applied.

## 14. Pre-Production Smoke

After deploy to `pre-prod`:
1. k6 smoke (5 vu × 2 min) on booking + search.
2. Synthetic booking with test-PSP keys.
3. Contract-test replay.
4. SLO probe.

Failure here halts release.

## 15. Sample GitHub Actions

```yaml
name: ci-booking-svc
on:
  pull_request: { paths: ["services/booking-svc/**", "proto/**"] }
jobs:
  test:
    runs-on: [self-hosted, eks-arc, linux-arm64]
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: { go-version: '1.22' }
      - run: make lint
      - run: make test
      - run: make integration
      - run: trivy fs --exit-code 1 --severity CRITICAL .
      - name: docker build
        run: |
          docker buildx build -t ${{ env.IMG }}:${{ github.sha }} --push --provenance=true .
      - name: cosign sign
        run: cosign sign --yes ${{ env.IMG }}:${{ github.sha }}
```

## 16. Cost & Speed

- Median PR build: 7 min.
- Cached Go module + Docker layers in ARC runner volumes.
- Spot-backed runners on EKS for cost; on-demand for critical pipeline.

## 17. Compliance Trail

Every promotion to prod records:
- Image digest
- Approver (GitHub user)
- Test results JSON
- SBOM
- Signature

Stored in S3 (Object Lock) for 2 years per SOC2.

## 18. Why Argo CD over Flux?

Either is fine; Argo's UI/UX + Argo Rollouts cohesion drove the choice. Multi-tenant `AppProject` model maps cleanly to our team/namespace boundary.
