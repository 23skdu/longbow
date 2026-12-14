# Longbow Roadmap

This project is released under the [Unlicense](https://unlicense.org).


This is the canonical, forward-looking roadmap. It lists **only remaining work**.
Completed milestones are not repeated here; their results are recorded in
[`development/performance.md`](development/performance.md),
[`development/gates.md`](development/gates.md),
[`development/testplan.md`](development/testplan.md), and git history.

Priorities are deliberately narrow:

The previous P0 (encrypt S3/GCS backups and snapshots at rest) and P1 (AWS IAM/EKS role derivation & Pod Identity, end-to-end S3/GCS backup encryption enforcement, TLS/certgen CLI & Helm templates, global-admin crypto posture/rotation API, `LBE2` + FIPS 203 `ML-KEM`/HPKE wrapping, FIPS 204 `ML-DSA` token/OIDC/manifest signing, CNSA 2.0 `SHA-384` integrity, mesh TLS/gossip AEAD, and PQ TLS 1.3 strictness) are complete; see [`security-compliance.md`](security-compliance.md), [`deploy.md`](deploy.md), [`rbac.md`](rbac.md), and [`api.md`](api.md).

- **P0** blocks a release or leaves a shipped kernel/artifact incorrect.
- **P1** closes high-priority production security, cloud identity, or operational gaps.
- **P2** is structural or test-depth work that reduces future risk.

Guardrails are not roadmap items. Always-on RBAC, namespace ACLs, OIDC
Federation, durable secret storage, 100% godoc coverage, 100% package-level
unit/fuzz coverage, the module-size guardrail, and the observability, accuracy,
oracle, search, and soak gates must remain green while this work proceeds.

## P2 — Decompose `internal/store/engine`

The root `internal/store` facade is within budget and all compatibility gates
are green, but `internal/store/engine` still holds 197 production files. The
structural risk remains until that package is split along real domain
boundaries instead of being one large implementation directory behind a
facade.

Deliverables:

- Extract API handlers, RBAC actions, text search, streaming/parquet, and
  control-plane domains into focused subpackages with explicit host interfaces
  that avoid `*VectorStore`/`*Dataset` cycles.
- Move white-box tests with the code they cover and keep the root facade as the
  single compatibility surface for external callers.
- Reduce `internal/store/engine` to the same `<= 50` production-file budget
  used by the other core packages.

Exit criterion: the domain boundaries are real, no public API breaks, and
`make module-size-check` stays green without raising any limit.

## P2 — Deepen thin-package test depth

Every package now has unit and fuzz targets, but several of the newly extracted
packages have low statement coverage: `apihandlers`, `controlplane`,
`streaming`, and `index/ivf`. Presence gates alone do not prove their behaviour.

Deliverables:

- Add behavioural tests for request validation, error mapping, and payload
  round-trips in the thin domain packages (`apihandlers`, `controlplane`,
  `streaming`, `index/ivf`, plus `cluster`, `geo`, `index`, `flight`,
  `store/types`, and command entry points currently below 30% statement coverage).
- Add fuzz seeds that exercise the exported wrapper surface, not just parsing
  helpers.
- Keep package-level godoc, unit, and fuzz presence gates green for every new
  subpackage.

Exit criterion: failures in thin wrappers are caught by fast tests before a
long soak or release build starts.

## P2 — Restore module-size and coverage gates

`make module-size-check` currently reports allowlisted growth and unallowlisted
files above the 800 LOC warning threshold. These are structural debt items, not
license to raise limits.

Deliverables:

- Split oversized allowlisted files (`cmd/tensor-verify/main.go`, `internal/mesh/gossip.go`,
  `internal/metrics/storage_metrics.go`, `internal/simd/simd_amd64.go`,
  `internal/store/types/graph_data.go`, `graph_data_chunks.go`, and
  `serialization.go`) without changing public APIs.
- Split unallowlisted warning files (`cmd/agentsoak/main.go`,
  `internal/store/controlplane/cloud_control_plane.go`, `internal/store/engine/graph_store.go`,
  `multimodal.go`, `store.go`, `store_actions.go`, `internal/store/index/hnsw/sharded_hnsw.go`,
  `internal/store/index/ivf/ivf_flat.go`, `ivf_pq_index.go`, and `internal/store/rbac/rbac.go`).
- Raise statement coverage in packages currently below 30% (`store/streaming`,
  `store/index`, `store/controlplane`, `store/apihandlers`, `store/index/ivf`,
  `store/cluster`, `store/geo`, `store/index/learned`, `cmd/*`, `internal/gpu`)
  without weakening the 30% measured-coverage gate.
- Keep `make module-size-check` and `make coverage-gate` green without changing
  any threshold.

Exit criterion: no module-size failures or warnings and measured coverage remains
at or above the existing gate.

## P2 — Stabilize test execution and race coverage

Deep verification exposed slow and timing-sensitive tests.

Deliverables:

- Give scale/perf tests explicit 30–60 minute timeouts in CI and local scripts.
- Run `go test -race` package-by-package in CI, with longer timeouts for
  `internal/store/engine` and `internal/store/index/hnsw`.
- Keep `WaitForIndexing` bounded but generous enough for `-race` scheduling.
- Re-run `go mod vendor` in CI after dependency updates and fail on drift.
- Preserve and extend the OIDC, RBAC, dataset-security, and backup-encryption
  test gates.

Exit criterion: full `go test -race ./...` and `go test ./...` pass in CI without
manual timeout overrides.

## Deferred and explicitly out of scope

- Publishing `darwin/arm64` OCI images: Docker images are Linux artifacts; the
  supported Apple Silicon paths are native binaries and `linux/arm64` images.
- Reintroducing RBAC bypass flags or unauthenticated soak modes.
- Raising module-size, lint, or coverage thresholds to hide regressions.
- Running the full 24-hour soak on every pull request; use bounded CI variants
  and reserve the long run for release validation.

## Verification artifacts

| Purpose | Reference |
|---|---|
| Quality gates and local verification | [`development/gates.md`](development/gates.md) |
| Performance baselines and hardware results | [`development/performance.md`](development/performance.md) |
| Search-mode and dtype matrix | [`development/testplan.md`](development/testplan.md) |
| Soak thresholds and scenario layout | [`development/soaktestplan.md`](development/soaktestplan.md) |
| Security model and operator setup | [`rbac.md`](rbac.md) |
| Encryption and key management | [`security-compliance.md`](security-compliance.md) |

## Suggested follow-ups from verification

- Keep `go vet ./...` and `gosec ./...` clean; both currently report no issues.
- Run race checks package by package before merge; `./internal/store/engine` requires a 45–60 minute timeout because of 500k/1M scale tests.
- Treat scale tests (`TestHNSWReachabilityAtScale`, `TestHNSWRecallAt10VsBruteForce`) as release/perf tests with explicit 30-minute timeouts rather than default 10-minute package timeouts.
- Re-run `go mod vendor` after any `go.mod` update; `vendor/` is ignored but must stay in sync for `GOFLAGS=-mod=vendor` workflows.
- Train PQ only after `WaitForIndexing` completes; PQ training now takes `pqTrainMu` and hot-path reads use the atomic `pqEnabled` flag.
- Keep `WaitForIndexing` bounded but generous (30s) so predicate and PQ tests do not observe partially indexed data under `-race`.
- SIMD ADC kernels must derive `K` from `len(table)/m` instead of assuming 256-entry codebooks.
