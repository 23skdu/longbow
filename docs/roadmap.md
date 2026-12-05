# Longbow Roadmap

This is the canonical, forward-looking roadmap. It lists **only remaining work**.
Completed milestones are not repeated here; their results are recorded in
[`development/performance.md`](development/performance.md),
[`development/gates.md`](development/gates.md),
[`development/testplan.md`](development/testplan.md), and git history.

Priorities are deliberately narrow:

The previous P0 (encrypt S3/GCS backups and snapshots at rest) is complete; see `security-compliance.md` and `deploy.md`.

- **P0** blocks a release or leaves a shipped kernel/artifact incorrect.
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

## P2 — Migrate cryptography, backups, transport, and identity to NIST PQC

Longbow currently relies on classical asymmetric primitives (`RSA-2048`, `ECDSA`,
`ECDH`/`X25519`) in TLS, OIDC/JWT validation, S3/GCS KMS transport, and token
generation, alongside SHA-256 integrity hashes and unencrypted internal cluster
paths. Go 1.27 ships native FIPS 203 (`crypto/mlkem`), FIPS 204 (`crypto/mldsa`),
hybrid HPKE (`crypto/hpke`), TLS 1.3 hybrid key exchange (`X25519MLKEM768`,
`SecP256r1MLKEM768`, `SecP384r1MLKEM1024`), `crypto/hkdf`, and `crypto/sha3`,
enabling an incremental transition to NIST Post-Quantum Cryptography (PQC) and
CNSA 2.0 baselines without external C dependencies.

Planning phases and deliverables:

1. **Close classical wiring gaps and harden symmetric key handling (`internal/storage`, `internal/security`, `internal/store/engine`)**:
   - Wire `S3Backend.WriteSnapshotFile` to forward configured `ServerSideEncryption`,
     `SSEKMSKeyId`, and `BucketKeyEnabled` headers on `PutObjectInput`, and update
     `NewSnapshotBackendForURI` and `DiskVectorStore` tiered `RemoteStorage` offload to
     wrap `s3://` and `gs://` targets in `EncryptedSnapshotBackend` / `EncryptedRemoteStorage`
     when `DefaultCipherEngine()` is active.
   - Allow `provider: "vault"` in `storage.EncryptionConfig.Validate()` so
     `VaultTransitKeyProvider` is selectable from `LONGBOW_*` config; replace the
     unsalted `sha256.Sum256` passphrase KDF in `NewLocalKeyProviderFromSecret` with
     `crypto/hkdf` (SHA-384) for high-entropy keys and `crypto/pbkdf2` for
     passphrases; zeroize cached/unwrapped DEKs on close/rotation; and encrypt
     `secrets.FileStore` records at rest when encryption is enabled.
   - Fix unsigned token serialization in `security.TokenGenerator` and replace
     hardcoded `insecure.NewCredentials()` internal gRPC connections (`PeerReplicator`,
     `FlightClientPool`, `internal/mesh/sync`) and unauthenticated UDP `mesh.Gossip`
     traffic with authenticated TLS/AEAD channels.

2. **Introduce `LBE2` streaming envelopes and FIPS 203 ML-KEM / HPKE key wrapping for S3 and GCS backups (`internal/storage`, `internal/security`)**:
   - Version `CipherEngine` from `LBE1` to `LBE2` supporting chunked streaming
     `AES-256-GCM` AEAD (removing full-object `io.ReadAll` buffering in
     `EncryptedRemoteStorage`) and algorithm-agile envelope headers (`cipher_id`,
     `kem_id`, `kdf_id`, `aad_version`).
   - Add an `MLKEMKeyProvider` / hybrid escrow wrapper using `crypto/mlkem`
     (`ML-KEM-768` / `ML-KEM-1024`) and `crypto/hpke` (`MLKEM768X25519`,
     `MLKEM1024P384` with `HKDFSHA384` and `AES256GCM`) so S3/GCS backup DEKs can be
     wrapped against Harvest-Now-Decrypt-Later (HNDL) threats under Longbow-owned
     hybrid public keys in addition to cloud KMS (AWS SSE-KMS / GCP CMEK).
   - Extend `SnapshotManifest`, `BackupMetadata`, `RestoreVerificationReport`, and
     `MigrateRemoteObjectToEncrypted` / `ReencryptRemoteObject` to attest PQC
     envelope metadata and support offline `LBE1` -> `LBE2` re-wrapping/migration
     while keeping `LBE1` readable for existing backups.

3. **Enforce hybrid PQC TLS 1.3 across gRPC, HTTP, cloud SDKs, and mesh (`internal/security/tls.go`, `internal/mesh`, `client/`)**:
   - Default `TLSMinVersion` to TLS 1.3 (`tls.VersionTLS13`) for PQC-strict profiles,
     configure `CurvePreferences` prioritizing `tls.X25519MLKEM768`,
     `tls.SecP256r1MLKEM768`, and `tls.SecP384r1MLKEM1024` across `CertReloader`,
     `BuildClientTLSConfig`, `discovery_k8s.go`, and shared `http.Transport`
     instances (`S3Backend`, `GCSBackend`, Vault, AWS/GCP Secrets, `OIDCManager`),
     and fail closed on classical-only handshakes when `LONGBOW_PQC_STRICT=true`.
   - Export Prometheus telemetry tracking negotiated TLS `CurveID` / hybrid KEM
     adoption and certificate rotation without connection drops.

4. **Adopt FIPS 204 ML-DSA signatures and CNSA 2.0 / SHA-384+ integrity (`crypto/mldsa`, `crypto/sha3`, `internal/security/`, `internal/store/`)**:
   - Sign `SnapshotManifest` archives, remote backup manifests, audit log
     checkpoints, and internal session tokens using `crypto/mldsa` (`ML-DSA-65` /
     `ML-DSA-87`, or dual ECDSA + ML-DSA where classical verification is still
     required).
   - Upgrade integrity digests (`BackupManager`, `SnapshotManifest.FileChecksums`,
     `MerkleTree`, `computeReplicationChecksum`, and salted HMAC/SHA-384 RBAC API key
     digests) from `SHA-256` to `SHA-384` / `SHA3-384` (`>= 192-bit` quantum
     collision security).
   - Extend `OIDCManager.allowedAlgs` and JWKS key parsing to accept PQC JOSE
     signing algorithms alongside `RS256`/`ES256`, and add X.509 PQC certificate
     support (`FIPS 204` `ML-DSA` / `FIPS 205` `SLH-DSA`) as `crypto/x509` and cloud
     PKI/KMS providers ship standardized OIDs.

5. **PQC verification, performance benchmarking, and release gates (`tests/`, `scripts/`, `docs/`)**:
   - Add round-trip, downgrade-rejection, AAD-tamper, and fuzz tests for `LBE1`/`LBE2`
     migration, `ML-KEM`/`HPKE` DEK wrapping, `ML-DSA` manifest/token signatures, and
     TLS 1.3 `X25519MLKEM768` handshakes.
   - Measure encapsulation, signing, and streaming AEAD throughput overhead in
     `make perf-check`, wire `LONGBOW_PQC_STRICT` soak coverage into CI, and update
     [`security-compliance.md`](security-compliance.md) and [`deploy.md`](deploy.md).

Exit criterion: every S3/GCS remote backup, local WAL/spill/snapshot, internal
gRPC/HTTP/mesh link, secret file, and signed manifest/token protects confidentiality
with `>= 256-bit` symmetric / `>= 192-bit` quantum collision strength and hybrid NIST
PQC key exchange/signatures (`FIPS 203` / `FIPS 204`), with zero unencrypted
internal channels and backward-compatible `LBE1` -> `LBE2` migration verified by CI.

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
