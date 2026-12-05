# Longbow Roadmap

This is the canonical, forward-looking roadmap. It lists **only remaining work**.
Completed milestones are not repeated here; their results are recorded in
[`development/performance.md`](development/performance.md),
[`development/gates.md`](development/gates.md),
[`development/testplan.md`](development/testplan.md), and git history.

Priorities are deliberately narrow:

The previous P0 (encrypt S3/GCS backups and snapshots at rest) is complete; see `security-compliance.md` and `deploy.md`.

- **P0** blocks a release or leaves a shipped kernel/artifact incorrect.
- **P1** closes high-priority production security, cloud identity (AWS IAM/EKS), encryption compliance, and post-quantum readiness gaps.
- **P2** is structural or test-depth work that reduces future risk.

Guardrails are not roadmap items. Always-on RBAC, namespace ACLs, OIDC
Federation, durable secret storage, 100% godoc coverage, 100% package-level
unit/fuzz coverage, the module-size guardrail, and the observability, accuracy,
oracle, search, and soak gates must remain green while this work proceeds.

## P1 — Cloud IAM, Backup Encryption, TLS/PKI, Admin Crypto Surface, and NIST PQC

Code-level validation across `internal/security`, `internal/storage`, `internal/store`, `internal/mesh`, `cmd/`, `client/`, `longbowclientsdk/`, and `helm/longbow/` identified release-critical hardening and post-quantum transition work grouped into P1.1–P1.3 below.

### P1.1 — Enforce remote-backup encryption end-to-end, TLS/cert generation, and admin/config crypto surface

Validated gaps in current implementation:

- **Remote-backup encryption check**: `scripts/check_remote_backup_encryption.sh` (`make remote-backup-encryption-check`) currently exercises only config validators (`ValidateRemoteBackupEncryption`, `ValidateRemoteBackupConfig`). At runtime, `S3Backend.WriteSnapshotFile` (`internal/storage/s3_backend.go`) sends `PutObjectInput` without forwarding `ServerSideEncryption`, `SSEKMSKeyId`, or `BucketKeyEnabled` and discards `PutObjectOutput.VersionId`; `S3RemoteStorage.Put` (`internal/storage/s3_remote.go`) and `GCSRemoteStorage.Put` (`internal/storage/gcs_remote.go`) lack SSE-KMS/CMEK options; `NewSnapshotBackendForURI` (`internal/store/engine/backup_pitr.go`) and `DiskVectorStore.SetTieredConfig` (`internal/store/engine/disk_vector_store.go`) omit `EncryptedSnapshotBackend` / `EncryptedRemoteStorage` wrapping when `DefaultCipherEngine()` is set; and `RestoreWithPITR` (`VerifyOnly: true`) echoes `manifest.EncryptionMode` without verifying envelope metadata or remote SSE-KMS/CMEK version bindings.
- **TLS / cert generation**: No production PKI or certificate generation utility exists in Go or `longbow-cli` (only `generateTestCertPair` in `internal/security/tenant_tls_kms_test.go` and the 1-day soak script `scripts/generate_test_certs.sh`), and `helm/longbow/` lacks templates for mounting TLS/mTLS Secrets (`LONGBOW_TLS_*`) or cert-manager issuance.
- **Admin / config crypto surface**: Neither REST (`cmd/longbow/servers.go`, `internal/store/engine/rest_admin_handlers.go`) nor Flight `DoAction` exposes a global-admin endpoint inspecting active cryptographic posture, KMS provider/active key ID, envelope format (`LBE1`/`LBE2`), TLS/PQ strictness, negotiated TLS `CurveID`s, AWS IAM/EKS role-mapping configuration, or key rotation/remote re-encryption controls.

Required steps:

1. Forward `ServerSideEncryption`, `SSEKMSKeyId`, `BucketKeyEnabled`, and captured `ObjectVersion` (`VersionId`) through `S3Backend.WriteSnapshotFile`, `S3RemoteStorage.Put`, and `GCSRemoteStorage.Put` (`KMSKeyName`), and wire `NewSnapshotBackendForURI` and `DiskVectorStore.SetTieredConfig` to wrap remote targets with `EncryptedSnapshotBackend` / `EncryptedRemoteStorage` when `DefaultCipherEngine()` is active while propagating SSE-KMS/CMEK settings.
2. Extend `RestoreWithPITR(..., VerifyOnly: true)` and `scripts/check_remote_backup_encryption.sh` to enforce and verify encrypted envelopes, AAD bindings, KMS `ObjectVersion`, and signed manifests on remote S3/GCS objects rather than only config strings.
3. Add a reusable certificate/CA generator in `internal/security` and `longbow-cli cert generate` (ECDSA P-384 CNSA 2.0 default with SAN/SPIFFE/EKS service DNS support, FIPS 204 ML-DSA CSR/cert extensibility, key zeroization, and `CertReloader` compatibility), plus `helm/longbow/` TLS/KMS secret and env templates.
4. Expose global-admin REST (`GET /api/v1/admin/crypto`, `POST /api/v1/admin/crypto/rotate`) and Flight `DoAction` (`GetCryptoPosture`, `RotateEncryptionKey`) endpoints guarded by `httpGlobalAuthWrap(PermAdmin, ...)` (non-bypassable by namespace ACLs or `X-Tenant-ID`) with guaranteed secret redaction (`MasterKey`, `VaultToken`, signing keys) across `Config`, logs, and responses.

Validation needs:

- End-to-end mock S3/GCS backup and tier-offload tests asserting `ServerSideEncryption`, `SSEKMSKeyId`, `BucketKeyEnabled`, `KMSKeyName`, captured `ObjectVersion`, zero plaintext leakage in uploaded bytes, and `VerifyOnly` failure on unencrypted or AAD-mismatched archives (`make remote-backup-encryption-check`).
- Certificate generation and rotation tests covering CA/leaf SAN validation, mTLS rejection of missing/untrusted client certs, and hot reload via `CertReloader` under concurrent traffic (`go test -race ./internal/security/...`).
- RBAC authorization tests confirming `401`/`403` for unauthenticated and namespace-scoped admins on the admin crypto surface, secret-redaction checks across error/log/HTTP outputs, and `make observability-check` compliance for crypto posture metrics.

### P1.2 — Amazon IAM & EKS Workload Identity Federation and Role Derivation

Validated AWS IAM and EKS gaps across identity, storage, SDKs, and Helm:

- **AWS IAM / IRSA -> Longbow role derivation (`internal/security/oidc.go`, `internal/security/oidc_access.go`)**: Real EKS IRSA JWTs (`iss = https://oidc.eks.<region>.amazonaws.com/id/<cluster-id>`, `aud = sts.amazonaws.com`) contain `sub = system:serviceaccount:<k8s-namespace>:<service-account>` and `"kubernetes.io"` claims — not custom `"groups"`, `"tenant_id"`, `"namespace"`, `"datasets"`, or `"role"` claims. `OIDCClaims.ToTenantContext()` currently defaults to `"reader"` when `"groups"` is absent, ignores `"kubernetes.io"` metadata, and defines `OIDCIssuerConfig.TrustPolicyARN` (also exposed in `longbow-cli oidc-add-provider -trust-arn`) without enforcing or deriving roles from it.
- **EKS Pod Identity & AWS STS identity federation (`client/oidc.go`, `longbowclientsdk/`, `cmd/cli/security_cmd.go`)**: Clients only read `AWS_WEB_IDENTITY_TOKEN_FILE` (`AcquireAWSWebIdentityToken` / `acquire_aws_web_identity_token`, whose Python docstring inaccurately refers to EKS Pod Identity). Longbow lacks EKS Pod Identity (`AWS_CONTAINER_CREDENTIALS_FULL_URI` + `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`) and AWS STS `GetCallerIdentity` / `AssumeRoleWithWebIdentity` verification (`arn:aws:sts::<account>:assumed-role/<role>/<session>`, `aws:PrincipalTag` claim mapping).
- **S3 snapshot credential chain breaks IRSA / EKS Pod Identity (`internal/storage/s3_backend.go`, `internal/store/engine/backup_pitr.go`)**: Unlike `S3RemoteStorage` (`config.LoadDefaultConfig`) and `secrets.AWSStore` (SigV4 + `AWSStore.creds.Retrieve`), `S3BackendConfig.Validate()` rejects empty static `AccessKeyID`/`SecretAccessKey` and `NewS3Backend` forces `NewStaticCredentialsProvider`, breaking IAM Role, IRSA, EKS Pod Identity, IMDSv2, and `AWS_SESSION_TOKEN` authentication; `NewSnapshotBackendForURI` also ignores default AWS credential chains and STS AssumeRole settings.
- **Helm EKS readiness (`helm/longbow/`)**: Supports `serviceAccount.annotations` (`eks.amazonaws.com/role-arn`) and `oidc.issuers`, but lacks Helm values/templates for `LONGBOW_ENCRYPTION_AT_REST`, `LONGBOW_KMS_*`, `LONGBOW_TLS_*`, S3 SSE-KMS/BucketKey backup settings, and documented EKS IRSA / Pod Identity IAM trust & KMS/S3 policy templates.

Required steps:

1. Extend `OIDCIssuerConfig` and `OIDCClaims.ToTenantContext()` with declarative AWS IAM & EKS derivation rules: enforce `TrustPolicyARN` allow-lists/patterns (rejecting mismatches fail-closed), extract `"sub"` (`system:serviceaccount:<ns>:<sa>`) and `"kubernetes.io"` claims when explicit OIDC group/tenant claims are absent, and support mapping IAM role ARNs (`arn:aws:iam::<acct>:role/<name>` / `arn:aws:sts::<acct>:assumed-role/...`), EKS service accounts, and IAM `PrincipalTag` attributes (`longbow:role`, `longbow:tenant`, `longbow:namespace`, `longbow:datasets`) to Longbow `Role`, `TenantID`, `Namespace`, `Datasets`, and `RowFilters`.
2. Add AWS STS presigned `GetCallerIdentity` / IAM role verification and EKS Pod Identity (`AWS_CONTAINER_CREDENTIALS_FULL_URI` + `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`) support in `internal/security`, `client/oidc.go`, `cmd/cli/security_cmd.go`, and `longbowclientsdk`, correcting the `acquire_aws_web_identity_token` docstring and adding a dedicated Pod Identity helper.
3. Update `S3BackendConfig.Validate()`, `NewS3Backend`, and `NewSnapshotBackendForURI` to fall back to `config.LoadDefaultConfig` (with optional STS `AssumeRole` ARN / external ID) when static AWS keys are omitted so IRSA, EKS Pod Identity, and `AWS_SESSION_TOKEN` work seamlessly for snapshot backups as well as `S3RemoteStorage` and `secrets.AWSStore`.
4. Expand `helm/longbow/values.yaml` and `helm/longbow/templates/deployment.yaml` to configure KMS/PQC/TLS Secret mounts, S3 SSE-KMS encryption flags, and EKS IRSA / Pod Identity examples in `helm/longbow/README.md` and `docs/deploy.md`.

Validation needs:

- Unit and red-team tests in `internal/security`, `internal/store/engine`, `client/`, and `longbowclientsdk/tests/test_rbac_oidc.py` using realistic EKS IRSA JWTs (containing only `sub = system:serviceaccount:<ns>:<sa>`, `kubernetes.io`, `aud = sts.amazonaws.com`, and `jti`), STS `GetCallerIdentity` mocks, and negative tests proving mismatched `TrustPolicyARN`, unmapped service accounts, cross-namespace escalation attempts, and `HS*`/`none` algorithms fail closed.
- Storage and secrets tests verifying `S3Backend` and `secrets.AWSStore` authenticate via temporary STS (`AWS_SESSION_TOKEN`) / web-identity / container credential mock endpoints without static `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
- `helm lint` + rendered manifest checks validating IRSA annotations, KMS/TLS/S3 SSE-KMS env wiring, and running `make sec-oidc` and `make soak-oidc` with EKS-shaped JWT claims.

### P1.3 — PQC/Hybrid Envelope Encryption, ML-KEM Key Wrapping/KMS, Crypto-Agility, and TLS/PQ Posture

Longbow currently relies on classical asymmetric primitives (`RSA-2048`, `ECDSA`,
`ECDH`/`X25519`) in TLS, OIDC/JWT validation, S3/GCS KMS transport, and key/token
handling, alongside SHA-256 integrity hashes and unencrypted internal cluster
paths. Go 1.27 ships native FIPS 203 (`crypto/mlkem`), FIPS 204 (`crypto/mldsa`),
hybrid HPKE (`crypto/hpke`), TLS 1.3 hybrid key exchange (`X25519MLKEM768`,
`SecP256r1MLKEM768`, `SecP384r1MLKEM1024`), `crypto/hkdf`, `crypto/pbkdf2`, and
`crypto/sha3`, enabling an incremental transition to NIST Post-Quantum Cryptography
(PQC) and CNSA 2.0 baselines without external C dependencies.

Required steps:

1. **Close classical wiring gaps and harden symmetric key handling (`internal/storage`, `internal/security`, `internal/store/engine`)**:
   - Allow `provider: "vault"` and `"env"` in `storage.EncryptionConfig.Validate()` so `VaultTransitKeyProvider` and env-backed keys are selectable via `LONGBOW_*` settings; replace unsalted `sha256.Sum256` key derivation in `NewLocalKeyProviderFromSecret` with `crypto/hkdf` (`SHA-384`) for high-entropy keys and salted `crypto/pbkdf2` (`SHA-384`) for passphrases; zeroize cached/unwrapped DEKs/KEKs on close and rotation; and encrypt `secrets.FileStore` records at rest when encryption is enabled.
   - Sign and verify `security.TokenGenerator` session tokens with FIPS 204 `ML-DSA-65` instead of unsigned base64 JSON / unused RSA-2048 keys, and replace hardcoded `insecure.NewCredentials()` internal gRPC dials (`PeerReplicator`, `FlightClientPool`, `internal/mesh/sync`) and unauthenticated UDP `mesh.Gossip` traffic with authenticated TLS/AEAD (`gossip_crypto.go`) channels.
2. **PQC / hybrid envelope encryption (`LBE2`) & FIPS 203 ML-KEM / HPKE key wrapping (`internal/storage`, `internal/security`)**:
   - Version `CipherEngine` from `LBE1` to `LBE2` supporting chunked streaming `AES-256-GCM` AEAD with per-chunk counter AAD and final-chunk truncation protection (removing full-object `io.ReadAll` buffering in `EncryptedRemoteStorage`) across vector spill/disk blocks, WAL, local/remote snapshots, and `secrets.FileStore`.
   - Implement `MLKEMKeyProvider` (`crypto/mlkem` `ML-KEM-768` / `ML-KEM-1024` and hybrid `crypto/hpke` `MLKEM768X25519` / `MLKEM1024P384` with `HKDFSHA384` and `AES256GCM`) for Longbow-owned DEK wrapping and HNDL protection alongside AWS SSE-KMS, GCP CMEK, and Vault Transit, with `KeyID`-versioned zero-downtime key rotation.
   - Extend `SnapshotManifest`, `BackupMetadata`, `RestoreVerificationReport`, and `MigrateRemoteObjectToEncrypted` / `ReencryptRemoteObject` to attest PQC envelope metadata and migrate `plaintext` / `LBE1` objects to `LBE2` while keeping `LBE1` readable for legacy archives.
3. **Crypto-agility & FIPS 204 `ML-DSA` / CNSA 2.0 `SHA-384` integrity (`internal/security`, `internal/store/`)**:
   - Encode explicit algorithm-agile suite metadata (`cipher_id`, `kem_id`, `kdf_id`, `sig_alg`, `aad_version`) in `WrappedDEK`, `LBE2` headers, `SnapshotManifest`, `RemoteEncryptionOptions`, `TLSConfig`, `OIDCManager`, and admin crypto policy structs so algorithms can be negotiated, rotated, and re-wrapped without format breakage.
   - Sign `SnapshotManifest` archives, remote backup manifests, audit checkpoints, and session tokens using `crypto/mldsa` (`ML-DSA-65` / `ML-DSA-87`), extend `OIDCManager.allowedAlgs` and JWKS parsing for PQC JOSE signing algorithms alongside `RS256`/`ES256`, and upgrade integrity digests (`BackupManager`, `SnapshotManifest.FileChecksums`, `MerkleTree`, `computeReplicationChecksum`, and versioned salted `HMAC-SHA384` RBAC API key hashes) from `SHA-256` to `SHA-384` / `SHA3-384` with dual-read migration support.
4. **TLS / PQ posture enforcement & telemetry (`internal/security/tls.go`, `internal/mesh`, `internal/metrics`, `client/`)**:
   - Enforce `tls.VersionTLS13` when `LONGBOW_PQC_STRICT=true`, configure `CurvePreferences` prioritizing `tls.X25519MLKEM768`, `tls.SecP256r1MLKEM768`, and `tls.SecP384r1MLKEM1024` across `CertReloader`, `BuildClientTLSConfig`, `discovery_k8s.go`, and shared `http.Transport` instances (`S3Backend`, `GCSBackend`, Vault, AWS/GCP Secrets, `OIDCManager`), and fail closed when a handshake negotiates a classical-only group in strict mode.
   - Export Prometheus metrics (`internal/metrics/pqc_metrics.go`, verified via `make observability-check`) tracking negotiated TLS `CurveID`, `LBE1`/`LBE2` operations, `ML-KEM`/`HPKE` key wraps, and `ML-DSA` sign/verify operations.

Validation needs:

- Round-trip, downgrade-rejection, AAD-tamper, chunk-truncation, and fuzz tests for `LBE1`/`LBE2` streaming & migration, `ML-KEM`/`HPKE` wrapping & rotation, `ML-DSA` manifest/token/JWKS verification, SHA-384 integrity + RBAC hash migration, `gossip_crypto` AEAD, and TLS 1.3 `X25519MLKEM768` / strict-downgrade handshakes (`go test -short -race ./...`, `make sec-gosec`).
- Throughput and handshake-latency benchmarks under `make perf-check`, `LONGBOW_PQC_STRICT=true` CI soak execution, `make module-size-check`, and documentation updates in [`security-compliance.md`](security-compliance.md), [`deploy.md`](deploy.md), and [`rbac.md`](rbac.md).

Exit criterion: P1.1–P1.3 gates are green (`make remote-backup-encryption-check`, `make sec-oidc`, `make sec-gosec`, `make observability-check`, `make module-size-check`), AWS IAM/EKS workloads derive least-privilege Longbow roles safely without static keys, TLS/cert generation and admin crypto posture are operator-accessible, and backups/WAL/vectors/secrets/internal links satisfy hybrid PQC confidentiality and integrity with backward-compatible `LBE1` -> `LBE2` migration.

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
