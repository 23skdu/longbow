# Encryption & Post-Quantum Cryptography (PQC)

Longbow provides defense-in-depth cryptography across data at rest (disk spill, WAL segments, local/remote backups, tiered storage, secret store), key management (local, environment, Vault Transit, FIPS 203 `ML-KEM` / hybrid HPKE), data in transit (TLS 1.3 hybrid post-quantum key exchange, internal gRPC mTLS, authenticated UDP mesh gossip), and identity/integrity verification (FIPS 204 `ML-DSA` signatures and CNSA 2.0 `SHA-384` digests).

All NIST Post-Quantum Cryptography primitives use the Go 1.27 standard library (`crypto/mlkem`, `crypto/mldsa`, `crypto/hpke`, `crypto/tls`, `crypto/hkdf`, `crypto/pbkdf2`, `crypto/sha3`, `crypto/sha512`) with zero external C cryptographic dependencies.

---

## 1. Cryptographic Primitives & Standards Matrix

| Domain | Legacy / Classical Baseline | Post-Quantum & CNSA 2.0 Standard | Package / Implementation |
| :--- | :--- | :--- | :--- |
| **Symmetric AEAD** | `AES-256-GCM` (`LBE1`) | `AES-256-GCM` (`LBE2` streaming 64 KiB chunks) | `internal/storage/encryption.go`, `internal/storage/lbe2.go` |
| **Key Wrapping (KEM)** | `AES-256-GCM` local wrap / Vault Transit | `ML-KEM-768`, `ML-KEM-1024`, HPKE (`hpke-mlkem768-x25519`, `hpke-mlkem768-p256`, `hpke-mlkem1024-p384`) | `internal/security/pqc_kem.go`, `internal/security/kms.go` |
| **Key Derivation (KDF)** | — | `HKDF-SHA384` (keys), `PBKDF2-HMAC-SHA384` (210,000 iterations, 16-byte CSPRNG salt for passphrases) | `internal/security/pqc_kms.go` |
| **TLS Key Exchange** | ECDHE P-256 / X25519 (TLS 1.2/1.3) | `X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024` (TLS 1.3) | `internal/security/tls.go`, `internal/security/pqc_kms.go` |
| **X.509 Certificates** | `ecdsa-p256`, `ed25519` | `ecdsa-p384` (default CNSA 2.0), `mldsa65`, `mldsa87` | `internal/security/certgen.go`, `cmd/cli/cert_cmd.go` |
| **Tokens, OIDC & Manifests** | `RS256`, `ES256` (JWT) | `ML-DSA-65` (`MLDSA65`), `ML-DSA-87` (`MLDSA87`) JWT/JWKS, session tokens, and snapshot manifests | `internal/security/pqc_sig.go`, `internal/security/auth.go`, `internal/security/oidc.go` |
| **Integrity & Hashing** | `SHA-256` (transparently accepted on read) | `SHA-384` / `SHA3-384` (backups, snapshots, Merkle trees, replication checksums, RBAC API keys) | `internal/store/engine/backup*.go`, `merkle.go`, `controlplane/`, `rbac/` |
| **UDP Mesh Gossip** | Plaintext SWIM frames when unset | `AES-256-GCM` (`LBGC`) with `HKDF-SHA384` derived key and anti-replay sequence counters | `internal/mesh/gossip_crypto.go` |

---

## 2. Envelope Encryption Architecture (`LBE1` & `LBE2`)

Longbow encrypts vector spill files, WAL records, secrets (`secrets.FileStore`), local/remote snapshots, and tiered remote objects before plaintext ever reaches disk or object storage.

### Wire Formats

- **`LBE1` (Legacy Single-Block Envelope)**:
  `[4B magic "LBE1"][2B keyIDLen][N: keyID][2B wrapLen][M: wrappedDEK][nonce][AES-GCM ciphertext]`
- **`LBE2` (Post-Quantum Agile Envelope — Single-Block or Streaming)**:

  ```text
  Header: [4B magic "LBE2"] [1B flags (0x01=stream)]
          [1B cipherIDLen][cipher_id] [1B kemIDLen][kem_id] [1B kdfIDLen][kdf_id]
          [2B keyIDLen][key_id] [2B wrapLen][wrapped_dek]

  Single-block (flags=0x00):
    [header][nonce][AES-256-GCM ciphertext with AAD = header || user_aad]

  Streaming (flags=0x01):
    [header][4B chunkSize (default 65536 = 64 KiB)]
    repeated chunks:
      [4B ctLen][1B isFinal (0 or 1)][nonce][AES-256-GCM ciphertext]
      with per-chunk AAD = header || user_aad || chunkIndex(uint64 LE) || isFinal(byte)
  ```

### Streaming Guarantees & Cryptographic Agility

1. **Bounded Memory Streaming**: `CipherEngine.EncryptStream` and `CipherEngine.NewDecryptReader` stream arbitrary snapshot and remote objects in **64 KiB** chunks (`lbe2DefaultChunkSize`) without full-object `io.ReadAll` buffering.
2. **Truncation, Reordering & Swap Resistance**:
   - Every chunk binds `chunkIndex` (uint64) and `isFinal` (`0`/`1`) into AES-GCM AAD, rejecting chunk deletion, reordering, or premature EOF truncation (`io.ErrUnexpectedEOF`).
   - `EncryptedRemoteStorage` (`internal/storage/encrypted_remote.go`) binds `Bucket`, `ObjectKey`, `Dataset`, `Namespace`, `BackupVersion`, and `AADVersion` (`RemoteEncryptionAADVersionV2 = 2` for `LBE2`) into `user_aad`, preventing cross-tenant or cross-object ciphertext swapping.
3. **Inspection Without Decryption**: `storage.InspectEnvelope(headerBytes)` extracts `EnvelopeInfo` (`Version`, `Streamed`, `CipherID`, `KEMID`, `KDFID`, `KeyID`) cleanly from prefix bytes.
4. **Zero-Downtime `LBE1` -> `LBE2` Migration**:
   - When `LONGBOW_PQC_ENABLED=true` or a PQC KMS provider (`mlkem*`, `hpke*`) is configured, `NewCipherEngineFromConfig` sets `useLBE2=true` for all new writes while `Open` / `NewDecryptReader` remain backward-compatible with `LBE1`.
   - `storage.MigrateRemoteObjectToEncrypted` / `storage.ReencryptRemoteObject` upgrade plaintext or `LBE1` remote objects in-place to `LBE2`.

---

## 3. FIPS 203 `ML-KEM` / Hybrid HPKE KMS & Key Rotation

Configured via `internal/security/kms.go` and `internal/security/pqc_kem.go`:

- **Providers**:
  - `local`: `LONGBOW_KMS_MASTER_KEY` (64-hex / base64 32-byte key via `HKDF-SHA384` or passphrase via salted `PBKDF2-HMAC-SHA384`, 210,000 iterations).
  - `env`: Reads KEK secret dynamically from the env var named by `LONGBOW_KMS_MASTER_KEY_ENV`.
  - `vault`: HashiCorp Vault Transit engine (`LONGBOW_KMS_VAULT_ADDR`, `LONGBOW_KMS_VAULT_TOKEN`, `LONGBOW_KMS_VAULT_MOUNT`, `LONGBOW_KMS_VAULT_KEY_NAME`) over hybrid PQC TLS 1.3 transport.
  - `mlkem768` / `mlkem1024`: Pure NIST FIPS 203 `ML-KEM` DEK encapsulation.
  - `hpke-mlkem768-x25519` (X-Wing style default PQC hybrid), `hpke-mlkem768-p256`, `hpke-mlkem1024-p384` (CNSA 2.0 hybrid): RFC 9180 / Go `crypto/hpke` encapsulation paired with `HKDF-SHA384` and `AES-256-GCM`, binding `KeyID` in HPKE AAD and `kemID` in `info`.
- **Memory Hygiene**: `LocalKeyProvider.Close()`, `MLKEMKeyProvider.Close()`, `MLDSASigner.Close()`, `GeneratedCert.Zeroize()`, and `CipherEngine.Close()` wipe held KEK/DEK/seed byte slices in memory with `security.ZeroizeBytes`.
- **Rotation**: Calling `CipherEngine.RotateKeyAndDEK` (via `POST /api/v1/admin/crypto/rotate` or Flight `RotateEncryptionKey`) rotates the active KEK version on the `KeyProvider` and issues a fresh DEK while retaining historical key IDs / cached unwrapped DEKs so older encrypted objects remain readable.

---

## 4. TLS 1.3 Post-Quantum Key Exchange, PKI & Internal Cluster Security

### Server, Client & Internal gRPC TLS

- **Curve Preferences** (`internal/security/pqc_kms.go`, `internal/security/tls.go`):
  - Default PQC order (`DefaultPQCCurvePreferences`): `X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024` (with standard Go TLS fallback when `PQCStrict=false`).
  - Strict PQ mode (`LONGBOW_PQC_STRICT=true`, `StrictPQCCurvePreferences`): `VerifyConnection` requires TLS 1.3 (`tls.VersionTLS13`) AND a hybrid ML-KEM `CurveID` (`IsHybridPQCCurve`), failing closed on any classical downgrade and recording metrics under `longbow_pqc_tls_handshakes_total`.
- **Unified PQ HTTP & gRPC Transports**:
  - `NewPQCHTTPClient` configures hybrid PQ TLS 1.3 across `S3Backend`, `GCSBackend`, `VaultTransitKeyProvider`, `secrets.AWSStore`, `secrets.GCPStore`, `secrets.VaultStore`, `OIDCManager`, and `discovery_k8s.go`.
  - Internal node-to-node gRPC pools (`PeerReplicator`, `FlightClientPool`, `internal/mesh/sync`) accept `security.GRPCDialOption` and `CertReloader.GRPCServerOption()` for full cluster mTLS.

### Production Certificate Generation (`longbow-cli cert-gen`)

`internal/security/certgen.go` + `cmd/cli/cert_cmd.go` generate self-signed CAs and signed server/client mTLS bundles compatible with `security.CertReloader`:

```bash
# Default CNSA 2.0 ECDSA P-384 CA + server/client mTLS bundle
longbow-cli cert-gen -out-dir ./certs -cn longbow.default.svc -dns localhost,*.longbow.svc.cluster.local

# Native X.509 FIPS 204 ML-DSA-65 or ML-DSA-87 bundle (with SPIFFE URI SAN)
longbow-cli cert-gen -out-dir ./certs-pqc -key-type mldsa65 -uri spiffe://cluster.local/ns/longbow/sa/server
```

Supported `-key-type` values: `ecdsa-p384` (default), `ecdsa-p256`, `ed25519`, `mldsa65`, `mldsa87`.

### UDP Mesh Gossip Authentication & Encryption

When `LONGBOW_GOSSIP_ENCRYPTION_KEY` is set (`internal/mesh/gossip.go`, `gossip_crypto.go`):

- Packet keys are derived via `HKDF-SHA384` (`NewGossipCryptoFromSecret`).
- Every SWIM packet is wrapped in `[4B "LBGC"][8B txSeq LE][12B nonce][AES-256-GCM ciphertext]` (`aad = magic || seq`), with bounded per-peer replay window tracking (`maxGossipReplayPeers = 4096`).

---

## 5. FIPS 204 `ML-DSA` Signatures & CNSA 2.0 `SHA-384` Integrity

1. **Session & Manifest Signatures (`internal/security/pqc_sig.go`, `auth.go`, `backup_crypto.go`)**:
   - `TokenGenerator` signs short-lived tokens with FIPS 204 `ML-DSA-65`.
   - `OIDCManager` registers `MLDSA65` / `ML-DSA-65` and `MLDSA87` / `ML-DSA-87` JWT signing methods and parses `"kty": "AKP"` / `"OKP"` JWK public keys alongside classical `RS256` / `ES256`.
   - `CreateOnlineBackup` signs `SnapshotManifest` canonical JSON with `ML-DSA-65`/`ML-DSA-87` when a signer is attached; `VerifyBackupCrypto` verifies both manifest signature integrity and `SignerKeyID` consistency during `VerifyOnly` and `RestoreWithPITR`.
2. **Digest Agility & Upgrade Compatibility**:
   - **Backups & Snapshots**: `BackupManager`, `SnapshotManifest.FileChecksums`, and `BackupMetadata.Checksum` emit 96-hex `SHA-384` digests (`DigestAlgorithm: "sha384"`). Verification uses `security.VerifyFlexibleDigestHex`, accepting `sha384`, `sha3-384:...`, and legacy 64-hex `sha256` digests.
   - **Merkle Tree (`internal/store/engine/merkle.go`)**: Leaf and internal parent nodes compute full 48-byte `SHA-384` digests (`RootHash384() [48]byte`) while preserving `RootHash() [32]byte` wire compatibility with `SyncWorker`.
   - **Replication Events (`internal/store/controlplane/cloud_control_plane.go`)**: `computeReplicationChecksum` emits `"sha384:<hex>"` digests; `verifyReplicationChecksum` accepts both `"sha384:"` and legacy 64-hex `SHA-256` during rolling upgrades.
   - **RBAC API Keys (`internal/store/rbac/rbac_crypto.go`)**: Newly issued API keys store domain-separated `"sha384:<hex>"` digests while `lookupLocked` and `LoadAll` continue verifying legacy `SHA-256` records transparently.

---

## 6. Remote Backups & AWS IAM / EKS Role Derivation

- **S3 / GCS Compliance (`internal/storage/s3_backend.go`, `gcs_backend.go`, `internal/store/engine/backup_crypto.go`)**:
  - `S3Backend` forwards `ServerSideEncryption`, `SSEKMSKeyID`, `BucketKeyEnabled`, and captures `VersionId` -> `ObjectVersion`; `GCSRemoteStorage` propagates `CMEKKeyID` -> `KMSKeyName`.
  - `NewSnapshotBackendForURIWithConfig` and `DiskVectorStore.SetTieredConfig` automatically apply `EncryptedSnapshotBackend` / `EncryptedRemoteStorage` when `DefaultCipherEngine()` is active without double-wrapping.
  - `S3Backend` and backup URIs authenticate via static keys, temporary STS `SessionToken`, `LONGBOW_S3_USE_IAM_ROLE=true` / `UseDefaultCredentials` (IRSA / EKS Pod Identity / IMDSv2), or STS `AssumeRoleARN` + `ExternalID`.
- **AWS IAM / EKS Federation (`internal/security/aws_iam_federation.go`, `client/oidc.go`, `longbowclientsdk`)**:
  - Evaluates EKS IRSA JWTs (`sub: system:serviceaccount:<ns>:<sa>` and `kubernetes.io`), `aws:PrincipalTag` attributes (`longbow:role`, `longbow:tenant`, `longbow:namespace`, `longbow:datasets`), and SigV4-signed STS `GetCallerIdentity` (`aws-sts-v1.`) proofs against `aws_account_id`, `trust_policy_arn`, `sts_endpoint` (SSRF-allowlisted), and `role_mappings` (`strict_role_mapping` fail-closed option).

---

## 7. Operator Control Plane, Configuration & Telemetry

### Admin Crypto API (Global `PermAdmin` Only)

| Interface | Operation | Description |
| :--- | :--- | :--- |
| **HTTP REST** | `GET /api/v1/admin/crypto` | Returns sanitized `CryptoPosture` (TLS/PQC curve/cert expiry, `LBE1`/`LBE2` suite, active `KeyID`, OIDC/AWS IAM counts, RBAC hash alg, backup signature/digest status; never leaks secrets) |
| **HTTP REST** | `POST /api/v1/admin/crypto/rotate` | Executes `CipherEngine.RotateKeyAndDEK`, logs `rotate_encryption_key` audit event, returns new `KeyID` & updated posture (`409` if encryption is disabled) |
| **Arrow Flight** | `DoAction("GetCryptoPosture")` | gRPC equivalent of `GET /api/v1/admin/crypto` |
| **Arrow Flight** | `DoAction("RotateEncryptionKey")` | gRPC equivalent of `POST /api/v1/admin/crypto/rotate` |

All REST routes use `httpGlobalAuthWrap(PermAdmin, ...)` so namespace-scoped keys or `X-Tenant-ID` headers are rejected (`403 Forbidden`).

### Environment Variables

See [Deployment Guide](deploy.md#security-encryption-pqc--cloud-iam) and [`cmd/longbow/config.go`](../cmd/longbow/config.go) for all `LONGBOW_TLS_*`, `LONGBOW_KMS_*`, `LONGBOW_PQC_*`, `LONGBOW_GOSSIP_ENCRYPTION_KEY`, `LONGBOW_S3_*`, and `LONGBOW_BACKUP_*` variables.

### Prometheus Metrics

Tracked in [`internal/metrics/pqc_metrics.go`](../internal/metrics/pqc_metrics.go) and [Prometheus Metrics](metrics.md#post-quantum-cryptography--aws-iam-federation-metrics):
`longbow_pqc_tls_handshakes_total`, `longbow_pqc_envelope_ops_total`, `longbow_pqc_kem_ops_total`, `longbow_pqc_sig_ops_total`, and `longbow_aws_iam_federation_total`.

---

## 8. Verification & Benchmarks

Measured on local `linux/amd64` host (`Intel Core i7-12650H`, Go 1.27):

| Benchmark | Latency / Throughput | Allocations | Command |
| :--- | :--- | :--- | :--- |
| `BenchmarkLBE2Stream64KiB-16` (`hpke-mlkem768-x25519` seal + open stream) | `77,476 ns/op` (**845.88 MB/s**) | `49 allocs/op` | `go test -run='^$' -bench=BenchmarkLBE2Stream64KiB -benchtime=250ms -benchmem ./internal/storage/` |
| `BenchmarkMLKEM768X25519WrapUnwrap-16` | `177,689 ns/op` | `164 allocs/op` | `go test -run='^$' -bench=BenchmarkMLKEM768X25519WrapUnwrap -benchtime=250ms -benchmem ./internal/security/` |
| `BenchmarkMLDSA65SignVerify-16` | `561,225 ns/op` | `2 allocs/op` | `go test -run='^$' -bench=BenchmarkMLDSA65SignVerify -benchtime=250ms -benchmem ./internal/security/` |
| `BenchmarkOIDCValidateToken-16` | `31,644 ns/op` | `109 allocs/op` | `go test -run='^$' -bench=BenchmarkOIDCValidateToken -benchtime=250ms -benchmem ./internal/security/` |

Release & security verification commands:

```bash
make sec-gosec
make sec-oidc
make remote-backup-encryption-check
make observability-check
make helm-lint
go test -short -race -count=1 ./internal/security/... ./internal/storage/... ./internal/store/rbac/... ./internal/store/controlplane/... ./internal/mesh/...
```
