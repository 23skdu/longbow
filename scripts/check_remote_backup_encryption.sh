#!/usr/bin/env bash
# Release gate: remote backup configurations and runtime paths must enforce
# encryption at rest (SSE-KMS/CMEK headers, client-side CipherEngine, and VerifyOnly).
set -euo pipefail

REPO_ROOT="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$REPO_ROOT"

echo "=== Remote backup encryption release gate ==="
go test -race -count=1 ./internal/storage/ -run 'RemoteBackup|EncryptedRemoteStorage|S3BackendSSE|S3RemoteStorageEncryption|GCSRemoteStorageEncryption'
go test -race -count=1 ./internal/store/engine/ -run 'RemoteBackup|BackupCrypto|DiskVectorStoreTieredAutoEncryption|VerifyOnly'

echo "PASS: remote backup encryption at rest is enforced end-to-end."
