package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/23skdu/longbow/internal/security"
	"github.com/23skdu/longbow/internal/storage"
)

// WrapSnapshotBackendIfEncrypted wraps backend with EncryptedSnapshotBackend
// when a process-wide CipherEngine is active, preventing double-wrapping.
func WrapSnapshotBackendIfEncrypted(backend storage.SnapshotBackend) storage.SnapshotBackend {
	if backend == nil {
		return nil
	}
	if _, already := backend.(*storage.EncryptedSnapshotBackend); already {
		return backend
	}
	ce := storage.DefaultCipherEngine()
	if ce == nil {
		return backend
	}
	return storage.NewEncryptedSnapshotBackend(backend, ce)
}

// WrapRemoteStorageIfEncrypted wraps remote with EncryptedRemoteStorage when a
// process-wide CipherEngine is active, preventing double-wrapping.
func WrapRemoteStorageIfEncrypted(remote storage.RemoteStorage, dataset string) storage.RemoteStorage {
	if remote == nil {
		return nil
	}
	if _, already := remote.(*storage.EncryptedRemoteStorage); already {
		return remote
	}
	ce := storage.DefaultCipherEngine()
	if ce == nil {
		return remote
	}
	bucket := ""
	if b, ok := remote.(interface{ Bucket() string }); ok {
		bucket = b.Bucket()
	}
	wrapped, err := storage.NewEncryptedRemoteStorage(remote, ce, storage.RemoteEncryptionOptions{
		Bucket:     bucket,
		Dataset:    dataset,
		AADVersion: storage.RemoteEncryptionAADVersion,
	})
	if err != nil {
		return remote
	}
	return wrapped
}

// NewSnapshotBackendForURIWithConfig resolves a storage.SnapshotBackend from
// local directory, file://, s3://, or gs:// URI, applying BackupConfig and
// environment encryption settings plus DefaultCipherEngine wrapping when enabled.
func NewSnapshotBackendForURIWithConfig(ctx context.Context, dest string, cfg BackupConfig) (storage.SnapshotBackend, error) {
	if dest == "" {
		return nil, errors.New("backup destination is empty")
	}

	mode := strings.ToLower(strings.TrimSpace(cfg.EncryptionMode))
	if mode == "" {
		mode = strings.ToLower(strings.TrimSpace(os.Getenv("LONGBOW_BACKUP_ENCRYPTION_MODE")))
	}
	kmsKey := strings.TrimSpace(cfg.KeyID)
	if kmsKey == "" {
		kmsKey = strings.TrimSpace(os.Getenv("LONGBOW_BACKUP_KMS_KEY_ID"))
	}

	if strings.HasPrefix(dest, "s3://") {
		u, err := url.Parse(dest)
		if err != nil {
			return nil, fmt.Errorf("invalid s3 URI: %w", err)
		}
		if kmsKey == "" {
			kmsKey = strings.TrimSpace(os.Getenv("LONGBOW_S3_KMS_KEY_ID"))
		}
		if mode == "" {
			if kmsKey != "" {
				mode = "sse-kms"
			} else if storage.DefaultCipherEngine() != nil {
				mode = "client"
			}
		}
		bucketKey := strings.EqualFold(strings.TrimSpace(os.Getenv("LONGBOW_BACKUP_BUCKET_KEY_ENABLED")), "true")
		useDefaultCreds := strings.EqualFold(strings.TrimSpace(os.Getenv("LONGBOW_S3_USE_IAM_ROLE")), "true") ||
			strings.TrimSpace(os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")) != "" ||
			strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI")) != "" ||
			strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")) != ""
		backend, err := storage.NewS3Backend(&storage.S3BackendConfig{
			Bucket:                u.Host,
			Prefix:                strings.TrimPrefix(u.Path, "/"),
			AccessKeyID:           os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretAccessKey:       os.Getenv("AWS_SECRET_ACCESS_KEY"),
			SessionToken:          os.Getenv("AWS_SESSION_TOKEN"),
			UseDefaultCredentials: useDefaultCreds,
			AssumeRoleARN:         os.Getenv("LONGBOW_S3_ASSUME_ROLE_ARN"),
			ExternalID:            os.Getenv("LONGBOW_S3_EXTERNAL_ID"),
			Region:                os.Getenv("AWS_REGION"),
			Endpoint:              os.Getenv("AWS_ENDPOINT_URL"),
			UsePathStyle:          os.Getenv("AWS_ENDPOINT_URL") != "",
			EncryptionMode:        mode,
			SSEKMSKeyID:           kmsKey,
			BucketKeyEnabled:      bucketKey,
			RequireEncryption:     cfg.RequireEncryption,
		})
		if err != nil {
			return nil, err
		}
		return WrapSnapshotBackendIfEncrypted(backend), nil
	}

	if strings.HasPrefix(dest, "gs://") {
		u, err := url.Parse(dest)
		if err != nil {
			return nil, fmt.Errorf("invalid gs URI: %w", err)
		}
		if kmsKey == "" {
			kmsKey = strings.TrimSpace(os.Getenv("LONGBOW_GCS_KMS_KEY_ID"))
		}
		if mode == "" {
			if kmsKey != "" {
				mode = "cmek"
			} else if storage.DefaultCipherEngine() != nil {
				mode = "client"
			}
		}
		backend, err := storage.NewGCSBackend(ctx, &storage.GCSBackendConfig{
			Bucket:            u.Host,
			Prefix:            strings.TrimPrefix(u.Path, "/"),
			EncryptionMode:    mode,
			CMEKKeyID:         kmsKey,
			RequireEncryption: cfg.RequireEncryption,
		})
		if err != nil {
			return nil, err
		}
		return WrapSnapshotBackendIfEncrypted(backend), nil
	}

	dir := strings.TrimPrefix(dest, "file://")
	backend, err := storage.NewFileSnapshotBackend(dir)
	if err != nil {
		return nil, err
	}
	return WrapSnapshotBackendIfEncrypted(backend), nil
}

func canonicalManifestSigningPayload(m SnapshotManifest) ([]byte, error) {
	m.SignatureAlg = ""
	m.SignerKeyID = ""
	m.SignerPublicKey = ""
	m.Signature = ""
	return json.Marshal(m)
}

// VerifyBackupCrypto enforces remote-backup encryption compliance, metadata-to-manifest
// consistency, and FIPS 204 ML-DSA manifest signature verification during restore/verify.
func VerifyBackupCrypto(bm *BackupManager, backupID string, manifest SnapshotManifest) error {
	var meta BackupMetadata
	var hasMeta bool
	var expectedSigner *security.MLDSASigner
	if bm != nil {
		bm.mu.RLock()
		meta, hasMeta = bm.backups[backupID]
		expectedSigner = bm.config.ManifestSigner
		bm.mu.RUnlock()
	}

	dest := ""
	if hasMeta {
		dest = meta.Destination
	}

	if isRemoteBackupDestination(dest) || (bm != nil && bm.config.RequireEncryption) {
		if err := ValidateRemoteBackupEncryption(dest, manifest.EncryptionMode); err != nil {
			return fmt.Errorf("backup %s: %w", backupID, err)
		}
	}

	if hasMeta && meta.EncryptionMode != "" && manifest.EncryptionMode != "" &&
		!strings.EqualFold(meta.EncryptionMode, manifest.EncryptionMode) {
		return fmt.Errorf("backup %s: encryption mode mismatch (metadata=%q manifest=%q)", backupID, meta.EncryptionMode, manifest.EncryptionMode)
	}
	if hasMeta && meta.KeyID != "" && manifest.KeyID != "" && meta.KeyID != manifest.KeyID {
		return fmt.Errorf("backup %s: key id mismatch (metadata=%q manifest=%q)", backupID, meta.KeyID, manifest.KeyID)
	}

	if expectedSigner != nil && manifest.Signature == "" {
		return fmt.Errorf("backup %s: missing required ML-DSA manifest signature", backupID)
	}
	if manifest.Signature != "" {
		payload, err := canonicalManifestSigningPayload(manifest)
		if err != nil {
			return fmt.Errorf("backup %s: canonicalize manifest: %w", backupID, err)
		}
		sigBytes, err := base64.StdEncoding.DecodeString(manifest.Signature)
		if err != nil {
			return fmt.Errorf("backup %s: decode manifest signature: %w", backupID, err)
		}
		if expectedSigner != nil {
			if manifest.SignerKeyID != "" && manifest.SignerKeyID != expectedSigner.KeyID() {
				return fmt.Errorf("backup %s: manifest signer key id mismatch (%q != %q)", backupID, manifest.SignerKeyID, expectedSigner.KeyID())
			}
			if err := expectedSigner.Verify(payload, sigBytes); err != nil {
				return fmt.Errorf("backup %s: ML-DSA manifest signature invalid: %w", backupID, err)
			}
		} else {
			pubBytes, err := base64.StdEncoding.DecodeString(manifest.SignerPublicKey)
			if err != nil || len(pubBytes) == 0 {
				return fmt.Errorf("backup %s: invalid manifest signer public key", backupID)
			}
			if err := security.VerifyMLDSASignature(manifest.SignatureAlg, pubBytes, payload, sigBytes); err != nil {
				return fmt.Errorf("backup %s: ML-DSA manifest signature invalid: %w", backupID, err)
			}
		}
	}
	return nil
}
