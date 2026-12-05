package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/23skdu/longbow/internal/security"
	"github.com/23skdu/longbow/internal/storage"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

type memRemoteStorage struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newMemRemoteStorage() *memRemoteStorage {
	return &memRemoteStorage{objects: make(map[string][]byte)}
}

func (m *memRemoteStorage) Bucket() string   { return "test-tier-bucket" }
func (m *memRemoteStorage) Provider() string { return "mem" }
func (m *memRemoteStorage) Close() error     { return nil }
func (m *memRemoteStorage) Put(_ context.Context, key string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.objects[key] = b
	m.mu.Unlock()
	return nil
}
func (m *memRemoteStorage) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	b, ok := m.objects[key]
	m.mu.Unlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (m *memRemoteStorage) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}
func (m *memRemoteStorage) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	_, ok := m.objects[key]
	m.mu.Unlock()
	return ok, nil
}

func setupEngineCipher(t *testing.T) {
	t.Helper()
	kp, err := security.NewLocalKeyProvider(nil)
	require.NoError(t, err)
	ce, err := storage.NewCipherEngine(context.Background(), kp)
	require.NoError(t, err)
	restore := storage.SetDefaultCipherEngine(ce)
	t.Cleanup(restore)
}

func TestBackupCrypto_NewSnapshotBackendForURIWrapsEncrypted(t *testing.T) {
	setupEngineCipher(t)
	ctx := context.Background()

	dir := t.TempDir()
	backend, err := NewSnapshotBackendForURI(ctx, "file://"+dir)
	require.NoError(t, err)
	_, ok := backend.(*storage.EncryptedSnapshotBackend)
	require.True(t, ok, "file:// snapshot backend must be wrapped when DefaultCipherEngine is active")

	secret := []byte("top-secret-snapshot-content")
	require.NoError(t, backend.WriteSnapshotFile(ctx, "bk-1", ".tar.gz", bytes.NewReader(secret)))

	rawDisk, err := os.ReadFile(filepath.Join(dir, "bk-1.tar.gz"))
	require.NoError(t, err)
	require.NotContains(t, string(rawDisk), "top-secret-snapshot-content")
}

func TestDiskVectorStoreTieredAutoEncryption(t *testing.T) {
	setupEngineCipher(t)
	dvs, err := NewDiskVectorStore(filepath.Join(t.TempDir(), "vectors.bin"), 4)
	require.NoError(t, err)
	defer func() { _ = dvs.Close() }()

	memRemote := newMemRemoteStorage()
	dvs.SetTieredConfig(memRemote, 1)

	_, encrypted := dvs.remote.(*storage.EncryptedRemoteStorage)
	require.True(t, encrypted, "SetTieredConfig must wrap RemoteStorage when DefaultCipherEngine is enabled")

	// Avoid double-wrapping if already encrypted.
	dvs.SetTieredConfig(dvs.remote, 1)
	innerEncrypted, ok := dvs.remote.(*storage.EncryptedRemoteStorage)
	require.True(t, ok)
	require.NoError(t, innerEncrypted.Put(context.Background(), "v/1", bytes.NewReader([]byte("secret-tiered-vector"))))

	rawRemote := memRemote.objects["v/1"]
	require.NotContains(t, string(rawRemote), "secret-tiered-vector")
}

func TestBackupCrypto_VerifyOnlyEnforcesRemoteEncryptionAndMetadata(t *testing.T) {
	mem := memory.NewGoAllocator()
	vs := NewVectorStore(mem, zerolog.Nop(), 1<<28, 1<<28, 0)
	defer func() { _ = vs.Close() }()

	batch := makeBackupTestBatch(mem, 1, 2)
	defer batch.Release()
	ds := NewDataset("acme/docs", batch.Schema())
	ds.Records.Append(batch)
	archiveBytes, _, err := BuildSnapshotArchive(ds, "bk-remote-1", 1, SnapshotEncryption{
		Mode:  "sse-kms",
		KeyID: "kms-key-1",
	})
	require.NoError(t, err)

	_, err = vs.CreateBackup(BackupConfig{
		BackupDir:      t.TempDir(),
		Destination:    "s3://longbow-backups/prod",
		EncryptionMode: "sse-kms",
		KeyID:          "kms-key-1",
	})
	require.NoError(t, err)
	sumOK := sha256.Sum256(archiveBytes)
	vs.backupManager.mu.Lock()
	vs.backupManager.backups["bk-remote-1"] = BackupMetadata{
		BackupID:       "bk-remote-1",
		DatasetName:    "acme/docs",
		Destination:    "s3://longbow-backups/prod",
		Checksum:       hex.EncodeToString(sumOK[:]),
		EncryptionMode: "sse-kms",
		KeyID:          "kms-key-1",
	}
	vs.backupManager.data["bk-remote-1"] = archiveBytes
	vs.backupManager.mu.Unlock()

	rep, err := vs.RestoreWithPITR(context.Background(), PITRConfig{
		BackupID:    "bk-remote-1",
		DatasetName: "acme/docs",
		VerifyOnly:  true,
	})
	require.NoError(t, err)
	require.True(t, rep.ChecksumsVerified)
	require.Equal(t, "sse-kms", rep.EncryptionMode)

	// Unencrypted archive masquerading under remote destination must fail VerifyOnly.
	plainArchive, _, err := BuildSnapshotArchive(ds, "bk-remote-bad", 2, SnapshotEncryption{Mode: "none"})
	require.NoError(t, err)
	sumBad := sha256.Sum256(plainArchive)
	vs.backupManager.mu.Lock()
	vs.backupManager.backups["bk-remote-bad"] = BackupMetadata{
		BackupID:       "bk-remote-bad",
		DatasetName:    "acme/docs",
		Destination:    "s3://longbow-backups/prod",
		Checksum:       hex.EncodeToString(sumBad[:]),
		EncryptionMode: "sse-kms",
	}
	vs.backupManager.data["bk-remote-bad"] = plainArchive
	vs.backupManager.mu.Unlock()

	_, err = vs.RestoreWithPITR(context.Background(), PITRConfig{
		BackupID:    "bk-remote-bad",
		DatasetName: "acme/docs",
		VerifyOnly:  true,
	})
	require.Error(t, err)
}

func FuzzVerifyBackupCrypto(f *testing.F) {
	f.Add("s3://b/p", "sse-kms", "sse-kms", "k1", "k1")
	f.Add("s3://b/p", "none", "sse-kms", "k1", "k2")
	f.Fuzz(func(t *testing.T, dest, manifestMode, metaMode, manifestKey, metaKey string) {
		bm := &BackupManager{
			backups: map[string]BackupMetadata{
				"bk": {BackupID: "bk", Destination: dest, EncryptionMode: metaMode, KeyID: metaKey},
			},
		}
		_ = VerifyBackupCrypto(bm, "bk", SnapshotManifest{EncryptionMode: manifestMode, KeyID: manifestKey})
	})
}
