package secrets

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type testAESGCMSealer struct {
	aead cipher.AEAD
}

func newTestSealer(t *testing.T) RecordSealer {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	aead, err := cipher.NewGCM(block)
	require.NoError(t, err)
	return &testAESGCMSealer{aead: aead}
}

func (s *testAESGCMSealer) Seal(plaintext, aad []byte) ([]byte, error) {
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return s.aead.Seal(nonce, nonce, plaintext, aad), nil
}

func (s *testAESGCMSealer) Open(_ context.Context, ciphertext, aad []byte) ([]byte, error) {
	ns := s.aead.NonceSize()
	if len(ciphertext) < ns {
		return nil, errors.New("ciphertext too short")
	}
	return s.aead.Open(nil, ciphertext[:ns], ciphertext[ns:], aad)
}

func TestEncryptedFileStoreSealOpenAndMigrate(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "sealed-secrets")

	// Start with legacy plaintext store.
	plainStore, err := NewFileStore(dir)
	require.NoError(t, err)
	legacy := StoredKey{KeyID: "legacy-writer", Kind: KindAPIKey, Raw: "super-secret-legacy-token"}
	require.NoError(t, plainStore.Put(ctx, legacy))

	// Open with RecordSealer: reads legacy record, migrates to LBE2-SECRET envelope.
	sealer := newTestSealer(t)
	sealedStore, err := NewFileStoreWithSealer(dir, sealer)
	require.NoError(t, err)

	got, err := sealedStore.LoadAll(ctx)
	require.NoError(t, err)
	require.Equal(t, []StoredKey{legacy}, got)

	migrated, err := sealedStore.MigrateToEncrypted(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, migrated)

	// New puts must write ciphertext envelopes only.
	fresh := StoredKey{KeyID: "pqc-admin", Kind: KindAPIKey, Raw: "fresh-secret-admin-key"}
	require.NoError(t, sealedStore.Put(ctx, fresh))

	for _, id := range []string{"legacy-writer", "pqc-admin"} {
		rawDisk, err := os.ReadFile(filepath.Join(dir, id+".json"))
		require.NoError(t, err)
		require.Contains(t, string(rawDisk), encryptedSecretEnvelopeVersion)
		require.NotContains(t, string(rawDisk), "super-secret-legacy-token")
		require.NotContains(t, string(rawDisk), "fresh-secret-admin-key")
	}

	gotAll, err := sealedStore.LoadAll(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []StoredKey{legacy, fresh}, gotAll)

	// Reading encrypted records without a sealer must fail closed.
	unsealedReader, err := NewFileStore(dir)
	require.NoError(t, err)
	_, err = unsealedReader.LoadAll(ctx)
	require.ErrorIs(t, err, ErrSealerRequired)

	// Renaming an encrypted file to another KeyID must fail AAD verification.
	origPath := filepath.Join(dir, "pqc-admin.json")
	data, err := os.ReadFile(origPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tampered-id.json"), data, 0o600))
	_, err = sealedStore.LoadAll(ctx)
	require.Error(t, err)
}

func TestSecretsHTTPTransportUsesPQCTLS13(t *testing.T) {
	vs, err := NewVaultStore(VaultConfig{Addr: "https://vault.internal:8200", Token: "t"})
	require.NoError(t, err)
	tr, ok := vs.client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, uint16(tls.VersionTLS13), tr.TLSClientConfig.MinVersion)
	require.Contains(t, tr.TLSClientConfig.CurvePreferences, tls.X25519MLKEM768)
}

func FuzzOpenStoredKey(f *testing.F) {
	f.Add("k1.json", []byte(`{"version":"LBE2-SECRET","ciphertext":"!!bad!!"}`))
	f.Add("k1.json", []byte(`{"key_id":"k1","raw":"abc"}`))
	sealer := &testAESGCMSealer{}
	f.Fuzz(func(t *testing.T, name string, payload []byte) {
		if len(name) > 128 || len(payload) > 8192 {
			return
		}
		_, _, _ = openStoredKey(context.Background(), sealer, name, payload)
	})
}
