package secrets

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

const encryptedSecretEnvelopeVersion = "LBE2-SECRET"

// ErrSealerRequired is returned when loading an encrypted secret file without a
// configured RecordSealer.
var ErrSealerRequired = errors.New("secrets: encrypted secret record requires a sealer (enable encryption at rest)")

// RecordSealer seals and opens serialized secret records using authenticated
// encryption. *storage.CipherEngine implements this interface directly.
type RecordSealer interface {
	Seal(plaintext, aad []byte) ([]byte, error)
	Open(ctx context.Context, ciphertext, aad []byte) ([]byte, error)
}

type encryptedSecretEnvelope struct {
	Version    string `json:"version"`
	Ciphertext string `json:"ciphertext"`
}

func secretRecordAAD(keyID string) []byte {
	return []byte("secrets:v1:" + keyID)
}

func sealStoredKey(sealer RecordSealer, key StoredKey, plaintext []byte) ([]byte, error) {
	if sealer == nil {
		return plaintext, nil
	}
	ct, err := sealer.Seal(plaintext, secretRecordAAD(key.KeyID))
	if err != nil {
		return nil, fmt.Errorf("secrets: seal %s: %w", key.KeyID, err)
	}
	env := encryptedSecretEnvelope{
		Version:    encryptedSecretEnvelopeVersion,
		Ciphertext: base64.StdEncoding.EncodeToString(ct),
	}
	return json.Marshal(env)
}

func openStoredKey(ctx context.Context, sealer RecordSealer, filename string, data []byte) (StoredKey, bool, error) {
	var env encryptedSecretEnvelope
	if err := json.Unmarshal(data, &env); err == nil && env.Version == encryptedSecretEnvelopeVersion && env.Ciphertext != "" {
		if sealer == nil {
			return StoredKey{}, true, fmt.Errorf("%w (%s)", ErrSealerRequired, filename)
		}
		ct, err := base64.StdEncoding.DecodeString(env.Ciphertext)
		if err != nil {
			return StoredKey{}, true, fmt.Errorf("secrets: decode ciphertext %s: %w", filename, err)
		}
		keyID := strings.TrimSuffix(filename, ".json")
		pt, err := sealer.Open(ctx, ct, secretRecordAAD(keyID))
		if err != nil {
			return StoredKey{}, true, fmt.Errorf("secrets: open %s: %w", filename, err)
		}
		var key StoredKey
		if err := json.Unmarshal(pt, &key); err != nil {
			return StoredKey{}, true, fmt.Errorf("secrets: decode plaintext %s: %w", filename, err)
		}
		return key, true, nil
	}

	var key StoredKey
	if err := json.Unmarshal(data, &key); err != nil {
		return StoredKey{}, false, fmt.Errorf("secrets: decode %s: %w", filename, err)
	}
	return key, false, nil
}

// NewFileStoreWithSealer constructs a FileStore that encrypts persisted records
// on disk when sealer is non-nil while retaining read compatibility for
// plaintext records during migration.
func NewFileStoreWithSealer(dir string, sealer RecordSealer) (*FileStore, error) {
	fs, err := NewFileStore(dir)
	if err != nil {
		return nil, err
	}
	fs.sealer = sealer
	return fs, nil
}

// MigrateToEncrypted rewrites any plaintext secret files in the store using the
// configured RecordSealer. It is a no-op if no sealer is attached or all records
// are already sealed.
func (s *FileStore) MigrateToEncrypted(ctx context.Context) (int, error) {
	if s.sealer == nil {
		return 0, ErrSealerRequired
	}
	keys, err := s.LoadAll(ctx)
	if err != nil {
		return 0, err
	}
	migrated := 0
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return migrated, err
		}
		if err := s.Put(ctx, k); err != nil {
			return migrated, err
		}
		migrated++
	}
	return migrated, nil
}

func newPQCHTTPTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{
				tls.X25519MLKEM768,
				tls.SecP256r1MLKEM768,
				tls.SecP384r1MLKEM1024,
			},
		},
	}
}

func newPQCHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: newPQCHTTPTransport(),
	}
}
