package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/23skdu/longbow/internal/security"
)

var (
	// ErrEncryptionMasterKeyRequired indicates encryption was requested without a local master key.
	ErrEncryptionMasterKeyRequired = errors.New("storage: LONGBOW_KMS_MASTER_KEY is required when encryption at rest is enabled with the local KMS provider")
	// ErrUnsupportedKMSProvider indicates an encryption provider that cannot be configured from LONGBOW_* settings.
	ErrUnsupportedKMSProvider = errors.New("storage: unsupported KMS provider for encryption at rest")
	// ErrInvalidVaultKMSConfig indicates Vault Transit encryption was enabled without required endpoint/key settings.
	ErrInvalidVaultKMSConfig = errors.New("storage: LONGBOW_KMS_VAULT_ADDR and LONGBOW_KMS_VAULT_KEY_NAME are required for vault KMS provider")
)

// EncryptionConfig is the storage-facing subset of the server encryption settings.
// Secret fields (MasterKey, VaultToken) are never included in errors or log messages.
type EncryptionConfig struct {
	Enabled         bool
	Provider        string
	MasterKey       string
	MasterKeyEnv    string
	KDFSalt         []byte
	VaultAddr       string
	VaultToken      string
	VaultMount      string
	VaultKeyName    string
	PQCEnabled      bool
	PQCKEMAlgorithm string
	TLS             *security.TLSConfig
}

// String redacts secrets so accidental logging cannot expose them.
func (c EncryptionConfig) String() string {
	return fmt.Sprintf("EncryptionConfig{Enabled:%t Provider:%q PQC:%t MasterKey:<redacted> VaultToken:<redacted>}",
		c.Enabled, c.NormalizedProvider(), c.PQCEnabled)
}

// NormalizedProvider returns the canonical provider name (local by default).
func (c EncryptionConfig) NormalizedProvider() string {
	provider := strings.ToLower(strings.TrimSpace(c.Provider))
	if provider == "" {
		return "local"
	}
	return provider
}

// Validate rejects unsafe or unusable encryption settings before any key material
// is used. When encryption is disabled, leftover KMS settings are ignored so the
// plaintext default is preserved.
func (c EncryptionConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	switch c.NormalizedProvider() {
	case "local":
		if strings.TrimSpace(c.MasterKey) == "" {
			return ErrEncryptionMasterKeyRequired
		}
		return nil
	case "env":
		return nil
	case "vault":
		if strings.TrimSpace(c.VaultAddr) == "" || strings.TrimSpace(c.VaultKeyName) == "" {
			return ErrInvalidVaultKMSConfig
		}
		return nil
	case "mlkem", "mlkem768", "ml-kem-768", "mlkem1024", "ml-kem-1024", "hpke", "pqc",
		"hpke-mlkem768-x25519", "hpke-mlkem768-p256", "hpke-mlkem1024-p384":
		alg := c.PQCKEMAlgorithm
		if alg == "" {
			alg = c.NormalizedProvider()
		}
		if _, err := security.NormalizeKEMID(alg); err != nil {
			return fmt.Errorf("%w: %w", ErrUnsupportedKMSProvider, err)
		}
		return nil
	default:
		return fmt.Errorf("%w: %q (supported: local, env, vault, mlkem768, mlkem1024, hpke-mlkem768-x25519, hpke-mlkem1024-p384)", ErrUnsupportedKMSProvider, c.NormalizedProvider())
	}
}

// NewCipherEngineFromConfig constructs a CipherEngine from validated encryption
// settings. It returns (nil, nil) when encryption is disabled.
func NewCipherEngineFromConfig(ctx context.Context, cfg EncryptionConfig) (*CipherEngine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, nil
	}
	kp, err := security.NewKeyProviderFromConfig(security.KMSConfig{
		Provider:     cfg.NormalizedProvider(),
		MasterKeyHex: cfg.MasterKey,
		MasterKeyEnv: cfg.MasterKeyEnv,
		KDFSalt:      cfg.KDFSalt,
		VaultAddr:    cfg.VaultAddr,
		VaultToken:   cfg.VaultToken,
		VaultMount:   cfg.VaultMount,
		VaultKeyName: cfg.VaultKeyName,
		KEMAlgorithm: cfg.PQCKEMAlgorithm,
		TLS:          cfg.TLS,
	})
	if err != nil {
		return nil, fmt.Errorf("storage: failed to initialize %s KMS provider: %w", cfg.NormalizedProvider(), err)
	}
	ce, err := NewCipherEngine(ctx, kp)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to initialize encryption engine: %w", err)
	}
	if cfg.PQCEnabled || isPQCKEMProvider(cfg.NormalizedProvider()) {
		ce.SetUseLBE2(true)
	}
	return ce, nil
}

func isPQCKEMProvider(provider string) bool {
	switch provider {
	case "mlkem", "mlkem768", "ml-kem-768", "mlkem1024", "ml-kem-1024", "hpke", "pqc",
		"hpke-mlkem768-x25519", "hpke-mlkem768-p256", "hpke-mlkem1024-p384":
		return true
	default:
		return false
	}
}

// defaultCipherEngine is used by storage backends created outside the storage
// engine (for example, disk vector spill created by internal/store). It is set
// once during server startup; the plaintext default is nil.
var defaultCipherEngine atomic.Pointer[CipherEngine]

// SetDefaultCipherEngine installs ce as the process-wide backend cipher and
// returns a function that restores the previous value. A nil ce restores
// plaintext behavior.
func SetDefaultCipherEngine(ce *CipherEngine) func() {
	previous := defaultCipherEngine.Swap(ce)
	return func() { defaultCipherEngine.Store(previous) }
}

// DefaultCipherEngine returns the process-wide backend cipher, if configured.
func DefaultCipherEngine() *CipherEngine {
	return defaultCipherEngine.Load()
}
