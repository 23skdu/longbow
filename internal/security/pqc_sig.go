package security

import (
	"crypto"
	"crypto/hkdf"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha3"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/golang-jwt/jwt/v5"
)

const mlDSAContextDomain = "longbow-manifest-v1"

func init() {
	jwt.RegisterSigningMethod("MLDSA65", func() jwt.SigningMethod {
		return &mldsaJWTSigningMethod{alg: "MLDSA65", params: mldsa.MLDSA65()}
	})
	jwt.RegisterSigningMethod("ML-DSA-65", func() jwt.SigningMethod {
		return &mldsaJWTSigningMethod{alg: "ML-DSA-65", params: mldsa.MLDSA65()}
	})
	jwt.RegisterSigningMethod("MLDSA87", func() jwt.SigningMethod {
		return &mldsaJWTSigningMethod{alg: "MLDSA87", params: mldsa.MLDSA87()}
	})
	jwt.RegisterSigningMethod("ML-DSA-87", func() jwt.SigningMethod {
		return &mldsaJWTSigningMethod{alg: "ML-DSA-87", params: mldsa.MLDSA87()}
	})
}

// SigningMethodMLDSA65 signs and verifies JOSE JWTs using NIST FIPS 204 ML-DSA-65.
var SigningMethodMLDSA65 jwt.SigningMethod = &mldsaJWTSigningMethod{alg: "MLDSA65", params: mldsa.MLDSA65()}

// SigningMethodMLDSA87 signs and verifies JOSE JWTs using NIST FIPS 204 ML-DSA-87.
var SigningMethodMLDSA87 jwt.SigningMethod = &mldsaJWTSigningMethod{alg: "MLDSA87", params: mldsa.MLDSA87()}

type mldsaJWTSigningMethod struct {
	alg    string
	params mldsa.Parameters
}

func (m *mldsaJWTSigningMethod) Alg() string { return m.alg }

func (m *mldsaJWTSigningMethod) Sign(signingString string, key any) ([]byte, error) {
	switch k := key.(type) {
	case *MLDSASigner:
		if k == nil {
			return nil, jwt.ErrInvalidKey
		}
		return k.SignRaw([]byte(signingString))
	case *mldsa.PrivateKey:
		if k == nil {
			return nil, jwt.ErrInvalidKey
		}
		return k.Sign(nil, []byte(signingString), crypto.Hash(0))
	case crypto.Signer:
		return k.Sign(nil, []byte(signingString), crypto.Hash(0))
	default:
		return nil, jwt.ErrInvalidKeyType
	}
}

func (m *mldsaJWTSigningMethod) Verify(signingString string, sig []byte, key any) error {
	var pk *mldsa.PublicKey
	switch k := key.(type) {
	case *mldsa.PublicKey:
		pk = k
	case *MLDSASigner:
		if k != nil {
			pk = k.PublicKey()
		}
	case []byte:
		parsed, err := mldsa.NewPublicKey(m.params, k)
		if err != nil {
			return jwt.ErrInvalidKey
		}
		pk = parsed
	default:
		return jwt.ErrInvalidKeyType
	}
	if pk == nil {
		return jwt.ErrInvalidKey
	}
	if err := mldsa.Verify(pk, []byte(signingString), sig, nil); err != nil {
		return fmt.Errorf("%w: %v", jwt.ErrSignatureInvalid, err)
	}
	return nil
}

// NormalizeMLDSAAlg canonicalizes ML-DSA algorithm names to mldsa65 or mldsa87.
func NormalizeMLDSAAlg(alg string) (string, mldsa.Parameters, error) {
	norm := strings.ToLower(strings.TrimSpace(alg))
	norm = strings.ReplaceAll(norm, "_", "-")
	switch norm {
	case "", "mldsa", "mldsa65", "ml-dsa-65":
		return SigAlgMLDSA65, mldsa.MLDSA65(), nil
	case "mldsa87", "ml-dsa-87":
		return SigAlgMLDSA87, mldsa.MLDSA87(), nil
	default:
		return "", mldsa.Parameters{}, fmt.Errorf("pqc: unsupported ML-DSA algorithm %q", alg)
	}
}

// ParseMLDSAJWKPublicKey decodes a base64url-encoded ML-DSA public key from a JWK.
func ParseMLDSAJWKPublicKey(alg, encodedPub string) (*mldsa.PublicKey, error) {
	_, params, err := NormalizeMLDSAAlg(alg)
	if err != nil {
		return nil, err
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(encodedPub, "="))
	if err != nil {
		return nil, fmt.Errorf("pqc: decode JWK public key: %w", err)
	}
	return mldsa.NewPublicKey(params, raw)
}

// MLDSASigner performs FIPS 204 ML-DSA-65 or ML-DSA-87 signing for manifests and JWTs.
type MLDSASigner struct {
	mu     sync.RWMutex
	alg    string
	keyID  string
	params mldsa.Parameters
	seed   []byte
	priv   *mldsa.PrivateKey
	pub    *mldsa.PublicKey
}

// NewMLDSASigner generates a fresh ML-DSA keypair for the specified algorithm.
func NewMLDSASigner(alg string) (*MLDSASigner, error) {
	return NewMLDSASignerFromSeed(alg, nil)
}

// NewMLDSASignerFromSeed builds an ML-DSA signer deterministically from ikm (or random if nil).
func NewMLDSASignerFromSeed(alg string, ikm []byte) (*MLDSASigner, error) {
	canon, params, err := NormalizeMLDSAAlg(alg)
	if err != nil {
		return nil, err
	}
	seed := make([]byte, 32)
	if len(ikm) == 0 {
		if _, err := rand.Read(seed); err != nil {
			return nil, fmt.Errorf("pqc: read entropy for ML-DSA seed: %w", err)
		}
	} else {
		derived, err := hkdf.Key(sha512.New384, ikm, []byte("longbow-mldsa-seed-v1"), canon, 32)
		if err != nil {
			return nil, fmt.Errorf("pqc: derive ML-DSA seed: %w", err)
		}
		copy(seed, derived)
		ZeroizeBytes(derived)
	}
	sk, err := mldsa.NewPrivateKey(params, seed)
	if err != nil {
		ZeroizeBytes(seed)
		return nil, err
	}
	pk := sk.PublicKey()
	fp := sha512.Sum384(pk.Bytes())
	return &MLDSASigner{
		alg:    canon,
		keyID:  canon + ":" + hex.EncodeToString(fp[:8]),
		params: params,
		seed:   seed,
		priv:   sk,
		pub:    pk,
	}, nil
}

// Algorithm returns the canonical ML-DSA identifier (mldsa65 or mldsa87).
func (s *MLDSASigner) Algorithm() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.alg
}

// KeyID returns the short key fingerprint identifier for this signer.
func (s *MLDSASigner) KeyID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keyID
}

// PublicKey returns the ML-DSA public key.
func (s *MLDSASigner) PublicKey() *mldsa.PublicKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pub
}

// PublicKeyBytes returns the raw FIPS 204 public key bytes.
func (s *MLDSASigner) PublicKeyBytes() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.pub == nil {
		return nil
	}
	return s.pub.Bytes()
}

// Sign signs msg with domain-separated Longbow manifest context.
func (s *MLDSASigner) Sign(msg []byte) ([]byte, error) {
	s.mu.RLock()
	sk := s.priv
	s.mu.RUnlock()
	if sk == nil {
		return nil, errors.New("pqc: ML-DSA signer closed")
	}
	return sk.Sign(nil, msg, &mldsa.Options{Context: mlDSAContextDomain})
}

// SignRaw signs msg without an ML-DSA context string (used for standard JOSE JWTs).
func (s *MLDSASigner) SignRaw(msg []byte) ([]byte, error) {
	s.mu.RLock()
	sk := s.priv
	s.mu.RUnlock()
	if sk == nil {
		return nil, errors.New("pqc: ML-DSA signer closed")
	}
	return sk.Sign(nil, msg, crypto.Hash(0))
}

// Verify checks an ML-DSA signature created by Sign.
func (s *MLDSASigner) Verify(msg, sig []byte) error {
	s.mu.RLock()
	pk := s.pub
	s.mu.RUnlock()
	if pk == nil {
		return errors.New("pqc: ML-DSA public key unavailable")
	}
	return mldsa.Verify(pk, msg, sig, &mldsa.Options{Context: mlDSAContextDomain})
}

// VerifyMLDSASignature validates an encoded ML-DSA public key and domain-separated signature.
func VerifyMLDSASignature(alg string, pubBytes, msg, sig []byte) error {
	_, params, err := NormalizeMLDSAAlg(alg)
	if err != nil {
		return err
	}
	pk, err := mldsa.NewPublicKey(params, pubBytes)
	if err != nil {
		return fmt.Errorf("pqc: parse ML-DSA public key: %w", err)
	}
	return mldsa.Verify(pk, msg, sig, &mldsa.Options{Context: mlDSAContextDomain})
}

// Close zeroes in-memory private seed material held by this signer.
func (s *MLDSASigner) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ZeroizeBytes(s.seed)
	s.seed = nil
	s.priv = nil
}

// DigestSHA384Hex returns the CNSA 2.0 96-hex SHA-384 digest of data.
func DigestSHA384Hex(data []byte) string {
	sum := sha512.Sum384(data)
	return hex.EncodeToString(sum[:])
}

// DigestSHA3_384Hex returns the 96-hex SHA3-384 digest of data.
func DigestSHA3_384Hex(data []byte) string {
	sum := sha3.Sum384(data)
	return hex.EncodeToString(sum[:])
}

// DigestSHA256Hex returns a legacy 64-hex SHA-256 digest of data.
func DigestSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// VerifyFlexibleDigestHex verifies data against a SHA-384 (prefixed or 96-hex),
// SHA3-384 ("sha3-384:..."), or legacy SHA-256 (prefixed or 64-hex) digest.
func VerifyFlexibleDigestHex(data []byte, expected string) (bool, string) {
	exp := strings.ToLower(strings.TrimSpace(expected))
	if exp == "" {
		return false, ""
	}
	switch {
	case strings.HasPrefix(exp, "sha384:"):
		want := strings.TrimPrefix(exp, "sha384:")
		got := DigestSHA384Hex(data)
		return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1, "sha384"
	case strings.HasPrefix(exp, "sha3-384:"):
		want := strings.TrimPrefix(exp, "sha3-384:")
		got := DigestSHA3_384Hex(data)
		return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1, "sha3-384"
	case strings.HasPrefix(exp, "sha256:"):
		want := strings.TrimPrefix(exp, "sha256:")
		got := DigestSHA256Hex(data)
		return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1, "sha256"
	case len(exp) == 96:
		got := DigestSHA384Hex(data)
		return subtle.ConstantTimeCompare([]byte(got), []byte(exp)) == 1, "sha384"
	case len(exp) == 64:
		got := DigestSHA256Hex(data)
		return subtle.ConstantTimeCompare([]byte(got), []byte(exp)) == 1, "sha256"
	default:
		return false, ""
	}
}

// TLSPosture describes non-secret TLS/PQC handshake configuration and active certificate status.
type TLSPosture struct {
	Enabled            bool     `json:"enabled"`
	MinVersion         string   `json:"min_version,omitempty"`
	PQCStrict          bool     `json:"pqc_strict"`
	RequireClientCert  bool     `json:"require_client_cert"`
	Rotations          int64    `json:"rotations"`
	CurvePreferences   []string `json:"curve_preferences,omitempty"`
	SignatureAlgorithm string   `json:"signature_algorithm,omitempty"`
	ActiveCertNotAfter string   `json:"active_cert_not_after,omitempty"`
}

// StoragePosture describes non-secret envelope encryption and KMS/KEM agility posture.
type StoragePosture struct {
	EncryptionEnabled bool        `json:"encryption_enabled"`
	EnvelopeVersion   string      `json:"envelope_version"`
	ActiveKeyID       string      `json:"active_key_id,omitempty"`
	CachedDEKs        int         `json:"cached_deks"`
	Suite             CryptoSuite `json:"suite"`
}

// OIDCPosture describes non-secret federated OIDC / AWS IAM / PQC JWT posture.
type OIDCPosture struct {
	Enabled         bool     `json:"enabled"`
	IssuerCount     int      `json:"issuer_count"`
	AllowedAlgs     []string `json:"allowed_algs,omitempty"`
	AWSIAMIssuers   int      `json:"aws_iam_issuers"`
	StrictMappingOn bool     `json:"strict_role_mapping_any"`
}

// RBACPosture describes non-secret RBAC key-hashing and token signing posture.
type RBACPosture struct {
	HashAlgorithm string `json:"hash_algorithm"`
	TokenSigAlg   string `json:"token_sig_alg"`
	ActiveKeys    int    `json:"active_keys"`
}

// BackupPosture describes non-secret backup/manifest integrity and remote encryption posture.
type BackupPosture struct {
	RequireEncryption bool   `json:"require_encryption"`
	EncryptionMode    string `json:"encryption_mode,omitempty"`
	DigestAlgorithm   string `json:"digest_algorithm"`
	ManifestSigAlg    string `json:"manifest_sig_alg,omitempty"`
	ManifestKeyID     string `json:"manifest_key_id,omitempty"`
}

// CryptoPosture is the sanitized administrative overview of Longbow's cryptographic posture.
// It deliberately omits all secret material (master keys, DEKs, tokens, seeds, and private keys).
type CryptoPosture struct {
	TLS     TLSPosture     `json:"tls"`
	Storage StoragePosture `json:"storage"`
	OIDC    OIDCPosture    `json:"oidc"`
	RBAC    RBACPosture    `json:"rbac"`
	Backup  BackupPosture  `json:"backup"`
}
