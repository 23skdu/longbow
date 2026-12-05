package security

import (
	"context"
	"crypto/hpke"
	"crypto/rand"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
)

const (
	// CipherAES256GCM identifies 256-bit AES-GCM symmetric encryption.
	CipherAES256GCM = "aes-256-gcm"

	// KEMNone identifies classical AES-GCM KEK wrapping without asymmetric KEM.
	KEMNone = "none"
	// KEMMLKEM768 identifies NIST FIPS 203 ML-KEM-768 key encapsulation.
	KEMMLKEM768 = "mlkem768"
	// KEMMLKEM1024 identifies NIST FIPS 203 ML-KEM-1024 key encapsulation.
	KEMMLKEM1024 = "mlkem1024"
	// KEMMLKEM768X25519 identifies hybrid ML-KEM-768 + X25519 HPKE key encapsulation.
	KEMMLKEM768X25519 = "hpke-mlkem768-x25519"
	// KEMMLKEM768P256 identifies hybrid ML-KEM-768 + ECDH P-256 HPKE key encapsulation.
	KEMMLKEM768P256 = "hpke-mlkem768-p256"
	// KEMMLKEM1024P384 identifies CNSA 2.0 hybrid ML-KEM-1024 + ECDH P-384 HPKE key encapsulation.
	KEMMLKEM1024P384 = "hpke-mlkem1024-p384"

	// KDFHKDFSHA384 identifies HKDF with SHA-384.
	KDFHKDFSHA384 = "hkdf-sha384"
	// KDFPBKDF2SHA384 identifies PBKDF2-HMAC-SHA384.
	KDFPBKDF2SHA384 = "pbkdf2-sha384"

	// SigAlgMLDSA65 identifies NIST FIPS 204 ML-DSA-65 signatures.
	SigAlgMLDSA65 = "mldsa65"
	// SigAlgMLDSA87 identifies NIST FIPS 204 ML-DSA-87 signatures.
	SigAlgMLDSA87 = "mldsa87"

	pqHPKEInfoPrefix = "longbow-kms-hpke-v2:"
)

// CryptoSuite describes the algorithm-agile cipher, KEM, KDF, signature, and
// AAD suite active for an envelope or session.
type CryptoSuite struct {
	CipherID   string `json:"cipher_id"`
	KEMID      string `json:"kem_id"`
	KDFID      string `json:"kdf_id"`
	SigAlg     string `json:"sig_alg,omitempty"`
	AADVersion int    `json:"aad_version,omitempty"`
}

// DefaultPQCCryptoSuite returns the default post-quantum hybrid suite.
func DefaultPQCCryptoSuite() CryptoSuite {
	return CryptoSuite{
		CipherID:   CipherAES256GCM,
		KEMID:      KEMMLKEM768X25519,
		KDFID:      KDFHKDFSHA384,
		SigAlg:     SigAlgMLDSA65,
		AADVersion: 2,
	}
}

// NormalizeKEMID maps aliases ("mlkem", "hpke", "pqc", "ml-kem-768", etc.)
// to canonical Longbow KEM identifiers.
func NormalizeKEMID(alg string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(alg))
	norm = strings.ReplaceAll(norm, "_", "-")
	switch norm {
	case "", "mlkem", "mlkem-768", "ml-kem-768", KEMMLKEM768:
		return KEMMLKEM768, nil
	case "mlkem-1024", "ml-kem-1024", KEMMLKEM1024:
		return KEMMLKEM1024, nil
	case "hpke", "pqc", "xwing", "mlkem768x25519", "mlkem768-x25519", KEMMLKEM768X25519:
		return KEMMLKEM768X25519, nil
	case "mlkem768p256", "mlkem768-p256", KEMMLKEM768P256:
		return KEMMLKEM768P256, nil
	case "mlkem1024p384", "mlkem1024-p384", KEMMLKEM1024P384:
		return KEMMLKEM1024P384, nil
	default:
		return "", fmt.Errorf("kms: unsupported PQC KEM algorithm %q", alg)
	}
}

func resolveHPKEKEM(kemID string) (hpke.KEM, string, error) {
	canon, err := NormalizeKEMID(kemID)
	if err != nil {
		return nil, "", err
	}
	switch canon {
	case KEMMLKEM768:
		return hpke.MLKEM768(), canon, nil
	case KEMMLKEM1024:
		return hpke.MLKEM1024(), canon, nil
	case KEMMLKEM768X25519:
		return hpke.MLKEM768X25519(), canon, nil
	case KEMMLKEM768P256:
		return hpke.MLKEM768P256(), canon, nil
	case KEMMLKEM1024P384:
		return hpke.MLKEM1024P384(), canon, nil
	default:
		return nil, "", fmt.Errorf("kms: unsupported KEM %q", kemID)
	}
}

// MLKEMKeyProvider implements KeyProvider using NIST FIPS 203 ML-KEM or
// hybrid ML-KEM+ECDH HPKE (RFC 9180 / draft-ietf-hpke-pq) with HKDF-SHA384 and
// AES-256-GCM to wrap Data Encryption Keys against harvest-now-decrypt-later threats.
type MLKEMKeyProvider struct {
	mu       sync.RWMutex
	kem      hpke.KEM
	kemID    string
	activeID string
	privKeys map[string]hpke.PrivateKey
	pubKeys  map[string]hpke.PublicKey
	seq      int
}

var _ KeyProvider = (*MLKEMKeyProvider)(nil)

// NewMLKEMKeyProvider creates an MLKEMKeyProvider with a fresh generated keypair.
func NewMLKEMKeyProvider(kemID string) (*MLKEMKeyProvider, error) {
	return NewMLKEMKeyProviderFromSeed(kemID, nil)
}

// NewMLKEMKeyProviderFromSeed creates an MLKEMKeyProvider using ikm to
// deterministically derive the initial KEM keypair when ikm is non-empty, or a
// fresh CSPRNG keypair when ikm is empty.
func NewMLKEMKeyProviderFromSeed(kemID string, ikm []byte) (*MLKEMKeyProvider, error) {
	kem, canon, err := resolveHPKEKEM(kemID)
	if err != nil {
		return nil, err
	}
	var sk hpke.PrivateKey
	if len(ikm) > 0 {
		// Domain-separate seed material with HKDF-SHA384 before RFC 9180 DeriveKeyPair.
		derived, derr := DeriveKEKWithHKDF(ikm, []byte("longbow-mlkem-seed-v2"), canon)
		if derr != nil {
			return nil, derr
		}
		defer ZeroizeBytes(derived)
		sk, err = kem.DeriveKeyPair(derived)
	} else {
		sk, err = kem.GenerateKey()
	}
	if err != nil {
		return nil, fmt.Errorf("kms: initialize %s keypair: %w", canon, err)
	}
	const firstID = "pq-v1"
	return &MLKEMKeyProvider{
		kem:      kem,
		kemID:    canon,
		activeID: firstID,
		privKeys: map[string]hpke.PrivateKey{firstID: sk},
		pubKeys:  map[string]hpke.PublicKey{firstID: sk.PublicKey()},
		seq:      1,
	}, nil
}

// NewMLKEMKeyProviderFromPrivateBytes restores an MLKEMKeyProvider from a
// serialized RFC 9180 decapsulation key.
func NewMLKEMKeyProviderFromPrivateBytes(kemID, keyID string, privBytes []byte) (*MLKEMKeyProvider, error) {
	kem, canon, err := resolveHPKEKEM(kemID)
	if err != nil {
		return nil, err
	}
	if keyID == "" {
		keyID = "pq-v1"
	}
	sk, err := kem.NewPrivateKey(privBytes)
	if err != nil {
		return nil, fmt.Errorf("kms: decode %s private key: %w", canon, err)
	}
	return &MLKEMKeyProvider{
		kem:      kem,
		kemID:    canon,
		activeID: keyID,
		privKeys: map[string]hpke.PrivateKey{keyID: sk},
		pubKeys:  map[string]hpke.PublicKey{keyID: sk.PublicKey()},
		seq:      1,
	}, nil
}

// Suite returns the cryptographic suite descriptor for this provider.
func (p *MLKEMKeyProvider) Suite() CryptoSuite {
	return CryptoSuite{
		CipherID:   CipherAES256GCM,
		KEMID:      p.kemID,
		KDFID:      KDFHKDFSHA384,
		SigAlg:     SigAlgMLDSA65,
		AADVersion: 2,
	}
}

// ActiveKeyID returns the currently active KEK identifier.
func (p *MLKEMKeyProvider) ActiveKeyID(_ context.Context) (string, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.activeID == "" {
		return "", errors.New("kms: mlkem provider closed")
	}
	return p.activeID, nil
}

// ActivePublicKey returns the serialized active encapsulation public key.
func (p *MLKEMKeyProvider) ActivePublicKey() (string, []byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	pk, ok := p.pubKeys[p.activeID]
	if !ok {
		return "", nil, errors.New("kms: active public key unavailable")
	}
	return p.activeID, pk.Bytes(), nil
}

// GenerateDEK creates a fresh 32-byte DEK and encapsulates it using HPKE
// (ML-KEM / hybrid ML-KEM + HKDF-SHA384 + AES-256-GCM).
func (p *MLKEMKeyProvider) GenerateDEK(_ context.Context) ([]byte, WrappedDEK, error) {
	dek := make([]byte, 32)
	if _, err := rand.Read(dek); err != nil {
		return nil, WrappedDEK{}, fmt.Errorf("kms: generate DEK failed: %w", err)
	}

	p.mu.RLock()
	keyID := p.activeID
	pk, ok := p.pubKeys[keyID]
	p.mu.RUnlock()
	if !ok {
		ZeroizeBytes(dek)
		return nil, WrappedDEK{}, errors.New("kms: active ML-KEM key unavailable")
	}

	wrappedCT, err := SealDEKWithHPKEPublicKey(pk, p.kemID, keyID, dek)
	if err != nil {
		ZeroizeBytes(dek)
		return nil, WrappedDEK{}, err
	}

	return dek, WrappedDEK{
		KeyID:      keyID,
		Ciphertext: wrappedCT,
		KEMID:      p.kemID,
		KDFID:      KDFHKDFSHA384,
		CipherID:   CipherAES256GCM,
	}, nil
}

// UnwrapDEK decapsulates a wrapped DEK with the corresponding ML-KEM private key.
func (p *MLKEMKeyProvider) UnwrapDEK(_ context.Context, wrapped WrappedDEK) ([]byte, error) {
	if wrapped.KEMID != "" && wrapped.KEMID != p.kemID {
		return nil, fmt.Errorf("kms: KEM mismatch: wrapped uses %q, provider uses %q", wrapped.KEMID, p.kemID)
	}
	p.mu.RLock()
	sk, ok := p.privKeys[wrapped.KeyID]
	p.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrKeyNotFound, wrapped.KeyID)
	}
	return OpenDEKWithHPKEPrivateKey(sk, p.kemID, wrapped.KeyID, wrapped.Ciphertext)
}

// RotateKey generates a new active ML-KEM / hybrid HPKE keypair while retaining
// previous private keys for zero-downtime unwrapping of existing objects.
func (p *MLKEMKeyProvider) RotateKey(_ context.Context) (string, error) {
	sk, err := p.kem.GenerateKey()
	if err != nil {
		return "", fmt.Errorf("kms: rotate %s key failed: %w", p.kemID, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	newID := fmt.Sprintf("pq-v%d", p.seq)
	p.privKeys[newID] = sk
	p.pubKeys[newID] = sk.PublicKey()
	p.activeID = newID
	return newID, nil
}

// Close clears all retained private/public KEM key handles.
func (p *MLKEMKeyProvider) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, sk := range p.privKeys {
		if raw, err := sk.Bytes(); err == nil {
			ZeroizeBytes(raw)
		}
		delete(p.privKeys, id)
	}
	for id := range p.pubKeys {
		delete(p.pubKeys, id)
	}
	p.activeID = ""
}

// SealDEKWithHPKEPublicKey encapsulates dek using an HPKE public key,
// HKDF-SHA384, and AES-256-GCM, binding keyID in AAD and kemID in HPKE info.
// Frame format: [2: encLen uint16][enc][hpkeCiphertext].
func SealDEKWithHPKEPublicKey(pk hpke.PublicKey, kemID, keyID string, dek []byte) ([]byte, error) {
	if pk == nil || len(dek) == 0 {
		return nil, errors.New("kms: invalid HPKE wrap inputs")
	}
	info := []byte(pqHPKEInfoPrefix + kemID)
	enc, sender, err := hpke.NewSender(pk, hpke.HKDFSHA384(), hpke.AES256GCM(), info)
	if err != nil {
		return nil, fmt.Errorf("kms: hpke sender init: %w", err)
	}
	ct, err := sender.Seal([]byte(keyID), dek)
	if err != nil {
		return nil, fmt.Errorf("kms: hpke seal DEK: %w", err)
	}
	out := make([]byte, 2+len(enc)+len(ct))
	binary.LittleEndian.PutUint16(out[:2], uint16(len(enc))) // #nosec G115
	copy(out[2:2+len(enc)], enc)
	copy(out[2+len(enc):], ct)
	return out, nil
}

// OpenDEKWithHPKEPrivateKey decapsulates an HPKE-wrapped DEK frame produced by
// SealDEKWithHPKEPublicKey.
func OpenDEKWithHPKEPrivateKey(sk hpke.PrivateKey, kemID, keyID string, frame []byte) ([]byte, error) {
	if sk == nil || len(frame) < 4 {
		return nil, errors.New("kms: truncated HPKE DEK frame")
	}
	encLen := int(binary.LittleEndian.Uint16(frame[:2]))
	if encLen <= 0 || 2+encLen >= len(frame) {
		return nil, errors.New("kms: invalid HPKE enc length")
	}
	enc := frame[2 : 2+encLen]
	ct := frame[2+encLen:]
	info := []byte(pqHPKEInfoPrefix + kemID)
	recipient, err := hpke.NewRecipient(enc, sk, hpke.HKDFSHA384(), hpke.AES256GCM(), info)
	if err != nil {
		return nil, fmt.Errorf("kms: hpke recipient init: %w", err)
	}
	dek, err := recipient.Open([]byte(keyID), ct)
	if err != nil {
		return nil, fmt.Errorf("kms: hpke open DEK: %w", err)
	}
	return dek, nil
}

// DescribeKeyProvider returns the CryptoSuite metadata for kp.
func DescribeKeyProvider(kp KeyProvider) CryptoSuite {
	if p, ok := kp.(interface{ Suite() CryptoSuite }); ok {
		return p.Suite()
	}
	switch kp.(type) {
	case *VaultTransitKeyProvider:
		return CryptoSuite{
			CipherID:   CipherAES256GCM,
			KEMID:      "vault-transit",
			KDFID:      KDFHKDFSHA384,
			AADVersion: 2,
		}
	default:
		return CryptoSuite{
			CipherID:   CipherAES256GCM,
			KEMID:      KEMNone,
			KDFID:      KDFHKDFSHA384,
			AADVersion: 1,
		}
	}
}

// DeriveMLKEMSeedDigest computes a domain-separated 64-byte seed digest using SHA-384.
func DeriveMLKEMSeedDigest(secret []byte, label string) []byte {
	h := sha512.New384()
	_, _ = h.Write([]byte(label))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(secret)
	sum := h.Sum(nil)
	return sum
}

// ConstantTimeEqual wraps subtle.ConstantTimeCompare for MAC/token comparisons.
func ConstantTimeEqual(a, b []byte) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare(a, b) == 1
}
