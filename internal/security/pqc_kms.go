package security

import (
	"crypto/hkdf"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha512"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"time"
)

const (
	// DefaultPBKDF2Iterations is the NIST/OWASP minimum iteration count for
	// PBKDF2-HMAC-SHA384 passphrase-to-KEK derivation.
	DefaultPBKDF2Iterations = 210_000

	pqKDFDomainSeparator = "longbow-kms-kek-v2"
	pqLocalKMSSalt       = "longbow-local-kms-salt-v2"
)

// DefaultPQCCurvePreferences returns the preferred NIST PQC hybrid key-exchange
// curves (FIPS 203 ML-KEM hybrids) ordered from CNSA 2.0 / highest security
// or low-latency default to classical P-384/P-256 fallback.
func DefaultPQCCurvePreferences() []tls.CurveID {
	return []tls.CurveID{
		tls.X25519MLKEM768,
		tls.SecP256r1MLKEM768,
		tls.SecP384r1MLKEM1024,
	}
}

// StrictPQCCurvePreferences returns only hybrid PQC key-exchange curves.
func StrictPQCCurvePreferences() []tls.CurveID {
	return []tls.CurveID{
		tls.SecP384r1MLKEM1024,
		tls.X25519MLKEM768,
		tls.SecP256r1MLKEM768,
	}
}

// ZeroizeBytes overwrites sensitive key material in memory.
func ZeroizeBytes(b []byte) {
	if len(b) == 0 {
		return
	}
	clear(b)
	runtime.KeepAlive(b)
}

// ZeroizeSlices overwrites each provided byte slice in memory.
func ZeroizeSlices(slices ...[]byte) {
	for _, s := range slices {
		ZeroizeBytes(s)
	}
}

// DeriveKEKWithHKDF derives a 32-byte key-encryption key using HKDF-SHA384.
func DeriveKEKWithHKDF(ikm, salt []byte, info string) ([]byte, error) {
	if len(ikm) == 0 {
		return nil, errors.New("kms: empty input key material")
	}
	if info == "" {
		info = pqKDFDomainSeparator
	}
	return hkdf.Key(sha512.New384, ikm, salt, info, 32)
}

// DeriveKEKFromPassphrase derives a 32-byte KEK from an operator passphrase
// using salted PBKDF2-HMAC-SHA384. If salt is empty, a 16-byte CSPRNG salt is
// generated and returned alongside the derived key.
func DeriveKEKFromPassphrase(passphrase string, salt []byte) (kek []byte, usedSalt []byte, err error) {
	if passphrase == "" {
		return nil, nil, errors.New("kms: empty passphrase")
	}
	if len(salt) == 0 {
		usedSalt = make([]byte, 16)
		if _, err := rand.Read(usedSalt); err != nil {
			return nil, nil, fmt.Errorf("kms: generate KDF salt: %w", err)
		}
	} else {
		usedSalt = append([]byte(nil), salt...)
	}
	kek, err = pbkdf2.Key(sha512.New384, passphrase, usedSalt, DefaultPBKDF2Iterations, 32)
	if err != nil {
		return nil, nil, fmt.Errorf("kms: pbkdf2 derive key: %w", err)
	}
	return kek, usedSalt, nil
}

// NewLocalKeyProviderFromPassphrase constructs a LocalKeyProvider using salted
// PBKDF2-HMAC-SHA384 key derivation and returns the salt used so callers can
// persist KDF parameters.
func NewLocalKeyProviderFromPassphrase(passphrase string, salt []byte) (*LocalKeyProvider, []byte, error) {
	kek, usedSalt, err := DeriveKEKFromPassphrase(passphrase, salt)
	if err != nil {
		return nil, nil, err
	}
	defer ZeroizeBytes(kek)

	kp, err := NewLocalKeyProvider(kek)
	if err != nil {
		return nil, nil, err
	}
	return kp, usedSalt, nil
}

// Close zeros all in-memory KEK material held by the LocalKeyProvider.
func (p *LocalKeyProvider) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, kek := range p.keys {
		ZeroizeBytes(kek)
		delete(p.keys, id)
	}
	p.activeID = ""
}

// BuildPQCHTTPTransport builds an *http.Transport configured with TLS 1.3 and
// hybrid NIST PQC key exchange curves (ML-KEM + ECDHE). If tlsCfg is provided
// and enabled, its certificates, CA pool, and strict PQC settings are applied.
func BuildPQCHTTPTransport(tlsCfg *TLSConfig) (*http.Transport, error) {
	var clientTLS *tls.Config
	if tlsCfg != nil && tlsCfg.Enabled {
		built, err := BuildClientTLSConfig(*tlsCfg)
		if err != nil {
			return nil, err
		}
		clientTLS = built
	} else {
		clientTLS = &tls.Config{
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: DefaultPQCCurvePreferences(),
		}
	}

	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       clientTLS,
	}, nil
}

// NewPQCHTTPClient returns an *http.Client using BuildPQCHTTPTransport.
func NewPQCHTTPClient(timeout time.Duration, tlsCfg *TLSConfig) (*http.Client, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	tr, err := BuildPQCHTTPTransport(tlsCfg)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}, nil
}
