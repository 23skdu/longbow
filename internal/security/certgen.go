package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// CertKeyType selects the asymmetric signature key algorithm for generated
// X.509 CAs and leaf certificates.
type CertKeyType string

const (
	// CertKeyECDSAP384 generates CNSA 2.0 classical ECDSA P-384 certificates.
	CertKeyECDSAP384 CertKeyType = "ecdsa-p384"
	// CertKeyECDSAP256 generates ECDSA P-256 certificates.
	CertKeyECDSAP256 CertKeyType = "ecdsa-p256"
	// CertKeyEd25519 generates Ed25519 certificates.
	CertKeyEd25519 CertKeyType = "ed25519"
	// CertKeyMLDSA65 generates native X.509 FIPS 204 ML-DSA-65 certificates.
	CertKeyMLDSA65 CertKeyType = "mldsa65"
	// CertKeyMLDSA87 generates native X.509 FIPS 204 ML-DSA-87 certificates.
	CertKeyMLDSA87 CertKeyType = "mldsa87"
)

// NormalizeCertKeyType normalizes user key-type strings into canonical CertKeyType values.
func NormalizeCertKeyType(raw string) (CertKeyType, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "p384", "ecdsa-p384", "ecdsa":
		return CertKeyECDSAP384, nil
	case "p256", "ecdsa-p256":
		return CertKeyECDSAP256, nil
	case "ed25519":
		return CertKeyEd25519, nil
	case "mldsa", "mldsa65", "ml-dsa-65":
		return CertKeyMLDSA65, nil
	case "mldsa87", "ml-dsa-87":
		return CertKeyMLDSA87, nil
	default:
		return "", fmt.Errorf("tls: unsupported certificate key type %q", raw)
	}
}

// CertSpec describes parameters for X.509 CA or leaf certificate generation.
type CertSpec struct {
	CommonName   string
	Organization []string
	DNSNames     []string
	IPAddresses  []net.IP
	URIStrings   []string
	ValidFor     time.Duration
	IsCA         bool
	KeyType      CertKeyType
	ExtKeyUsage  []x509.ExtKeyUsage
}

// GeneratedCert holds a generated certificate/private-key pair in both parsed
// and PEM-encoded form.
type GeneratedCert struct {
	KeyType CertKeyType
	Cert    *x509.Certificate
	CertDER []byte
	CertPEM []byte
	KeyPEM  []byte
	Key     any
}

// Zeroize overwrites sensitive PEM key bytes held in memory.
func (g *GeneratedCert) Zeroize() {
	if g == nil {
		return
	}
	ZeroizeBytes(g.KeyPEM)
	g.KeyPEM = nil
}

// CertBundlePaths records generated PEM file locations written by GenerateCertBundle.
type CertBundlePaths struct {
	Dir            string `json:"dir"`
	CACertFile     string `json:"ca_cert_file"`
	CAKeyFile      string `json:"ca_key_file"`
	ServerCertFile string `json:"server_cert_file"`
	ServerKeyFile  string `json:"server_key_file"`
	ClientCertFile string `json:"client_cert_file"`
	ClientKeyFile  string `json:"client_key_file"`
	KeyType        string `json:"key_type"`
}

// GenerateCA creates a self-signed X.509 Certificate Authority using spec.
func GenerateCA(spec CertSpec) (*GeneratedCert, error) {
	spec.IsCA = true
	if spec.CommonName == "" {
		spec.CommonName = "longbow-ca"
	}
	return generateCert(spec, nil)
}

// GenerateLeafCert issues a certificate signed by ca (or self-signed if ca is nil).
func GenerateLeafCert(spec CertSpec, ca *GeneratedCert) (*GeneratedCert, error) {
	spec.IsCA = false
	if spec.CommonName == "" {
		spec.CommonName = "localhost"
	}
	return generateCert(spec, ca)
}

func generateKeyPairForCert(kt CertKeyType) (pub any, priv any, err error) {
	canon, err := NormalizeCertKeyType(string(kt))
	if err != nil {
		return nil, nil, err
	}
	switch canon {
	case CertKeyECDSAP384:
		sk, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		return &sk.PublicKey, sk, nil
	case CertKeyECDSAP256:
		sk, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		return &sk.PublicKey, sk, nil
	case CertKeyEd25519:
		pk, sk, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		return pk, sk, nil
	case CertKeyMLDSA65:
		sk, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			return nil, nil, err
		}
		return sk.PublicKey(), sk, nil
	case CertKeyMLDSA87:
		sk, err := mldsa.GenerateKey(mldsa.MLDSA87())
		if err != nil {
			return nil, nil, err
		}
		return sk.PublicKey(), sk, nil
	default:
		return nil, nil, fmt.Errorf("tls: unsupported certificate key type %q", kt)
	}
}

func generateCert(spec CertSpec, ca *GeneratedCert) (*GeneratedCert, error) {
	kt, err := NormalizeCertKeyType(string(spec.KeyType))
	if err != nil {
		return nil, err
	}
	pub, priv, err := generateKeyPairForCert(kt)
	if err != nil {
		return nil, fmt.Errorf("tls: generate keypair: %w", err)
	}

	validFor := spec.ValidFor
	if validFor <= 0 {
		if spec.IsCA {
			validFor = 365 * 24 * time.Hour
		} else {
			validFor = 90 * 24 * time.Hour
		}
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("tls: generate serial: %w", err)
	}

	org := spec.Organization
	if len(org) == 0 {
		org = []string{"Longbow"}
	}

	var parsedURIs []*url.URL
	for _, rawURI := range spec.URIStrings {
		rawURI = strings.TrimSpace(rawURI)
		if rawURI == "" {
			continue
		}
		u, err := url.Parse(rawURI)
		if err != nil {
			return nil, fmt.Errorf("tls: invalid SAN URI %q: %w", rawURI, err)
		}
		parsedURIs = append(parsedURIs, u)
	}

	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   spec.CommonName,
			Organization: org,
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(validFor),
		BasicConstraintsValid: true,
		DNSNames:              spec.DNSNames,
		IPAddresses:           spec.IPAddresses,
		URIs:                  parsedURIs,
	}

	if spec.IsCA {
		tmpl.IsCA = true
		tmpl.KeyUsage = x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature
	} else {
		tmpl.KeyUsage = x509.KeyUsageDigitalSignature
		// KeyEncipherment applies to RSA/EC key-exchange compatibility alongside ECDHE/ML-KEM.
		if kt == CertKeyECDSAP256 || kt == CertKeyECDSAP384 {
			tmpl.KeyUsage |= x509.KeyUsageKeyEncipherment
		}
		if len(spec.ExtKeyUsage) > 0 {
			tmpl.ExtKeyUsage = spec.ExtKeyUsage
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
		}
	}

	parent := tmpl
	signer := priv
	if ca != nil {
		if ca.Cert == nil || ca.Key == nil {
			return nil, errors.New("tls: CA certificate and key are required")
		}
		parent = ca.Cert
		signer = ca.Key
	}

	// Ensure signer satisfies crypto.Signer when signing classically.
	if !spec.IsCA && ca != nil {
		if _, ok := signer.(crypto.Signer); !ok {
			return nil, errors.New("tls: CA key does not implement crypto.Signer")
		}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		return nil, fmt.Errorf("tls: create x509 certificate: %w", err)
	}
	parsedCert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("tls: parse generated certificate: %w", err)
	}

	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, fmt.Errorf("tls: marshal private key: %w", err)
	}
	defer ZeroizeBytes(keyDER)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	return &GeneratedCert{
		KeyType: kt,
		Cert:    parsedCert,
		CertDER: der,
		CertPEM: certPEM,
		KeyPEM:  keyPEM,
		Key:     priv,
	}, nil
}

// WriteCertPairPEM writes a certificate and private key PEM pair into dir using
// strict file permissions (0600 on keys, 0644 on certificates).
func WriteCertPairPEM(dir, prefix string, gc *GeneratedCert) (certPath, keyPath string, err error) {
	if gc == nil {
		return "", "", errors.New("tls: generated cert is nil")
	}
	cleanDir := filepath.Clean(dir)
	if err := os.MkdirAll(cleanDir, 0o700); err != nil {
		return "", "", fmt.Errorf("tls: create output dir: %w", err)
	}
	certPath = filepath.Join(cleanDir, prefix+".crt")
	keyPath = filepath.Join(cleanDir, prefix+".key")
	if err := os.WriteFile(certPath, gc.CertPEM, 0o600); err != nil {
		return "", "", fmt.Errorf("tls: write cert %s: %w", certPath, err)
	}
	if err := os.WriteFile(keyPath, gc.KeyPEM, 0o600); err != nil {
		return "", "", fmt.Errorf("tls: write key %s: %w", keyPath, err)
	}
	return certPath, keyPath, nil
}

// GenerateCertBundle generates a CA plus server and client mTLS certificates
// and writes ca.crt, ca.key, server.crt, server.key, client.crt, client.key to outDir.
func GenerateCertBundle(outDir string, spec CertSpec) (*CertBundlePaths, error) {
	kt, err := NormalizeCertKeyType(string(spec.KeyType))
	if err != nil {
		return nil, err
	}
	dnsNames := spec.DNSNames
	if len(dnsNames) == 0 {
		dnsNames = []string{"localhost", "*.longbow.svc.cluster.local"}
	}
	ips := spec.IPAddresses
	if len(ips) == 0 {
		ips = []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	}

	caSpec := CertSpec{
		CommonName:   "longbow-ca",
		Organization: spec.Organization,
		ValidFor:     spec.ValidFor,
		KeyType:      kt,
		IsCA:         true,
	}
	ca, err := GenerateCA(caSpec)
	if err != nil {
		return nil, err
	}
	defer ca.Zeroize()

	caCertPath, caKeyPath, err := WriteCertPairPEM(outDir, "ca", ca)
	if err != nil {
		return nil, err
	}

	srvCN := spec.CommonName
	if srvCN == "" {
		srvCN = "longbow-server"
	}
	srvCert, err := GenerateLeafCert(CertSpec{
		CommonName:   srvCN,
		Organization: spec.Organization,
		DNSNames:     dnsNames,
		IPAddresses:  ips,
		URIStrings:   spec.URIStrings,
		ValidFor:     spec.ValidFor,
		KeyType:      kt,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, ca)
	if err != nil {
		return nil, err
	}
	defer srvCert.Zeroize()

	srvCertPath, srvKeyPath, err := WriteCertPairPEM(outDir, "server", srvCert)
	if err != nil {
		return nil, err
	}

	cliCert, err := GenerateLeafCert(CertSpec{
		CommonName:   "longbow-client",
		Organization: spec.Organization,
		DNSNames:     dnsNames,
		IPAddresses:  ips,
		URIStrings:   spec.URIStrings,
		ValidFor:     spec.ValidFor,
		KeyType:      kt,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca)
	if err != nil {
		return nil, err
	}
	defer cliCert.Zeroize()

	cliCertPath, cliKeyPath, err := WriteCertPairPEM(outDir, "client", cliCert)
	if err != nil {
		return nil, err
	}

	return &CertBundlePaths{
		Dir:            filepath.Clean(outDir),
		CACertFile:     caCertPath,
		CAKeyFile:      caKeyPath,
		ServerCertFile: srvCertPath,
		ServerKeyFile:  srvKeyPath,
		ClientCertFile: cliCertPath,
		ClientKeyFile:  cliKeyPath,
		KeyType:        string(kt),
	}, nil
}
