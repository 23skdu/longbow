package metrics

import (
	"crypto/tls"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// PQCTLSHandshakesTotal tracks completed or rejected TLS handshakes by role,
	// negotiated curve/KEM, and outcome.
	PQCTLSHandshakesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "longbow_pqc_tls_handshakes_total",
			Help: "Total TLS handshakes grouped by role, key-exchange curve, and status",
		},
		[]string{"role", "curve", "status"},
	)

	// PQCEnvelopeOpsTotal tracks LBE1/LBE2 envelope seal, open, stream, and migration operations.
	PQCEnvelopeOpsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "longbow_pqc_envelope_ops_total",
			Help: "Total envelope encryption operations by format version, operation, and status",
		},
		[]string{"version", "op", "status"},
	)

	// PQCKEMOpsTotal tracks ML-KEM and hybrid HPKE encapsulation, decapsulation, and rotation operations.
	PQCKEMOpsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "longbow_pqc_kem_ops_total",
			Help: "Total ML-KEM and hybrid HPKE key wrapping operations",
		},
		[]string{"kem", "op", "status"},
	)

	// PQCSigOpsTotal tracks FIPS 204 ML-DSA signing and verification operations.
	PQCSigOpsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "longbow_pqc_sig_ops_total",
			Help: "Total FIPS 204 ML-DSA signature sign and verify operations",
		},
		[]string{"alg", "op", "status"},
	)

	// AWSIAMFederationTotal tracks AWS IRSA, EKS Pod Identity, and STS federation evaluations.
	AWSIAMFederationTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "longbow_aws_iam_federation_total",
			Help: "Total AWS IAM/EKS workload identity federation evaluations",
		},
		[]string{"mechanism", "outcome"},
	)
)

// IsHybridPQCCurve reports whether curve is a post-quantum hybrid or pure ML-KEM
// key-exchange group in Go crypto/tls.
func IsHybridPQCCurve(curve tls.CurveID) bool {
	switch curve {
	case tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024:
		return true
	default:
		return false
	}
}

// CurveIDName returns a stable human-readable metric label for a tls.CurveID.
func CurveIDName(curve tls.CurveID) string {
	switch curve {
	case tls.X25519MLKEM768:
		return "X25519MLKEM768"
	case tls.SecP256r1MLKEM768:
		return "SecP256r1MLKEM768"
	case tls.SecP384r1MLKEM1024:
		return "SecP384r1MLKEM1024"
	case tls.X25519:
		return "X25519"
	case tls.CurveP256:
		return "P256"
	case tls.CurveP384:
		return "P384"
	case tls.CurveP521:
		return "P521"
	case 0:
		return "none"
	default:
		return fmt.Sprintf("curve_%d", curve)
	}
}
