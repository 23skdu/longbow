package security

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func TestCanonicalIAMRoleARN(t *testing.T) {
	canon, acct := CanonicalIAMRoleARN("arn:aws:sts::123456789012:assumed-role/longbow-writer/pod-abc")
	require.Equal(t, "arn:aws:iam::123456789012:role/longbow-writer", canon)
	require.Equal(t, "123456789012", acct)

	canon2, acct2 := CanonicalIAMRoleARN("arn:aws-us-gov:iam::210987654321:role/service-role/longbow")
	require.Equal(t, "arn:aws-us-gov:iam::210987654321:role/service-role/longbow", canon2)
	require.Equal(t, "210987654321", acct2)

	short, acct3 := CanonicalIAMRoleARN("not-an-arn")
	require.Equal(t, "not-an-arn", short)
	require.Equal(t, "", acct3)
}

func TestParseEKSSubject(t *testing.T) {
	ns, sa, ok := ParseEKSSubject("system:serviceaccount:ml-prod:vector-worker")
	require.True(t, ok)
	require.Equal(t, "ml-prod", ns)
	require.Equal(t, "vector-worker", sa)

	_, _, ok = ParseEKSSubject("user-123")
	require.False(t, ok)

	_, _, ok = ParseEKSSubject("system:serviceaccount:missing-sa")
	require.False(t, ok)
}

func newAWSTestOIDCManager(t *testing.T, issuerCfg OIDCIssuerConfig) (*OIDCManager, *rsa.PrivateKey) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwks := jose.JSONWebKeySet{
		Keys: []jose.JSONWebKey{{Key: &priv.PublicKey, KeyID: "aws-kid-1", Algorithm: "RS256", Use: "sig"}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	t.Cleanup(srv.Close)

	issuerCfg.JWKSURL = srv.URL
	if len(issuerCfg.AllowedAlgs) == 0 {
		issuerCfg.AllowedAlgs = []string{"RS256"}
	}
	m := NewOIDCManager(OIDCConfig{
		Enabled: true,
		Issuers: []OIDCIssuerConfig{issuerCfg},
	})
	return m, priv
}

func signAWSTestJWT(t *testing.T, priv *rsa.PrivateKey, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "aws-kid-1"
	s, err := tok.SignedString(priv)
	require.NoError(t, err)
	return s
}

func TestEKSIRSARoleDerivationWithoutGroupsClaim(t *testing.T) {
	iss := "https://oidc.eks.us-east-1.amazonaws.com/id/TESTCLUSTER"
	m, priv := newAWSTestOIDCManager(t, OIDCIssuerConfig{
		Provider:          OIDCProviderAWS,
		IssuerURL:         iss,
		Audience:          "sts.amazonaws.com",
		AWSAccountID:      "123456789012",
		TrustPolicyARN:    "arn:aws:iam::123456789012:role/vector-*",
		StrictRoleMapping: true,
		RoleMappings: []IAMRoleMapping{
			{
				K8sNamespace:   "ml-prod",
				ServiceAccount: "vector-worker",
				Role:           "writer",
				TenantID:       "tenant-ml",
				Namespace:      "ml-ns",
				Datasets:       []string{"embeddings-v1"},
				RowFilters:     map[string]string{"env": "prod"},
			},
		},
	})

	now := time.Now()
	tok := signAWSTestJWT(t, priv, jwt.MapClaims{
		"iss": iss,
		"aud": "sts.amazonaws.com",
		"sub": "system:serviceaccount:ml-prod:vector-worker",
		"exp": now.Add(time.Hour).Unix(),
		"iat": now.Add(-time.Minute).Unix(),
		"kubernetes.io": map[string]interface{}{
			"namespace": "ml-prod",
			"serviceaccount": map[string]interface{}{
				"name": "vector-worker",
			},
		},
	})

	claims, err := m.ValidateToken(context.Background(), tok)
	require.NoError(t, err)
	tc := claims.ToTenantContext()
	require.Equal(t, []string{"writer"}, tc.Roles)
	require.Equal(t, "tenant-ml", tc.TenantID)
	require.Equal(t, "ml-ns", tc.Namespace)
	require.Equal(t, []string{"embeddings-v1"}, tc.Datasets)
	require.Equal(t, "prod", tc.RowFilters["env"])
	require.Contains(t, tc.Permissions, "write")
}

func TestAWSIAMTrustPolicyAndPrincipalTags(t *testing.T) {
	iss := "https://oidc.eks.us-west-2.amazonaws.com/id/TAGTEST"
	m, priv := newAWSTestOIDCManager(t, OIDCIssuerConfig{
		Provider:          OIDCProviderAWS,
		IssuerURL:         iss,
		Audience:          "sts.amazonaws.com",
		AWSAccountID:      "123456789012",
		TrustPolicyARN:    "arn:aws:iam::123456789012:role/longbow-*",
		StrictRoleMapping: true,
		RoleMappings: []IAMRoleMapping{
			{
				RoleARNPattern:  "arn:aws:iam::123456789012:role/longbow-ingest-*",
				PrincipalTagKey: "team",
				PrincipalTagVal: "search",
				Role:            "ingest-only",
			},
		},
	})

	now := time.Now()
	// Account mismatch must be rejected.
	badAcct := signAWSTestJWT(t, priv, jwt.MapClaims{
		"iss": iss,
		"aud": "sts.amazonaws.com",
		"sub": "role-bad-acct",
		"arn": "arn:aws:sts::999999999999:assumed-role/longbow-ingest-1/sess",
		"exp": now.Add(time.Hour).Unix(),
		"iat": now.Unix(),
	})
	_, err := m.ValidateToken(context.Background(), badAcct)
	require.Error(t, err)
	require.Contains(t, err.Error(), "account")

	// TrustPolicyARN mismatch must be rejected.
	badTrust := signAWSTestJWT(t, priv, jwt.MapClaims{
		"iss": iss,
		"aud": "sts.amazonaws.com",
		"sub": "role-bad-trust",
		"arn": "arn:aws:sts::123456789012:assumed-role/other-service/sess",
		"exp": now.Add(time.Hour).Unix(),
		"iat": now.Unix(),
	})
	_, err = m.ValidateToken(context.Background(), badTrust)
	require.Error(t, err)
	require.Contains(t, err.Error(), "trust policy")

	// StrictRoleMapping rejects missing PrincipalTag.
	noTag := signAWSTestJWT(t, priv, jwt.MapClaims{
		"iss": iss,
		"aud": "sts.amazonaws.com",
		"sub": "role-no-tag",
		"arn": "arn:aws:sts::123456789012:assumed-role/longbow-ingest-1/sess",
		"exp": now.Add(time.Hour).Unix(),
		"iat": now.Unix(),
	})
	_, err = m.ValidateToken(context.Background(), noTag)
	require.Error(t, err)
	require.Contains(t, err.Error(), "strict role mapping")

	// Valid role ARN + PrincipalTags derives tenant, datasets, and role.
	validTok := signAWSTestJWT(t, priv, jwt.MapClaims{
		"iss": iss,
		"aud": "sts.amazonaws.com",
		"sub": "role-ok",
		"arn": "arn:aws:sts::123456789012:assumed-role/longbow-ingest-alpha/pod-9",
		"https://aws.amazon.com/tags": map[string]interface{}{
			"principal_tags": map[string]interface{}{
				"team":             []string{"search"},
				"longbow:tenant":   "acme-prod",
				"longbow:datasets": "docs, images",
			},
		},
		"exp": now.Add(time.Hour).Unix(),
		"iat": now.Unix(),
	})
	claims, err := m.ValidateToken(context.Background(), validTok)
	require.NoError(t, err)
	tc := claims.ToTenantContext()
	require.Equal(t, []string{"ingest-only"}, tc.Roles)
	require.Equal(t, "acme-prod", tc.TenantID)
	require.Equal(t, []string{"docs", "images"}, tc.Datasets)
}

func TestValidateAWSSTSTokenProof(t *testing.T) {
	var seenHost string
	var seenAuth string
	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHost = r.Host
		seenAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = w.Write([]byte(`<GetCallerIdentityResponse><GetCallerIdentityResult><UserId>AROAEXAMPLE:pod-1</UserId><Account>123456789012</Account><Arn>arn:aws:sts::123456789012:assumed-role/longbow-pod-reader/pod-1</Arn></GetCallerIdentityResult></GetCallerIdentityResponse>`))
	}))
	t.Cleanup(stsSrv.Close)

	m := NewOIDCManager(OIDCConfig{
		Enabled: true,
		Issuers: []OIDCIssuerConfig{{
			Provider:          OIDCProviderAWS,
			IssuerURL:         "https://oidc.eks.us-east-1.amazonaws.com/id/PODID",
			Audience:          "sts.amazonaws.com",
			AWSAccountID:      "123456789012",
			STSEndpoint:       stsSrv.URL,
			TrustPolicyARN:    "arn:aws:iam::123456789012:role/longbow-pod-*",
			StrictRoleMapping: true,
			RoleMappings: []IAMRoleMapping{{
				RoleARNPattern: "arn:aws:iam::123456789012:role/longbow-pod-reader",
				Role:           "reader",
				TenantID:       "pod-tenant",
			}},
		}},
	})

	proof := AWSSTSCallerIdentityProof{
		Method: http.MethodPost,
		URL:    stsSrv.URL + "/",
		Headers: map[string]string{
			"Authorization": "AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE/20261204/us-east-1/sts/aws4_request",
			"Host":          "evil.attacker.example",
		},
		Body: "Action=GetCallerIdentity&Version=2011-06-15",
	}
	raw, err := json.Marshal(proof)
	require.NoError(t, err)
	tok := AWSSTSTokenPrefix + base64.RawURLEncoding.EncodeToString(raw)

	claims, err := m.ValidateToken(context.Background(), tok)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(seenAuth, "AWS4-HMAC-SHA256"))
	require.NotEqual(t, "evil.attacker.example", seenHost)

	tc := claims.ToTenantContext()
	require.Equal(t, []string{"reader"}, tc.Roles)
	require.Equal(t, "pod-tenant", tc.TenantID)

	// SSRF guard: IMDS or arbitrary host must be rejected.
	ssrfProof, err := json.Marshal(AWSSTSCallerIdentityProof{
		Method: http.MethodGet,
		URL:    "http://169.254.169.254/latest/meta-data/iam/security-credentials/",
	})
	require.NoError(t, err)
	_, err = m.ValidateToken(context.Background(), AWSSTSTokenPrefix+base64.RawURLEncoding.EncodeToString(ssrfProof))
	require.Error(t, err)
}

func FuzzMatchWildcard(f *testing.F) {
	f.Add("arn:aws:iam::123456789012:role/longbow-*", "arn:aws:iam::123456789012:role/longbow-reader")
	f.Add("system:serviceaccount:*:worker-?", "system:serviceaccount:ns:worker-1")
	f.Add("", "anything")
	f.Fuzz(func(t *testing.T, pattern, value string) {
		_ = matchWildcard(pattern, value)
	})
}
