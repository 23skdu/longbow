package security

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func TestMLDSASignerAndTamperRejection(t *testing.T) {
	for _, alg := range []string{SigAlgMLDSA65, SigAlgMLDSA87} {
		signer, err := NewMLDSASignerFromSeed(alg, []byte("deterministic-test-seed"))
		require.NoError(t, err)
		defer signer.Close()

		msg := []byte(`{"backup_id":"bk-1","digest":"abc"}`)
		sig, err := signer.Sign(msg)
		require.NoError(t, err)
		require.NoError(t, signer.Verify(msg, sig))
		require.NoError(t, VerifyMLDSASignature(alg, signer.PublicKeyBytes(), msg, sig))

		// Tampered message must fail.
		require.Error(t, VerifyMLDSASignature(alg, signer.PublicKeyBytes(), []byte(`{"backup_id":"bk-2"}`), sig))

		// Tampered signature must fail.
		badSig := append([]byte(nil), sig...)
		badSig[len(badSig)-1] ^= 0xff
		require.Error(t, signer.Verify(msg, badSig))
	}
}

func TestOIDCManagerValidatesMLDSAJWTAndJWKS(t *testing.T) {
	for _, tc := range []struct {
		name      string
		alg       string
		jwtMethod jwt.SigningMethod
	}{
		{name: "MLDSA65", alg: "MLDSA65", jwtMethod: SigningMethodMLDSA65},
		{name: "MLDSA87", alg: "MLDSA87", jwtMethod: SigningMethodMLDSA87},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signer, err := NewMLDSASigner(tc.alg)
			require.NoError(t, err)
			defer signer.Close()

			jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"keys": []map[string]any{
						{
							"kty": "AKP",
							"alg": tc.alg,
							"kid": signer.KeyID(),
							"use": "sig",
							"pub": base64.RawURLEncoding.EncodeToString(signer.PublicKeyBytes()),
						},
					},
				})
			}))
			t.Cleanup(jwksSrv.Close)

			m := NewOIDCManager(OIDCConfig{
				Enabled: true,
				Issuers: []OIDCIssuerConfig{{
					Provider:    OIDCProviderGeneric,
					IssuerURL:   "https://pqc-idp.example",
					JWKSURL:     jwksSrv.URL,
					Audience:    "longbow",
					AllowedAlgs: []string{tc.alg},
				}},
			})

			now := time.Now()
			tok := jwt.NewWithClaims(tc.jwtMethod, jwt.MapClaims{
				"iss":       "https://pqc-idp.example",
				"aud":       "longbow",
				"sub":       "pqc-user-1",
				"tenant_id": "acme",
				"groups":    []string{"writer"},
				"jti":       "pqc-jti-" + tc.alg,
				"exp":       now.Add(15 * time.Minute).Unix(),
				"iat":       now.Add(-time.Minute).Unix(),
			})
			tok.Header["kid"] = signer.KeyID()
			signed, err := tok.SignedString(signer)
			require.NoError(t, err)

			claims, err := m.ValidateToken(context.Background(), signed)
			require.NoError(t, err)
			require.Equal(t, "pqc-user-1", claims.Subject)
			tenant := claims.ToTenantContext()
			require.Equal(t, "acme", tenant.TenantID)
			require.Contains(t, tenant.Roles, "writer")

			// Tampered JWT signature must be rejected.
			bad := signed[:len(signed)-4] + "AAAA"
			_, err = m.ValidateToken(context.Background(), bad)
			require.Error(t, err)
		})
	}
}

func TestFlexibleDigestVerification(t *testing.T) {
	payload := []byte("cnsa-2.0-integrity-test")

	d384 := DigestSHA384Hex(payload)
	ok, alg := VerifyFlexibleDigestHex(payload, d384)
	require.True(t, ok)
	require.Equal(t, "sha384", alg)

	d3 := "sha3-384:" + DigestSHA3_384Hex(payload)
	ok, alg = VerifyFlexibleDigestHex(payload, d3)
	require.True(t, ok)
	require.Equal(t, "sha3-384", alg)

	// Legacy SHA-256 backward compatibility.
	d256 := DigestSHA256Hex(payload)
	ok, alg = VerifyFlexibleDigestHex(payload, d256)
	require.True(t, ok)
	require.Equal(t, "sha256", alg)

	ok, _ = VerifyFlexibleDigestHex([]byte("tampered"), d384)
	require.False(t, ok)
}

func FuzzVerifyFlexibleDigestHex(f *testing.F) {
	f.Add([]byte("abc"), DigestSHA384Hex([]byte("abc")))
	f.Add([]byte("abc"), DigestSHA256Hex([]byte("abc")))
	f.Fuzz(func(t *testing.T, data []byte, digest string) {
		_, _ = VerifyFlexibleDigestHex(data, digest)
	})
}

func BenchmarkMLDSA65SignVerify(b *testing.B) {
	signer, err := NewMLDSASigner(SigAlgMLDSA65)
	if err != nil {
		b.Fatal(err)
	}
	defer signer.Close()
	msg := []byte(`{"backup_id":"bk-bench","digest":"sha384"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sig, err := signer.Sign(msg)
		if err != nil {
			b.Fatal(err)
		}
		if err := signer.Verify(msg, sig); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMLKEM768X25519WrapUnwrap(b *testing.B) {
	ctx := context.Background()
	kp, err := NewMLKEMKeyProvider(KEMMLKEM768X25519)
	if err != nil {
		b.Fatal(err)
	}
	defer kp.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, wrapped, err := kp.GenerateDEK(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := kp.UnwrapDEK(ctx, wrapped); err != nil {
			b.Fatal(err)
		}
	}
}
