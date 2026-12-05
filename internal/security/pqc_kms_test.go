package security

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDeriveKEKPassphraseAndHKDF(t *testing.T) {
	ctx := context.Background()
	kp1, salt, err := NewLocalKeyProviderFromPassphrase("correct-horse-battery-staple", nil)
	require.NoError(t, err)
	require.Len(t, salt, 16)

	dek, wrapped, err := kp1.GenerateDEK(ctx)
	require.NoError(t, err)
	defer ZeroizeBytes(dek)

	// Re-deriving with the same salt must unwrap the previously wrapped DEK.
	kp2, usedSalt, err := NewLocalKeyProviderFromPassphrase("correct-horse-battery-staple", salt)
	require.NoError(t, err)
	require.Equal(t, salt, usedSalt)

	unwrapped, err := kp2.UnwrapDEK(ctx, wrapped)
	require.NoError(t, err)
	require.Equal(t, dek, unwrapped)

	// Different salt produces a different KEK and fails unwrapping.
	kp3, salt3, err := NewLocalKeyProviderFromPassphrase("correct-horse-battery-staple", nil)
	require.NoError(t, err)
	require.NotEqual(t, salt, salt3)
	_, err = kp3.UnwrapDEK(ctx, wrapped)
	require.Error(t, err)

	// HKDF-SHA384 produces a 32-byte key and rejects empty input.
	kek, err := DeriveKEKWithHKDF([]byte("high-entropy-ikm"), []byte("salt"), "longbow-test")
	require.NoError(t, err)
	require.Len(t, kek, 32)
	_, err = DeriveKEKWithHKDF(nil, nil, "")
	require.Error(t, err)

	// Closing LocalKeyProvider zeros and clears held KEK material.
	kp1.Close()
	activeID, err := kp1.ActiveKeyID(ctx)
	require.NoError(t, err)
	require.Empty(t, activeID)
	_, err = kp1.UnwrapDEK(ctx, wrapped)
	require.Error(t, err)
}

func TestTokenGeneratorMLDSA65AndForgeryRejection(t *testing.T) {
	gen, err := NewTokenGenerator("longbow-issuer", "longbow-api")
	require.NoError(t, err)

	tok, err := gen.GenerateToken(Claims{
		Sub:   "user-42",
		Email: "user42@example.com",
		Admin: true,
	})
	require.NoError(t, err)
	parts := strings.Split(tok, ".")
	require.Len(t, parts, 2)

	claims, err := gen.ValidateToken(tok)
	require.NoError(t, err)
	require.Equal(t, "user-42", claims.Sub)
	require.Equal(t, "longbow-issuer", claims.Iss)
	require.Equal(t, "longbow-api", claims.Aud)
	require.True(t, claims.Admin)

	// Unsigned base64 payload must be rejected.
	rawPayload, _ := json.Marshal(Claims{Sub: "attacker", Iss: "longbow-issuer", Aud: "longbow-api", Exp: time.Now().Add(time.Hour).Unix()})
	_, err = gen.ValidateToken(base64.RawURLEncoding.EncodeToString(rawPayload))
	require.ErrorIs(t, err, ErrInvalidToken)

	// Tampered payload with original signature must fail ML-DSA-65 verification.
	tampered := base64.RawURLEncoding.EncodeToString(rawPayload) + "." + parts[1]
	_, err = gen.ValidateToken(tampered)
	require.ErrorIs(t, err, ErrInvalidToken)

	// Cross-generator signature must be rejected.
	otherGen, err := NewTokenGenerator("longbow-issuer", "longbow-api")
	require.NoError(t, err)
	otherTok, err := otherGen.GenerateToken(Claims{Sub: "user-42"})
	require.NoError(t, err)
	_, err = gen.ValidateToken(otherTok)
	require.ErrorIs(t, err, ErrInvalidToken)

	// Mismatched expected issuer/audience fails validation.
	wrongIss, err := NewTokenGenerator("wrong-issuer", "longbow-api")
	require.NoError(t, err)
	wrongIss.signingKey = gen.signingKey
	tokWrongIss, err := wrongIss.GenerateToken(Claims{Sub: "user-42"})
	require.NoError(t, err)
	_, err = gen.ValidateToken(tokWrongIss)
	require.ErrorIs(t, err, ErrInvalidToken)
}

func TestVaultTransitUsesPQCHTTPTransport(t *testing.T) {
	vp, err := NewVaultTransitKeyProvider("https://vault.internal:8200", "tok", "transit", "longbow")
	require.NoError(t, err)
	tr, ok := vp.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.NotNil(t, tr.TLSClientConfig)
	require.Equal(t, uint16(tls.VersionTLS13), tr.TLSClientConfig.MinVersion)
	require.Contains(t, tr.TLSClientConfig.CurvePreferences, tls.X25519MLKEM768)
}

func FuzzTokenGeneratorValidate(f *testing.F) {
	f.Add("")
	f.Add("abc.def")
	f.Add("e30.e30")
	gen, err := NewTokenGenerator("iss", "aud")
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, tok string) {
		if len(tok) > 16384 {
			return
		}
		_, _ = gen.ValidateToken(tok)
	})
}
