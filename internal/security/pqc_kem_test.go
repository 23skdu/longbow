package security

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMLKEMKeyProviderSuitesAndRotation(t *testing.T) {
	ctx := context.Background()
	suites := []string{
		KEMMLKEM768,
		KEMMLKEM1024,
		KEMMLKEM768X25519,
		KEMMLKEM768P256,
		KEMMLKEM1024P384,
	}

	for _, kemID := range suites {
		t.Run(kemID, func(t *testing.T) {
			kp, err := NewMLKEMKeyProvider(kemID)
			require.NoError(t, err)
			defer kp.Close()

			suite := kp.Suite()
			require.Equal(t, CipherAES256GCM, suite.CipherID)
			require.Equal(t, kemID, suite.KEMID)
			require.Equal(t, KDFHKDFSHA384, suite.KDFID)

			id1, err := kp.ActiveKeyID(ctx)
			require.NoError(t, err)
			require.Equal(t, "pq-v1", id1)

			pubID, pubBytes, err := kp.ActivePublicKey()
			require.NoError(t, err)
			require.Equal(t, id1, pubID)
			require.NotEmpty(t, pubBytes)

			dek1, wrapped1, err := kp.GenerateDEK(ctx)
			require.NoError(t, err)
			require.Len(t, dek1, 32)
			require.Equal(t, kemID, wrapped1.KEMID)

			unwrapped1, err := kp.UnwrapDEK(ctx, wrapped1)
			require.NoError(t, err)
			require.Equal(t, dek1, unwrapped1)

			// Rotate KEK to pq-v2 and verify zero-downtime unwrap of pq-v1 wrapped DEKs.
			id2, err := kp.RotateKey(ctx)
			require.NoError(t, err)
			require.Equal(t, "pq-v2", id2)

			stillUnwrapped, err := kp.UnwrapDEK(ctx, wrapped1)
			require.NoError(t, err)
			require.Equal(t, dek1, stillUnwrapped)

			// Tampering wrapped ciphertext must fail HPKE authentication.
			tampered := wrapped1
			tampered.Ciphertext = append([]byte(nil), wrapped1.Ciphertext...)
			tampered.Ciphertext[len(tampered.Ciphertext)-1] ^= 0xff
			_, err = kp.UnwrapDEK(ctx, tampered)
			require.Error(t, err)

			// Mismatched KEM ID must be rejected.
			badKEM := wrapped1
			badKEM.KEMID = "unknown-kem"
			_, err = kp.UnwrapDEK(ctx, badKEM)
			require.Error(t, err)
		})
	}
}

func TestMLKEMDeterministicSeedAndConfigFactory(t *testing.T) {
	ctx := context.Background()
	seed := make([]byte, 32)
	_, err := rand.Read(seed)
	require.NoError(t, err)

	kp1, err := NewMLKEMKeyProviderFromSeed(KEMMLKEM768X25519, seed)
	require.NoError(t, err)
	dek, wrapped, err := kp1.GenerateDEK(ctx)
	require.NoError(t, err)

	// Recreate via NewKeyProviderFromConfig with same seed.
	kp2, err := NewMLKEMKeyProviderFromSeed(KEMMLKEM768X25519, seed)
	require.NoError(t, err)
	unwrapped, err := kp2.UnwrapDEK(ctx, wrapped)
	require.NoError(t, err)
	require.Equal(t, dek, unwrapped)

	kpCfg, err := NewKeyProviderFromConfig(KMSConfig{
		Provider:     "hpke-mlkem1024-p384",
		MasterKeyHex: hex.EncodeToString(seed),
	})
	require.NoError(t, err)
	require.Equal(t, KEMMLKEM1024P384, DescribeKeyProvider(kpCfg).KEMID)
}

func FuzzOpenDEKWithHPKEPrivateKey(f *testing.F) {
	f.Add([]byte{0, 0})
	f.Add([]byte{4, 0, 1, 2, 3, 4})
	kp, err := NewMLKEMKeyProvider(KEMMLKEM768X25519)
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 8192 {
			return
		}
		_, _ = kp.UnwrapDEK(context.Background(), WrappedDEK{
			KeyID:      "pq-v1",
			KEMID:      KEMMLKEM768X25519,
			Ciphertext: data,
		})
	})
}
