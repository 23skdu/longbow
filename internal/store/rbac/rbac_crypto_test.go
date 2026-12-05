package rbac

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/23skdu/longbow/internal/security/secrets"
	"github.com/stretchr/testify/require"
)

func TestRBACUsesSHA384AndAcceptsLegacySHA256(t *testing.T) {
	mgr := NewRBACManager()
	require.Equal(t, APIKeyHashAlgorithm, mgr.HashAlgorithm())

	ak, raw, err := mgr.CreateAPIKeyWithOptions(APIKeyOptions{
		Name: "cnsa-writer",
		Role: RoleWriter,
	})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(ak.KeyHash, "sha384:"))
	ok, err := mgr.ValidateAPIKey(raw)
	require.NoError(t, err)
	require.True(t, ok)

	// Persist a legacy SHA-256 API key record into a secret store and verify LoadAll + auth succeed.
	mem := secrets.NewMemoryStore()
	legacyRaw := "legacy-api-key-secret-value-123456"
	legacyHash := legacySHA256Hash(legacyRaw)
	legacyAK := APIKey{
		KeyID:       "key_legacy_sha256",
		KeyHash:     legacyHash,
		Name:        "legacy-reader",
		Role:        RoleReader,
		Permissions: rolePermissions[RoleReader],
		Enabled:     true,
	}
	meta, err := json.Marshal(legacyAK)
	require.NoError(t, err)
	require.NoError(t, mem.Put(context.Background(), secrets.StoredKey{
		KeyID: legacyAK.KeyID,
		Kind:  secrets.KindAPIKey,
		Raw:   legacyRaw,
		Meta:  meta,
	}))

	loaded, err := NewRBACManagerWithStore(context.Background(), mem)
	require.NoError(t, err)
	ok, err = loaded.ValidateAPIKey(legacyRaw)
	require.NoError(t, err)
	require.True(t, ok)
}

func FuzzVerifyStoredAPIKeyHash(f *testing.F) {
	f.Add("sha384:abc", "secret")
	f.Add(legacySHA256Hash("secret"), "secret")
	f.Fuzz(func(t *testing.T, expectedHash, raw string) {
		_ = verifyStoredAPIKeyHash(expectedHash, raw)
	})
}
