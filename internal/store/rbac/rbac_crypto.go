package rbac

import (
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/hex"
	"strings"
)

const (
	// APIKeyHashAlgorithm names the active CNSA 2.0 digest algorithm used for API keys.
	APIKeyHashAlgorithm = "sha384"

	apiKeyHashPrefix = "sha384:"              // #nosec G101 - digest format prefix constant, not a secret
	apiKeyHashDomain = "longbow-rbac-key-v2:" // #nosec G101 - hash domain separator constant, not a secret
)

func hashAPIKeySecret(raw string) string {
	sum := sha512.Sum384([]byte(apiKeyHashDomain + raw))
	return apiKeyHashPrefix + hex.EncodeToString(sum[:])
}

func legacySHA256Hash(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func verifyStoredAPIKeyHash(expectedHash, raw string) bool {
	if expectedHash == "" {
		return false
	}
	if strings.HasPrefix(expectedHash, apiKeyHashPrefix) {
		got := hashAPIKeySecret(raw)
		return subtle.ConstantTimeCompare([]byte(expectedHash), []byte(got)) == 1
	}
	// Legacy compatibility for SHA-256 stored key hashes created prior to CNSA 2.0 upgrade.
	gotLegacy := legacySHA256Hash(raw)
	return subtle.ConstantTimeCompare([]byte(expectedHash), []byte(gotLegacy)) == 1
}

// HashAlgorithm returns the API key digest algorithm configured on the RBAC manager.
func (r *RBACManager) HashAlgorithm() string {
	return APIKeyHashAlgorithm
}

// ActiveKeyCount returns the number of enabled API keys registered in memory.
func (r *RBACManager) ActiveKeyCount() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.keyIDs)
}
