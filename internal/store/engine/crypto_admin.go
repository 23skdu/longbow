package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/23skdu/longbow/internal/security"
	"github.com/23skdu/longbow/internal/storage"
	"github.com/23skdu/longbow/internal/store/rbac"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SetCertReloader attaches the active TLS certificate reloader for sanitized admin status queries.
func (s *VectorStore) SetCertReloader(cr *security.CertReloader) {
	s.configMu.Lock()
	defer s.configMu.Unlock()
	s.certReloader = cr
}

// SetManifestSigner installs a FIPS 204 ML-DSA signer for backup SnapshotManifest attestations.
func (s *VectorStore) SetManifestSigner(signer *security.MLDSASigner) {
	s.configMu.Lock()
	defer s.configMu.Unlock()
	s.manifestSigner = signer
	if s.backupManager != nil {
		s.backupManager.mu.Lock()
		s.backupManager.config.ManifestSigner = signer
		s.backupManager.mu.Unlock()
	}
}

func (s *VectorStore) resolveManifestSigner() *security.MLDSASigner {
	if s == nil {
		return nil
	}
	s.configMu.RLock()
	signer := s.manifestSigner
	bm := s.backupManager
	s.configMu.RUnlock()
	if signer != nil {
		return signer
	}
	if bm != nil {
		bm.mu.RLock()
		cfgSigner := bm.config.ManifestSigner
		alg := strings.TrimSpace(bm.config.ManifestSignatureAlg)
		bm.mu.RUnlock()
		if cfgSigner != nil {
			return cfgSigner
		}
		if strings.EqualFold(alg, "none") {
			return nil
		}
		if alg != "" {
			if created, err := security.NewMLDSASigner(alg); err == nil {
				s.SetManifestSigner(created)
				return created
			}
		}
	}
	return nil
}

// CryptoPosture returns a sanitized snapshot of Longbow's active TLS, storage encryption,
// OIDC federation, RBAC hashing, and backup signature/digest configuration without exposing secrets.
func (s *VectorStore) CryptoPosture() security.CryptoPosture {
	s.configMu.RLock()
	cr := s.certReloader
	oidcMgr := s.oidcManager
	rbacMgr := s.rbacManager
	bm := s.backupManager
	signer := s.manifestSigner
	s.configMu.RUnlock()

	var tlsPosture security.TLSPosture
	if cr != nil {
		tlsPosture = cr.Status()
	}

	storagePosture := storage.DefaultCipherEngine().Posture()

	var oidcPosture security.OIDCPosture
	if oidcMgr != nil && oidcMgr.Enabled() {
		issuers := oidcMgr.ListIssuers()
		oidcPosture.Enabled = true
		oidcPosture.IssuerCount = len(issuers)
		algSet := map[string]struct{}{}
		for _, iss := range issuers {
			if iss.Provider == security.OIDCProviderAWS {
				oidcPosture.AWSIAMIssuers++
			}
			if iss.StrictRoleMapping {
				oidcPosture.StrictMappingOn = true
			}
			for _, a := range iss.AllowedAlgs {
				algSet[a] = struct{}{}
			}
		}
		for a := range algSet {
			oidcPosture.AllowedAlgs = append(oidcPosture.AllowedAlgs, a)
		}
	}

	rbacPosture := security.RBACPosture{
		HashAlgorithm: rbac.APIKeyHashAlgorithm,
		TokenSigAlg:   security.SigAlgMLDSA65,
	}
	if rbacMgr != nil {
		rbacPosture.HashAlgorithm = rbacMgr.HashAlgorithm()
		rbacPosture.ActiveKeys = rbacMgr.ActiveKeyCount()
	}

	backupPosture := security.BackupPosture{
		DigestAlgorithm: "sha384",
	}
	if bm != nil {
		bm.mu.RLock()
		backupPosture.RequireEncryption = bm.config.RequireEncryption
		backupPosture.EncryptionMode = bm.config.EncryptionMode
		if bm.config.ManifestSigner != nil {
			backupPosture.ManifestSigAlg = bm.config.ManifestSigner.Algorithm()
			backupPosture.ManifestKeyID = bm.config.ManifestSigner.KeyID()
		}
		bm.mu.RUnlock()
	}
	if signer != nil {
		backupPosture.ManifestSigAlg = signer.Algorithm()
		backupPosture.ManifestKeyID = signer.KeyID()
	}

	return security.CryptoPosture{
		TLS:     tlsPosture,
		Storage: storagePosture,
		OIDC:    oidcPosture,
		RBAC:    rbacPosture,
		Backup:  backupPosture,
	}
}

// RotateEncryptionKey rotates the active KEK/DEK on the process CipherEngine and logs an audit entry.
func (s *VectorStore) RotateEncryptionKey(ctx context.Context) (string, security.CryptoPosture, error) {
	ce := storage.DefaultCipherEngine()
	if ce == nil {
		s.AuditLogger().RecordEvent(ctx, "", "", "rotate_encryption_key", "cipher_engine", "crypto", false, "encryption at rest is disabled")
		return "", s.CryptoPosture(), errors.New("encryption at rest is disabled")
	}
	newID, err := ce.RotateKeyAndDEK(ctx)
	if err != nil {
		s.AuditLogger().RecordEvent(ctx, "", "", "rotate_encryption_key", "cipher_engine", "crypto", false, err.Error())
		return "", s.CryptoPosture(), err
	}
	s.AuditLogger().RecordEvent(ctx, "", "", "rotate_encryption_key", newID, "crypto", true, "rotated KEK and DEK")
	return newID, s.CryptoPosture(), nil
}

func (s *VectorStore) adminCryptoHTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeRESTError(w, "admin_crypto", r.Method, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		writeRESTJSON(w, "admin_crypto", r.Method, http.StatusOK, map[string]any{
			"posture":      s.CryptoPosture(),
			"generated_at": time.Now().UTC().Format(time.RFC3339),
		})
	})
}

func (s *VectorStore) adminCryptoRotateHTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeRESTError(w, "admin_crypto_rotate", r.Method, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		newID, posture, err := s.RotateEncryptionKey(r.Context())
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "disabled") {
				code = http.StatusConflict
			}
			writeRESTError(w, "admin_crypto_rotate", r.Method, code, err.Error())
			return
		}
		writeRESTJSON(w, "admin_crypto_rotate", r.Method, http.StatusOK, map[string]any{
			"status":     "rotated",
			"new_key_id": newID,
			"posture":    posture,
		})
	})
}

func (s *VectorStore) handleCryptoAction(ctx context.Context, action *flight.Action, stream flight.FlightService_DoActionServer) (bool, error) {
	switch action.Type {
	case "GetCryptoPosture":
		if _, err := s.AuthorizeDatasetAccess(ctx, PermAdmin, ""); err != nil {
			return true, err
		}
		body, _ := json.Marshal(s.CryptoPosture())
		return true, stream.Send(&flight.Result{Body: body})

	case "RotateEncryptionKey":
		if _, err := s.AuthorizeDatasetAccess(ctx, PermAdmin, ""); err != nil {
			return true, err
		}
		newID, posture, err := s.RotateEncryptionKey(ctx)
		if err != nil {
			if strings.Contains(err.Error(), "disabled") {
				return true, status.Error(codes.FailedPrecondition, err.Error())
			}
			return true, status.Errorf(codes.Internal, "%v", err)
		}
		body, _ := json.Marshal(map[string]any{
			"status":     "rotated",
			"new_key_id": newID,
			"posture":    posture,
		})
		return true, stream.Send(&flight.Result{Body: body})
	}
	return false, nil
}
