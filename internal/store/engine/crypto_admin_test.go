package engine

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/23skdu/longbow/internal/security"
	"github.com/23skdu/longbow/internal/storage"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type cryptoTestActionStream struct {
	ctx     context.Context
	results []*flight.Result
	grpc.ServerStream
}

func (s *cryptoTestActionStream) Context() context.Context { return s.ctx }
func (s *cryptoTestActionStream) Send(res *flight.Result) error {
	s.results = append(s.results, res)
	return nil
}
func (s *cryptoTestActionStream) SetHeader(metadata.MD) error  { return nil }
func (s *cryptoTestActionStream) SendHeader(metadata.MD) error { return nil }
func (s *cryptoTestActionStream) SetTrailer(metadata.MD)       {}
func (s *cryptoTestActionStream) SendMsg(any) error            { return nil }
func (s *cryptoTestActionStream) RecvMsg(any) error            { return nil }

func TestAdminCryptoRESTAndFlightAndRotation(t *testing.T) {
	vs, mgr, _, _, adminRaw := newNamespacePayloadStore(t)
	_, readerRaw, err := mgr.CreateAPIKeyWithOptions(APIKeyOptions{
		Name: "crypto-test-reader",
		Role: RoleReader,
	})
	require.NoError(t, err)

	// Attach a PQC ML-DSA cert reloader so TLS posture is populated without key leakage.
	ca, err := security.GenerateCA(security.CertSpec{
		CommonName: "longbow-test-ca",
		ValidFor:   24 * time.Hour,
		IsCA:       true,
		KeyType:    security.CertKeyMLDSA65,
	})
	require.NoError(t, err)
	defer ca.Zeroize()
	leaf, err := security.GenerateLeafCert(security.CertSpec{
		CommonName: "longbow-node",
		DNSNames:   []string{"localhost"},
		ValidFor:   24 * time.Hour,
		KeyType:    security.CertKeyMLDSA65,
	}, ca)
	require.NoError(t, err)
	defer leaf.Zeroize()

	tlsDir := t.TempDir()
	certPath := filepath.Join(tlsDir, "tls.crt")
	keyPath := filepath.Join(tlsDir, "tls.key")
	caPath := filepath.Join(tlsDir, "ca.crt")
	require.NoError(t, os.WriteFile(certPath, leaf.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, leaf.KeyPEM, 0o600))
	require.NoError(t, os.WriteFile(caPath, ca.CertPEM, 0o600))

	cr, err := security.NewCertReloader(security.TLSConfig{
		Enabled:           true,
		CertFile:          certPath,
		KeyFile:           keyPath,
		CAFile:            caPath,
		RequireClientCert: true,
		MinVersion:        "1.3",
		PQCStrict:         true,
	})
	require.NoError(t, err)
	vs.SetCertReloader(cr)

	signer, err := security.NewMLDSASigner(security.SigAlgMLDSA65)
	require.NoError(t, err)
	defer signer.Close()
	vs.SetManifestSigner(signer)

	mux := http.NewServeMux()
	vs.RegisterHTTPHandlers(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// When no CipherEngine is installed, POST rotate fails closed with 409 Conflict.
	code, _ := doJSONReqWithHeader(t, srv.Client(), http.MethodPost, srv.URL+"/api/v1/admin/crypto/rotate", adminRaw, "", nil)
	require.Equal(t, http.StatusConflict, code)

	// Unauthenticated -> 401; reader -> 403.
	code, _ = doJSONReqWithHeader(t, srv.Client(), http.MethodGet, srv.URL+"/api/v1/admin/crypto", "", "", nil)
	require.Equal(t, http.StatusUnauthorized, code)
	code, _ = doJSONReqWithHeader(t, srv.Client(), http.MethodGet, srv.URL+"/api/v1/admin/crypto", readerRaw, "", nil)
	require.Equal(t, http.StatusForbidden, code)
	code, _ = doJSONReqWithHeader(t, srv.Client(), http.MethodPost, srv.URL+"/api/v1/admin/crypto/rotate", readerRaw, "", nil)
	require.Equal(t, http.StatusForbidden, code)

	// Install ML-KEM-768+X25519 CipherEngine and verify sanitized admin posture + rotation.
	kp, err := security.NewMLKEMKeyProvider(security.KEMMLKEM768X25519)
	require.NoError(t, err)
	ce, err := storage.NewCipherEngine(context.Background(), kp)
	require.NoError(t, err)
	restore := storage.SetDefaultCipherEngine(ce)
	defer restore()

	beforeCipher, err := ce.Seal([]byte("pre-rotation-secret-vector"), []byte("aad:1"))
	require.NoError(t, err)

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/admin/crypto", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+adminRaw)
	resp, err := srv.Client().Do(req)
	require.NoError(t, err)
	rawBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	bodyText := string(rawBody)
	require.NotContains(t, bodyText, adminRaw)
	require.NotContains(t, bodyText, "PRIVATE KEY")
	require.Contains(t, bodyText, security.KEMMLKEM768X25519)

	var getPayload struct {
		Posture security.CryptoPosture `json:"posture"`
	}
	require.NoError(t, json.Unmarshal(rawBody, &getPayload))
	require.True(t, getPayload.Posture.TLS.Enabled)
	require.True(t, getPayload.Posture.TLS.PQCStrict)
	require.Equal(t, "1.3", getPayload.Posture.TLS.MinVersion)
	require.True(t, getPayload.Posture.Storage.EncryptionEnabled)
	require.Equal(t, "LBE2", getPayload.Posture.Storage.EnvelopeVersion)
	require.Equal(t, "sha384", getPayload.Posture.RBAC.HashAlgorithm)
	require.Equal(t, "sha384", getPayload.Posture.Backup.DigestAlgorithm)
	require.Equal(t, security.SigAlgMLDSA65, getPayload.Posture.Backup.ManifestSigAlg)
	oldKeyID := getPayload.Posture.Storage.ActiveKeyID

	// Rotate KEK + DEK via REST admin endpoint.
	code, rotOut := doJSONReqWithHeader(t, srv.Client(), http.MethodPost, srv.URL+"/api/v1/admin/crypto/rotate", adminRaw, "", nil)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "rotated", rotOut["status"])
	newKeyID, _ := rotOut["new_key_id"].(string)
	require.NotEmpty(t, newKeyID)
	require.NotEqual(t, oldKeyID, newKeyID)

	// Pre-rotation ciphertext must still decrypt seamlessly after rotation.
	plainAfter, err := ce.Open(context.Background(), beforeCipher, []byte("aad:1"))
	require.NoError(t, err)
	require.Equal(t, []byte("pre-rotation-secret-vector"), plainAfter)

	// Verify Flight DoAction GetCryptoPosture and RotateEncryptionKey.
	adminCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+adminRaw))
	st := &cryptoTestActionStream{ctx: adminCtx}
	require.NoError(t, vs.DoAction(&flight.Action{Type: "GetCryptoPosture"}, st))
	require.Len(t, st.results, 1)

	stRot := &cryptoTestActionStream{ctx: adminCtx}
	require.NoError(t, vs.DoAction(&flight.Action{Type: "RotateEncryptionKey"}, stRot))
	require.Len(t, stRot.results, 1)

	// Reader must be denied Flight RotateEncryptionKey.
	readerCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+readerRaw))
	err = vs.DoAction(&flight.Action{Type: "RotateEncryptionKey"}, &cryptoTestActionStream{ctx: readerCtx})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.GreaterOrEqual(t, mgr.ActiveKeyCount(), 2)
}

func TestOnlineBackupMLDSAManifestSignatureAndTamperRejection(t *testing.T) {
	mem := memory.NewGoAllocator()
	vs := NewVectorStore(mem, zerolog.Nop(), 1<<28, 1<<28, 0)
	defer func() { _ = vs.Close() }()

	signer, err := security.NewMLDSASigner(security.SigAlgMLDSA65)
	require.NoError(t, err)
	defer signer.Close()
	vs.SetManifestSigner(signer)

	_, err = vs.CreateBackup(BackupConfig{
		BackupDir:      t.TempDir(),
		EncryptionMode: "client",
		KeyID:          signer.KeyID(),
	})
	require.NoError(t, err)

	batch := makeBackupTestBatch(mem, 1, 2)
	defer batch.Release()
	ds := NewDataset("pqc/signed", batch.Schema())
	ds.Records.Append(batch)
	vs.datasets.Store(&map[string]*Dataset{ds.Name: ds})

	meta, err := vs.CreateOnlineBackup(context.Background(), ds.Name, t.TempDir())
	require.NoError(t, err)
	require.Equal(t, "sha384", meta.DigestAlgorithm)
	require.Len(t, meta.Checksum, 96)
	require.Equal(t, security.SigAlgMLDSA65, meta.SignatureAlg)
	require.Equal(t, signer.KeyID(), meta.SignerKeyID)

	rep, err := vs.RestoreWithPITR(context.Background(), PITRConfig{
		BackupID:    meta.BackupID,
		DatasetName: ds.Name,
		VerifyOnly:  true,
	})
	require.NoError(t, err)
	require.True(t, rep.ChecksumsVerified)
	require.True(t, rep.SignatureVerified)
	require.Equal(t, "sha384", rep.DigestAlgorithm)
	require.Equal(t, security.SigAlgMLDSA65, rep.SignatureAlg)

	// Tamper manifest.json RowCount inside the archive and ensure ML-DSA verification fails.
	vs.backupManager.mu.RLock()
	origBytes := append([]byte(nil), vs.backupManager.data[meta.BackupID]...)
	vs.backupManager.mu.RUnlock()

	tampered := rewriteArchiveManifest(t, origBytes, func(m *SnapshotManifest) {
		m.RowCount = 999999
	})
	sumTampered := security.DigestSHA384Hex(tampered)
	vs.backupManager.mu.Lock()
	tamperedMeta := vs.backupManager.backups[meta.BackupID]
	tamperedMeta.Checksum = sumTampered
	vs.backupManager.backups[meta.BackupID] = tamperedMeta
	vs.backupManager.data[meta.BackupID] = tampered
	vs.backupManager.mu.Unlock()

	_, err = vs.RestoreWithPITR(context.Background(), PITRConfig{
		BackupID:    meta.BackupID,
		DatasetName: ds.Name,
		VerifyOnly:  true,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ML-DSA manifest signature invalid")
}

func rewriteArchiveManifest(t *testing.T, archiveBytes []byte, mutate func(*SnapshotManifest)) []byte {
	t.Helper()
	gzr, err := gzip.NewReader(bytes.NewReader(archiveBytes))
	require.NoError(t, err)
	tr := tar.NewReader(gzr)
	type tarEntry struct {
		name string
		data []byte
	}
	var entries []tarEntry
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		b, err := io.ReadAll(tr)
		require.NoError(t, err)
		if hdr.Name == "manifest.json" {
			var m SnapshotManifest
			require.NoError(t, json.Unmarshal(b, &m))
			mutate(&m)
			b, err = json.MarshalIndent(m, "", "  ")
			require.NoError(t, err)
		}
		entries = append(entries, tarEntry{name: hdr.Name, data: b})
	}
	require.NoError(t, gzr.Close())

	var out bytes.Buffer
	gzw := gzip.NewWriter(&out)
	tw := tar.NewWriter(gzw)
	for _, e := range entries {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: e.name, Mode: 0o600, Size: int64(len(e.data))}))
		_, err := tw.Write(e.data)
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gzw.Close())
	return out.Bytes()
}

func TestMerkleTreeSHA384AndReplicationChecksumCompat(t *testing.T) {
	t1 := NewMerkleTree()
	t2 := NewMerkleTree()
	t1.Update(1, 100)
	t1.Update(2, 200)
	t2.Update(2, 200)
	t2.Update(1, 100)
	require.Equal(t, t1.RootHash384(), t2.RootHash384())
	require.Equal(t, t1.RootHash(), t2.RootHash())
	require.NotEqual(t, [48]byte{}, t1.RootHash384())

	ev := ReplicationEvent{ClusterID: "c1", Dataset: "ds", ID: "v1", Vector: []float32{1, 2}}
	ev.Checksum = computeReplicationChecksum(ev)
	require.True(t, strings.HasPrefix(ev.Checksum, "sha384:"))
	require.True(t, verifyReplicationChecksum(ev))

	// Legacy unprefixed SHA-256 replication checksum remains accepted during upgrade.
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%d|%s|%s|%s|%d", ev.ClusterID, ev.SourceRegion, ev.LSN, ev.Dataset, ev.Op, ev.ID, len(ev.Vector))
	for _, v := range ev.Vector {
		_, _ = fmt.Fprintf(h, "|%.6g", v)
	}
	ev.Checksum = hex.EncodeToString(h.Sum(nil))
	require.True(t, verifyReplicationChecksum(ev))
}

func FuzzVerifyBackupCryptoManifest(f *testing.F) {
	f.Add("mldsa65", "bad-sig", "client")
	f.Fuzz(func(t *testing.T, alg, sig, mode string) {
		bm := &BackupManager{config: BackupConfig{EncryptionMode: mode}, backups: map[string]BackupMetadata{}, data: map[string][]byte{}}
		_ = VerifyBackupCrypto(bm, "bk", SnapshotManifest{
			SignatureAlg:   alg,
			Signature:      sig,
			EncryptionMode: mode,
		})
	})
}
