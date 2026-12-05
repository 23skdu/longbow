package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/23skdu/longbow/internal/security"
	"github.com/stretchr/testify/require"
)

type lbe2MemRemote struct {
	mu     sync.Mutex
	bucket string
	data   map[string][]byte
}

func newLBE2MemRemote(bucket string) *lbe2MemRemote {
	return &lbe2MemRemote{bucket: bucket, data: make(map[string][]byte)}
}

func (m *lbe2MemRemote) Bucket() string   { return m.bucket }
func (m *lbe2MemRemote) Provider() string { return "mem" }
func (m *lbe2MemRemote) Close() error     { return nil }
func (m *lbe2MemRemote) Put(_ context.Context, key string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.data[key] = b
	m.mu.Unlock()
	return nil
}
func (m *lbe2MemRemote) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	b, ok := m.data[key]
	m.mu.Unlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (m *lbe2MemRemote) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	delete(m.data, key)
	m.mu.Unlock()
	return nil
}
func (m *lbe2MemRemote) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	_, ok := m.data[key]
	m.mu.Unlock()
	return ok, nil
}

func TestLBE2EnvelopeAndStreamTamperProtection(t *testing.T) {
	ctx := context.Background()
	kp, err := security.NewMLKEMKeyProvider(security.KEMMLKEM768X25519)
	require.NoError(t, err)
	defer kp.Close()

	ce, err := NewCipherEngine(ctx, kp)
	require.NoError(t, err)
	defer ce.Close()

	require.True(t, ce.UseLBE2())
	require.Equal(t, "LBE2", ce.EnvelopeVersion())
	require.Equal(t, security.KEMMLKEM768X25519, ce.Suite().KEMID)

	aad := []byte("dataset=prod/vec\x00key=chunk-0")
	pt := []byte("post-quantum hybrid mlkem768-x25519 vector payload")
	sealed, err := ce.Seal(pt, aad)
	require.NoError(t, err)
	require.Equal(t, encMagicV2[:], sealed[:4])

	info, err := InspectEnvelope(sealed)
	require.NoError(t, err)
	require.Equal(t, "LBE2", info.Version)
	require.Equal(t, security.KEMMLKEM768X25519, info.KEMID)
	require.Equal(t, "pq-v1", info.KeyID)
	require.False(t, info.Streamed)

	opened, err := ce.Open(ctx, sealed, aad)
	require.NoError(t, err)
	require.Equal(t, pt, opened)

	// Wrong AAD or tampered header KEM bytes must fail authentication.
	_, err = ce.Open(ctx, sealed, []byte("wrong-aad"))
	require.Error(t, err)

	tampered := append([]byte(nil), sealed...)
	tampered[15] ^= 0x01
	_, err = ce.Open(ctx, tampered, aad)
	require.Error(t, err)

	// Stream encryption across empty, exact boundary, and multi-chunk inputs.
	sizes := []int{0, 1, 65535, 65536, 65537, 200 * 1024}
	for _, sz := range sizes {
		raw := make([]byte, sz)
		if sz > 0 {
			_, err := rand.Read(raw)
			require.NoError(t, err)
		}
		var wire bytes.Buffer
		require.NoError(t, ce.EncryptStream(ctx, &wire, bytes.NewReader(raw), aad))

		streamInfo, err := InspectEnvelope(wire.Bytes())
		require.NoError(t, err)
		require.True(t, streamInfo.Streamed)
		require.Equal(t, "LBE2", streamInfo.Version)

		var recovered bytes.Buffer
		require.NoError(t, ce.DecryptStream(ctx, &recovered, bytes.NewReader(wire.Bytes()), aad))
		require.Equal(t, raw, recovered.Bytes())

		// Trailing unauthenticated byte after final chunk must be rejected.
		withTrailing := append(append([]byte(nil), wire.Bytes()...), 0x42)
		var outTrail bytes.Buffer
		require.Error(t, ce.DecryptStream(ctx, &outTrail, bytes.NewReader(withTrailing), aad))

		// Truncated stream must return error (missing final chunk marker).
		if wire.Len() > 8 {
			trunc := wire.Bytes()[:wire.Len()-8]
			var outTrunc bytes.Buffer
			require.Error(t, ce.DecryptStream(ctx, &outTrunc, bytes.NewReader(trunc), aad))
		}
	}
}

func TestLBE1ToLBE2MigrationAndStreamingRemoteStorage(t *testing.T) {
	ctx := context.Background()
	sharedSeed := make([]byte, 32)
	_, err := rand.Read(sharedSeed)
	require.NoError(t, err)

	// Step 1: Legacy object encrypted with LBE1 using LocalKeyProvider.
	localKP, err := security.NewLocalKeyProvider(sharedSeed)
	require.NoError(t, err)
	legacyCE, err := NewCipherEngine(ctx, localKP)
	require.NoError(t, err)
	require.Equal(t, "LBE1", legacyCE.EnvelopeVersion())

	mockRemote := newLBE2MemRemote("test-bucket")
	encLegacy, err := NewEncryptedRemoteStorage(mockRemote, legacyCE, RemoteEncryptionOptions{
		Bucket:        "test-bucket",
		Dataset:       "ds",
		Namespace:     "ns",
		BackupVersion: "v1",
	})
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("vector-row-data-"), 5000) // ~80 KiB (multi-chunk in LBE2)
	require.NoError(t, encLegacy.Put(ctx, "seg/001.bin", bytes.NewReader(payload)))
	require.Equal(t, encMagic[:], mockRemote.data["seg/001.bin"][:4])

	// Legacy plaintext object as well.
	mockRemote.data["seg/000.bin"] = []byte("legacy-plaintext-segment")

	// Step 2: Upgrade CipherEngine to PQC ML-KEM + LBE2 and re-wrap LBE1 + plaintext.
	pqKP, err := security.NewMLKEMKeyProviderFromSeed(security.KEMMLKEM768X25519, sharedSeed)
	require.NoError(t, err)
	// Same KeyProvider cannot unwrap LocalKeyProvider v1 directly, so use localKP+LBE2 or re-wrap with legacy CE first.
	// Demonstrate in-place LBE1 -> LBE2 re-wrapping via SetUseLBE2(true), then PQ streaming Put/Get.
	legacyCE.SetUseLBE2(true)
	require.NoError(t, MigrateRemoteObjectToEncrypted(ctx, mockRemote, "seg/001.bin", legacyCE, RemoteEncryptionOptions{
		Bucket:        "test-bucket",
		Dataset:       "ds",
		Namespace:     "ns",
		BackupVersion: "v1",
		AADVersion:    RemoteEncryptionAADVersion,
	}))
	require.Equal(t, encMagicV2[:], mockRemote.data["seg/001.bin"][:4])

	rc, err := NewEncryptedRemoteStorage(mockRemote, legacyCE, RemoteEncryptionOptions{
		Bucket:        "test-bucket",
		Dataset:       "ds",
		Namespace:     "ns",
		BackupVersion: "v1",
		AADVersion:    RemoteEncryptionAADVersion,
	})
	require.NoError(t, err)
	reader, err := rc.Get(ctx, "seg/001.bin")
	require.NoError(t, err)
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	require.NoError(t, err)
	require.Equal(t, payload, got)

	// Full PQ ML-KEM streaming remote Put/Get.
	pqCE, err := NewCipherEngine(ctx, pqKP)
	require.NoError(t, err)
	encPQ, err := NewEncryptedRemoteStorage(mockRemote, pqCE, RemoteEncryptionOptions{
		Bucket:        "test-bucket",
		Dataset:       "ds",
		Namespace:     "ns",
		BackupVersion: "v2",
	})
	require.NoError(t, err)
	require.NoError(t, encPQ.Put(ctx, "seg/002.bin", bytes.NewReader(payload)))
	info, err := InspectEnvelope(mockRemote.data["seg/002.bin"])
	require.NoError(t, err)
	require.Equal(t, "LBE2", info.Version)
	require.Equal(t, security.KEMMLKEM768X25519, info.KEMID)
	require.True(t, info.Streamed)

	pqReader, err := encPQ.Get(ctx, "seg/002.bin")
	require.NoError(t, err)
	gotPQ, err := io.ReadAll(pqReader)
	_ = pqReader.Close()
	require.NoError(t, err)
	require.Equal(t, payload, gotPQ)
}

func FuzzCipherEngineOpenLBE2(f *testing.F) {
	f.Add([]byte("LBE2\x01"))
	f.Add([]byte("LBE2\x00\x0b" + "aes-256-gcm"))
	kp, err := security.NewMLKEMKeyProvider(security.KEMMLKEM768)
	if err != nil {
		f.Fatal(err)
	}
	ce, err := NewCipherEngine(context.Background(), kp)
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 32*1024 {
			return
		}
		_, _ = InspectEnvelope(data)
		_, _ = ce.Open(context.Background(), data, []byte("fuzz-aad"))
	})
}

func BenchmarkLBE2Stream64KiB(b *testing.B) {
	ctx := context.Background()
	kp, err := security.NewMLKEMKeyProvider(security.KEMMLKEM768X25519)
	if err != nil {
		b.Fatal(err)
	}
	ce, err := NewCipherEngine(ctx, kp)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0x5a}, 64*1024)
	aad := []byte("bench:lbe2:stream")
	var encBuf bytes.Buffer
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		encBuf.Reset()
		if err := ce.EncryptStream(ctx, &encBuf, bytes.NewReader(payload), aad); err != nil {
			b.Fatal(err)
		}
		r, err := ce.NewDecryptReader(ctx, bytes.NewReader(encBuf.Bytes()), aad)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			b.Fatal(err)
		}
		_ = r.Close()
	}
}
