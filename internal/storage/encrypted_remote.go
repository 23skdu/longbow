package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
)

const (
	// RemoteEncryptionAADVersion is the default AAD schema version for encrypted remote objects.
	RemoteEncryptionAADVersion = 1
	// RemoteEncryptionAADVersionV2 is the AAD schema version bound into LBE2 PQC envelopes.
	RemoteEncryptionAADVersionV2 = 2
)

// RemoteEncryptionContext carries tenant/object identity bound into AAD. Values may
// also be supplied through context keys when Put/Get are called.
type RemoteEncryptionContext struct {
	Bucket        string
	ObjectKey     string
	Dataset       string
	Namespace     string
	BackupVersion string
}

type remoteEncryptionContextKey struct{}

// WithRemoteEncryptionContext attaches identity metadata to ctx for AAD binding.
func WithRemoteEncryptionContext(ctx context.Context, rec RemoteEncryptionContext) context.Context {
	return context.WithValue(ctx, remoteEncryptionContextKey{}, rec)
}

// RemoteEncryptionOptions configures an EncryptedRemoteStorage decorator.
type RemoteEncryptionOptions struct {
	Bucket        string
	Dataset       string
	Namespace     string
	BackupVersion string
	AADVersion    int
	KEMID         string
	KDFID         string
	CipherID      string
	// ProviderManagedKeyID requests provider-side encryption (SSE-KMS/CMEK)
	// in addition to Longbow client-side envelope encryption.
	ProviderManagedKeyID string
	// AllowLegacyPlaintext permits reading pre-encryption objects during migration.
	AllowLegacyPlaintext bool
}

// EncryptedRemoteStorage seals every object with storage.CipherEngine before
// delegating to inner and opens it on Get.
type EncryptedRemoteStorage struct {
	inner    RemoteStorage
	ce       *CipherEngine
	opts     RemoteEncryptionOptions
	provider string
}

var _ RemoteStorage = (*EncryptedRemoteStorage)(nil)

// NewEncryptedRemoteStorage wraps inner with client-side envelope encryption.
func NewEncryptedRemoteStorage(inner RemoteStorage, ce *CipherEngine, opts ...RemoteEncryptionOptions) (*EncryptedRemoteStorage, error) {
	if inner == nil {
		return nil, errors.New("storage: remote storage is required")
	}
	if ce == nil {
		return nil, errors.New("storage: cipher engine is required")
	}
	var o RemoteEncryptionOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.AADVersion <= 0 {
		if ce.UseLBE2() {
			o.AADVersion = RemoteEncryptionAADVersionV2
		} else {
			o.AADVersion = RemoteEncryptionAADVersion
		}
	}
	suite := ce.Suite()
	if o.CipherID == "" {
		o.CipherID = suite.CipherID
	}
	if o.KEMID == "" {
		o.KEMID = suite.KEMID
	}
	if o.KDFID == "" {
		o.KDFID = suite.KDFID
	}
	provider := "remote"
	if b, ok := inner.(interface{ Provider() string }); ok {
		provider = b.Provider()
	}
	return &EncryptedRemoteStorage{inner: inner, ce: ce, opts: o, provider: provider}, nil
}

// Provider returns a stable provider label for metrics.
func (e *EncryptedRemoteStorage) Provider() string { return e.provider }

func (e *EncryptedRemoteStorage) bucketFor(ctx context.Context, key string) string {
	if v, ok := ctx.Value(remoteEncryptionContextKey{}).(RemoteEncryptionContext); ok && v.Bucket != "" {
		return v.Bucket
	}
	if e.opts.Bucket != "" {
		return e.opts.Bucket
	}
	if b, ok := e.inner.(interface{ Bucket() string }); ok {
		return b.Bucket()
	}
	return ""
}

func (e *EncryptedRemoteStorage) aadFor(ctx context.Context, key string) []byte {
	rec := RemoteEncryptionContext{}
	if v, ok := ctx.Value(remoteEncryptionContextKey{}).(RemoteEncryptionContext); ok {
		rec = v
	}
	bucket := rec.Bucket
	if bucket == "" {
		bucket = e.bucketFor(ctx, key)
	}
	dataset := rec.Dataset
	if dataset == "" {
		dataset = e.opts.Dataset
	}
	namespace := rec.Namespace
	if namespace == "" {
		namespace = e.opts.Namespace
	}
	version := rec.BackupVersion
	if version == "" {
		version = e.opts.BackupVersion
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "longbow-remote-encryption-v%d\x00", e.opts.AADVersion)
	fmt.Fprintf(&b, "bucket=%s\x00", bucket)
	fmt.Fprintf(&b, "key=%s\x00", key)
	fmt.Fprintf(&b, "dataset=%s\x00", dataset)
	fmt.Fprintf(&b, "namespace=%s\x00", namespace)
	fmt.Fprintf(&b, "backup_version=%s\x00", version)
	return b.Bytes()
}

func (e *EncryptedRemoteStorage) Put(ctx context.Context, key string, r io.Reader) error {
	aad := e.aadFor(ctx, key)
	if e.ce.UseLBE2() {
		pr, pw := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			err := e.ce.EncryptStream(ctx, pw, r, aad)
			_ = pw.CloseWithError(err)
			errCh <- err
		}()
		putErr := e.inner.Put(ctx, key, pr)
		_ = pr.CloseWithError(putErr)
		encErr := <-errCh
		if putErr != nil {
			return putErr
		}
		return encErr
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	sealed, err := e.ce.Seal(raw, aad)
	if err != nil {
		return err
	}
	return e.inner.Put(ctx, key, bytes.NewReader(sealed))
}

func (e *EncryptedRemoteStorage) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := e.inner.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	var magic [4]byte
	n, err := io.ReadFull(rc, magic[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		_ = rc.Close()
		return nil, err
	}
	if n == 0 {
		_ = rc.Close()
		if e.opts.AllowLegacyPlaintext {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return nil, errors.New("storage: empty encrypted remote object")
	}

	isLBE := n == 4 && (bytes.Equal(magic[:], encMagic[:]) || bytes.Equal(magic[:], encMagicV2[:]))
	if !isLBE {
		if e.opts.AllowLegacyPlaintext {
			return &chainedReadCloser{
				r: io.MultiReader(bytes.NewReader(magic[:n]), rc),
				c: rc,
			}, nil
		}
		_ = rc.Close()
		return nil, errors.New("storage: invalid encrypted payload header")
	}

	combined := &chainedReadCloser{
		r: io.MultiReader(bytes.NewReader(magic[:n]), rc),
		c: rc,
	}
	sr, err := e.ce.NewDecryptReader(ctx, combined, e.aadFor(ctx, key))
	if err != nil {
		_ = rc.Close()
		return nil, err
	}
	return sr, nil
}

type chainedReadCloser struct {
	r io.Reader
	c io.Closer
}

func (c *chainedReadCloser) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *chainedReadCloser) Close() error               { return c.c.Close() }

func (e *EncryptedRemoteStorage) Delete(ctx context.Context, key string) error {
	return e.inner.Delete(ctx, key)
}

func (e *EncryptedRemoteStorage) Exists(ctx context.Context, key string) (bool, error) {
	return e.inner.Exists(ctx, key)
}

// MigrateRemoteObjectToEncrypted reads a legacy plaintext object, seals it with
// ce, and writes the ciphertext back to the same key. Already-sealed objects are
// left untouched.
func MigrateRemoteObjectToEncrypted(ctx context.Context, inner RemoteStorage, key string, ce *CipherEngine, opts ...RemoteEncryptionOptions) error {
	return reencryptRemoteObject(ctx, inner, key, ce, opts...)
}

// ReencryptRemoteObject is an alias for MigrateRemoteObjectToEncrypted.
func ReencryptRemoteObject(ctx context.Context, inner RemoteStorage, key string, ce *CipherEngine, opts ...RemoteEncryptionOptions) error {
	return reencryptRemoteObject(ctx, inner, key, ce, opts...)
}

func reencryptRemoteObject(ctx context.Context, inner RemoteStorage, key string, ce *CipherEngine, opts ...RemoteEncryptionOptions) error {
	if inner == nil {
		return errors.New("storage: remote storage is required")
	}
	if ce == nil {
		return errors.New("storage: cipher engine is required")
	}
	var o RemoteEncryptionOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.AADVersion <= 0 {
		if ce.UseLBE2() {
			o.AADVersion = RemoteEncryptionAADVersionV2
		} else {
			o.AADVersion = RemoteEncryptionAADVersion
		}
	}
	enc, err := NewEncryptedRemoteStorage(inner, ce, o)
	if err != nil {
		return err
	}
	rc, err := inner.Get(ctx, key)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	isV1 := len(data) >= 4 && bytes.Equal(data[:4], encMagic[:])
	isV2 := len(data) >= 4 && bytes.Equal(data[:4], encMagicV2[:])
	if isV2 {
		return nil // already LBE2
	}
	if isV1 {
		if !ce.UseLBE2() {
			return nil // already sealed under current envelope version
		}
		// Unseal LBE1 with legacy AAD versions and re-seal into LBE2.
		plain, err := ce.Open(ctx, data, enc.aadFor(ctx, key))
		if err != nil {
			legacy := *enc
			legacy.opts.AADVersion = RemoteEncryptionAADVersion
			plain, err = ce.Open(ctx, data, legacy.aadFor(ctx, key))
			if err != nil {
				return err
			}
		}
		return enc.Put(ctx, key, bytes.NewReader(plain))
	}
	return enc.Put(ctx, key, bytes.NewReader(data))
}
