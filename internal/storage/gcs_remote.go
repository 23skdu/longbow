package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/23skdu/longbow/internal/metrics"
	"google.golang.org/api/option"
)

// GCSRemoteOptions configures CMEK / encryption-at-rest settings for GCSRemoteStorage.
type GCSRemoteOptions struct {
	EncryptionMode    string
	CMEKKeyID         string
	RequireEncryption bool
}

// Validate validates remote encryption configuration for GCSRemoteStorage.
func (o GCSRemoteOptions) Validate() error {
	mode := strings.ToLower(strings.TrimSpace(o.EncryptionMode))
	if mode == "" {
		mode = "none"
	}
	switch mode {
	case "none", "plaintext":
		if o.RequireEncryption {
			return errors.New("storage: GCS remote encryption is required but no approved mode is configured")
		}
	case "client":
	case "cmek", "kms":
		if strings.TrimSpace(o.CMEKKeyID) == "" {
			return errors.New("storage: GCS CMEK requires CMEKKeyID")
		}
	default:
		return fmt.Errorf("storage: unsupported GCS remote encryption mode %q", o.EncryptionMode)
	}
	return nil
}

// GCSRemoteStorage is a GCP Cloud Storage implementation of RemoteStorage.
type GCSRemoteStorage struct {
	client            *storage.Client
	bucket            *storage.BucketHandle
	bucketName        string
	encryptionMode    string
	cmekKeyID         string
	requireEncryption bool
}

var _ RemoteStorage = (*GCSRemoteStorage)(nil)

// Bucket returns the configured GCS bucket name.
func (g *GCSRemoteStorage) Bucket() string { return g.bucketName }

// Provider returns the remote storage provider label.
func (g *GCSRemoteStorage) Provider() string { return "gcs" }

// ConfigureEncryption sets provider-managed CMEK options on GCSRemoteStorage.
func (g *GCSRemoteStorage) ConfigureEncryption(opt GCSRemoteOptions) error {
	if err := opt.Validate(); err != nil {
		return err
	}
	g.encryptionMode = strings.ToLower(strings.TrimSpace(opt.EncryptionMode))
	g.cmekKeyID = strings.TrimSpace(opt.CMEKKeyID)
	g.requireEncryption = opt.RequireEncryption
	return nil
}

// NewGCSRemoteStorage constructs a GCS-backed RemoteStorage.
func NewGCSRemoteStorage(ctx context.Context, bucketName string, opts ...option.ClientOption) (*GCSRemoteStorage, error) {
	return NewGCSRemoteStorageWithOptions(ctx, bucketName, GCSRemoteOptions{}, opts...)
}

// NewGCSRemoteStorageWithOptions constructs a GCS-backed RemoteStorage with CMEK options.
func NewGCSRemoteStorageWithOptions(ctx context.Context, bucketName string, encOpt GCSRemoteOptions, opts ...option.ClientOption) (*GCSRemoteStorage, error) {
	if err := encOpt.Validate(); err != nil {
		return nil, err
	}
	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &GCSRemoteStorage{
		client:            client,
		bucket:            client.Bucket(bucketName),
		bucketName:        bucketName,
		encryptionMode:    strings.ToLower(strings.TrimSpace(encOpt.EncryptionMode)),
		cmekKeyID:         strings.TrimSpace(encOpt.CMEKKeyID),
		requireEncryption: encOpt.RequireEncryption,
	}, nil
}

// Close closes the underlying GCP storage client connections.
func (g *GCSRemoteStorage) Close() error {
	return g.client.Close()
}

// Put uploads an object to Google Cloud Storage.
// GCS allows streaming directly via the ObjectHandle Writer.
func (g *GCSRemoteStorage) Put(ctx context.Context, key string, r io.Reader) error {
	start := time.Now()
	op := "put"
	status := "success"

	if g.requireEncryption && (g.encryptionMode == "" || g.encryptionMode == "none" || g.encryptionMode == "plaintext") {
		return errors.New("storage: GCS remote encryption required on object write")
	}

	obj := g.bucket.Object(key)
	writer := obj.NewWriter(ctx)
	if g.cmekKeyID != "" {
		writer.KMSKeyName = g.cmekKeyID
	}

	// We copy bytes from io.Reader to the GCS streaming writer.
	uploaded, err := io.Copy(writer, r)
	if err != nil {
		_ = writer.Close() // Best effort
		status = "error"
		metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()
		return err
	}

	err = writer.Close()
	if err != nil {
		status = "error"
	} else {
		metrics.RemoteStorageUploadBytes.WithLabelValues("gcs").Add(float64(uploaded))
	}

	metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
	metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()
	return err
}

// Get downloads an object from Google Cloud Storage.
func (g *GCSRemoteStorage) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	start := time.Now()
	op := "get"
	status := "success"

	obj := g.bucket.Object(key)
	reader, err := obj.NewReader(ctx)
	if err != nil {
		status = "error"
		metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()
		return nil, err
	}

	// We intentionally defer the metrics observation to when the ReadCloser is actually wrapped,
	// but the `Get` latency itself is just time-to-first-byte essentially.
	metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
	metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()

	return &metricsReader{
		r:        reader,
		provider: "gcs",
	}, nil
}

// Delete removes an object from Google Cloud Storage.
func (g *GCSRemoteStorage) Delete(ctx context.Context, key string) error {
	start := time.Now()
	op := "delete"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()
	}()

	obj := g.bucket.Object(key)
	err := obj.Delete(ctx)
	if err != nil {
		status = "error"
		return err
	}
	return nil
}

// Exists checks if an object exists by retrieving its attributes.
func (g *GCSRemoteStorage) Exists(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	op := "exists"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("gcs", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("gcs", op, status).Inc()
	}()

	obj := g.bucket.Object(key)
	_, err := obj.Attrs(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return false, nil
		}
		status = "error"
		return false, err
	}
	return true, nil
}
