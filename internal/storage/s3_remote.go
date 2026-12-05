package storage

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/23skdu/longbow/internal/metrics"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// S3RemoteOptions configures encryption-at-rest and TLS settings for S3RemoteStorage.
type S3RemoteOptions struct {
	EncryptionMode    string
	KMSKeyID          string
	BucketKeyEnabled  bool
	RequireEncryption bool
}

// Validate validates remote encryption configuration for S3RemoteStorage.
func (o S3RemoteOptions) Validate() error {
	mode := strings.ToLower(strings.TrimSpace(o.EncryptionMode))
	if mode == "" {
		mode = "none"
	}
	switch mode {
	case "none", "plaintext":
		if o.RequireEncryption {
			return errors.New("storage: S3 remote encryption is required but no approved mode is configured")
		}
	case "client", "sse-s3", "aes256":
	case "sse-kms", "aws:kms", "kms":
		if strings.TrimSpace(o.KMSKeyID) == "" {
			return errors.New("storage: S3 SSE-KMS requires KMSKeyID")
		}
	default:
		return fmt.Errorf("storage: unsupported S3 remote encryption mode %q", o.EncryptionMode)
	}
	return nil
}

// s3RemoteAPI defines the S3 client subset used by S3RemoteStorage.
type s3RemoteAPI interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// S3RemoteStorage is an AWS S3 implementation of RemoteStorage.
type S3RemoteStorage struct {
	client            s3RemoteAPI
	bucket            string
	encryptionMode    string
	kmsKeyID          string
	bucketKeyEnabled  bool
	requireEncryption bool
}

var _ RemoteStorage = (*S3RemoteStorage)(nil)

// Bucket returns the configured S3 bucket name.
func (s *S3RemoteStorage) Bucket() string { return s.bucket }

// Provider returns the remote storage provider label.
func (s *S3RemoteStorage) Provider() string { return "s3" }

// ConfigureEncryption sets provider-managed SSE-S3/SSE-KMS options on S3RemoteStorage.
func (s *S3RemoteStorage) ConfigureEncryption(opt S3RemoteOptions) error {
	if err := opt.Validate(); err != nil {
		return err
	}
	s.encryptionMode = strings.ToLower(strings.TrimSpace(opt.EncryptionMode))
	s.kmsKeyID = strings.TrimSpace(opt.KMSKeyID)
	s.bucketKeyEnabled = opt.BucketKeyEnabled
	s.requireEncryption = opt.RequireEncryption
	return nil
}

// NewS3RemoteStorage constructs an S3-backed RemoteStorage.
func NewS3RemoteStorage(ctx context.Context, region, bucket, endpoint, accessKey, secretKey string) (*S3RemoteStorage, error) {
	return NewS3RemoteStorageWithOptions(ctx, region, bucket, endpoint, accessKey, secretKey, S3RemoteOptions{})
}

// NewS3RemoteStorageWithOptions constructs an S3-backed RemoteStorage with
// encryption-at-rest options and hybrid PQC TLS 1.3 transport.
func NewS3RemoteStorageWithOptions(ctx context.Context, region, bucket, endpoint, accessKey, secretKey string, encOpt S3RemoteOptions) (*S3RemoteStorage, error) {
	if err := encOpt.Validate(); err != nil {
		return nil, err
	}
	if region == "" {
		region = "us-east-1"
	}

	buildableClient := awshttp.NewBuildableClient().
		WithTimeout(30 * time.Second).
		WithTransportOptions(func(tr *http.Transport) {
			tr.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{
					tls.X25519MLKEM768,
					tls.SecP256r1MLKEM768,
					tls.SecP384r1MLKEM1024,
				},
			}
		})

	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(region),
		config.WithHTTPClient(buildableClient),
	)
	if err != nil {
		return nil, err
	}

	if accessKey != "" && secretKey != "" {
		awsCfg.Credentials = credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")
	}

	opts := func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
	}

	client := s3.NewFromConfig(awsCfg, opts)
	return &S3RemoteStorage{
		client:            client,
		bucket:            bucket,
		encryptionMode:    strings.ToLower(strings.TrimSpace(encOpt.EncryptionMode)),
		kmsKeyID:          strings.TrimSpace(encOpt.KMSKeyID),
		bucketKeyEnabled:  encOpt.BucketKeyEnabled,
		requireEncryption: encOpt.RequireEncryption,
	}, nil
}

// Put uploads an object to S3. For larger payloads it buffers in memory since PutObject
// expects a stream with known length or seekable reader. In production, consider s3manager.Uploader.
func (s *S3RemoteStorage) Put(ctx context.Context, key string, r io.Reader) error {
	start := time.Now()
	op := "put"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("s3", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("s3", op, status).Inc()
	}()

	if s.requireEncryption && (s.encryptionMode == "" || s.encryptionMode == "none" || s.encryptionMode == "plaintext") {
		status = "error"
		return errors.New("storage: S3 remote encryption required on PutObject")
	}

	// We copy to a buffer to ensure it has a size and is seekable.
	buf := new(bytes.Buffer)
	uploaded, err := io.Copy(buf, r)
	if err != nil {
		status = "error"
		return err
	}

	putInput := &s3.PutObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(buf.Bytes()),
	}
	switch s.encryptionMode {
	case "sse-s3", "aes256":
		putInput.ServerSideEncryption = types.ServerSideEncryptionAes256
	case "sse-kms", "aws:kms", "kms":
		putInput.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		if s.kmsKeyID != "" {
			putInput.SSEKMSKeyId = aws.String(s.kmsKeyID)
		}
		if s.bucketKeyEnabled {
			putInput.BucketKeyEnabled = aws.Bool(true)
		}
	}
	if s.kmsKeyID != "" && putInput.ServerSideEncryption == "" {
		putInput.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		putInput.SSEKMSKeyId = aws.String(s.kmsKeyID)
	}

	_, err = s.client.PutObject(ctx, putInput)

	if err != nil {
		status = "error"
		return err
	}

	metrics.RemoteStorageUploadBytes.WithLabelValues("s3").Add(float64(uploaded))
	return nil
}

// Get downloads an object from S3. The caller is responsible for closing the ReadCloser.
func (s *S3RemoteStorage) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	start := time.Now()
	op := "get"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("s3", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("s3", op, status).Inc()
	}()

	res, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		status = "error"
		return nil, err
	}

	// We wrap the ReadCloser to capture downloaded bytes correctly when the caller consumes it.
	return &metricsReader{
		r:        res.Body,
		provider: "s3",
	}, nil
}

// Delete permanently removes an object from S3.
func (s *S3RemoteStorage) Delete(ctx context.Context, key string) error {
	start := time.Now()
	op := "delete"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("s3", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("s3", op, status).Inc()
	}()

	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		status = "error"
		return err
	}
	return nil
}

// Exists checks if an object is present in S3 without downloading it.
func (s *S3RemoteStorage) Exists(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	op := "exists"
	status := "success"
	defer func() {
		metrics.RemoteStorageDurationSeconds.WithLabelValues("s3", op).Observe(time.Since(start).Seconds())
		metrics.RemoteStorageOpsTotal.WithLabelValues("s3", op, status).Inc()
	}()

	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		var nfe *types.NotFound
		if errors.As(err, &nfe) {
			return false, nil
		}
		if strings.Contains(err.Error(), "NotFound") || strings.Contains(err.Error(), "404") {
			return false, nil
		}
		status = "error"
		return false, err
	}
	return true, nil
}
