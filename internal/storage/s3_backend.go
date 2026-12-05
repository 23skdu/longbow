package storage

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// Connection pool default settings for S3 backend
const (
	// DefaultMaxIdleConns is the default maximum number of idle connections across all hosts
	DefaultMaxIdleConns = 100
	// DefaultMaxIdleConnsPerHost is the default maximum number of idle connections per host
	DefaultMaxIdleConnsPerHost = 100
	// DefaultIdleConnTimeout is the default timeout for idle connections
	DefaultIdleConnTimeout = 90 * time.Second
)

// S3BackendConfig holds configuration for the S3 backend
type S3BackendConfig struct {
	Endpoint              string // S3-compatible endpoint URL (e.g., "http://localhost:9000" for MinIO)
	Bucket                string // Bucket name
	Prefix                string // Optional key prefix for all snapshots
	AccessKeyID           string // AWS access key
	SecretAccessKey       string // AWS secret key
	SessionToken          string // Optional temporary STS session token
	UseDefaultCredentials bool   // Use AWS SDK default credential chain (IRSA / EKS Pod Identity / IMDSv2)
	AssumeRoleARN         string // Optional STS AssumeRole ARN for cross-account backups
	ExternalID            string // Optional STS ExternalId when assuming AssumeRoleARN
	Region                string // AWS region (default: us-east-1)
	UsePathStyle          bool   // Use path-style addressing (required for MinIO)

	// Connection pool settings
	MaxIdleConns        int           // Maximum idle connections (0 = use default)
	MaxIdleConnsPerHost int           // Maximum idle connections per host (0 = use default)
	IdleConnTimeout     time.Duration // Idle connection timeout (0 = use default)

	// Async settings
	AsyncEnabled   bool // Enable background uploads
	WorkerCount    int  // Number of parallel upload workers
	QueueSize      int  // Buffer size for pending uploads
	AsyncMultipart bool // Use multipart upload for large files

	// Remote encryption at rest settings. Empty mode preserves legacy behavior;
	// RequireEncryption makes Validate fail closed for unencrypted remote backups.
	EncryptionMode       string // "none", "client", "sse-s3", "sse-kms", "aws:kms", "aes256"
	KMSKeyID             string // alias for SSEKMSKeyID
	SSEKMSKeyID          string // KMS key ID/ARN for SSE-KMS
	ServerSideEncryption string // explicit S3 server-side encryption value
	BucketKeyEnabled     bool   // enable S3 Bucket Keys for SSE-KMS
	RequireEncryption    bool   // fail closed when no approved mode is configured
}

func hasAWSRuntimeCredentialsInEnv() bool {
	return strings.TrimSpace(os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")) != "" ||
		strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI")) != "" ||
		strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")) != "" ||
		(strings.TrimSpace(os.Getenv("AWS_ACCESS_KEY_ID")) != "" && strings.TrimSpace(os.Getenv("AWS_SECRET_ACCESS_KEY")) != "")
}

// Validate checks the configuration for required fields
func (c *S3BackendConfig) Validate() error {
	if c.Bucket == "" {
		return errors.New("S3 bucket is required")
	}
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") {
		return errors.New("S3 credentials are required")
	}
	if c.AccessKeyID == "" && c.SecretAccessKey == "" && !c.UseDefaultCredentials && !hasAWSRuntimeCredentialsInEnv() {
		return errors.New("S3 credentials are required")
	}
	return c.ValidateRemoteEncryption()
}

// ValidateRemoteEncryption validates provider-managed S3 encryption settings.
func (c *S3BackendConfig) ValidateRemoteEncryption() error {
	mode := strings.ToLower(strings.TrimSpace(c.EncryptionMode))
	if mode == "" {
		mode = "none"
	}
	switch mode {
	case "none", "plaintext":
		if c.RequireEncryption {
			return errors.New("S3 remote encryption is required but no approved mode is configured")
		}
	case "client":
		// Client-side envelope encryption is enforced by EncryptedSnapshotBackend.
	case "sse-s3", "aes256":
	case "sse-kms", "aws:kms", "kms":
		key := strings.TrimSpace(c.SSEKMSKeyID)
		if key == "" {
			key = strings.TrimSpace(c.KMSKeyID)
		}
		if key == "" {
			return errors.New("S3 SSE-KMS requires a KMS key ID")
		}
	default:
		return fmt.Errorf("unsupported S3 encryption mode: %q", c.EncryptionMode)
	}
	return nil
}

// normalizedS3EncryptionMode returns the effective encryption mode.
func (c *S3BackendConfig) normalizedS3EncryptionMode() string {
	mode := strings.ToLower(strings.TrimSpace(c.EncryptionMode))
	if mode == "" {
		return "none"
	}
	return mode
}

// s3KMSKeyID returns the effective SSE-KMS key.
func (c *S3BackendConfig) s3KMSKeyID() string {
	if key := strings.TrimSpace(c.SSEKMSKeyID); key != "" {
		return key
	}
	return strings.TrimSpace(c.KMSKeyID)
}

// S3ClientAPI defines the subset of s3.Client methods used by S3Backend
type S3ClientAPI interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

// S3Backend implements SnapshotBackend for S3-compatible storage
type S3Backend struct {
	client     S3ClientAPI
	bucket     string
	prefix     string
	transport  *http.Transport
	httpClient *http.Client

	mu                sync.RWMutex
	encryptionMode    string
	sseKMSKeyID       string
	serverSideEnc     string
	bucketKeyEnabled  bool
	lastObjectVersion string
}

// AsyncS3Backend wraps S3Backend for background execution
type AsyncS3Backend struct {
	*S3Backend
	jobs   chan asyncJob
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

type asyncJob struct {
	name string
	data []byte
}

// NewS3Backend creates a new S3 backend from configuration
func NewS3Backend(cfg *S3BackendConfig) (SnapshotBackend, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid S3 config: %w", err)
	}

	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}

	// Configure connection pool settings with defaults
	maxIdleConns := cfg.MaxIdleConns
	if maxIdleConns <= 0 {
		maxIdleConns = DefaultMaxIdleConns
	}
	maxIdleConnsPerHost := cfg.MaxIdleConnsPerHost
	if maxIdleConnsPerHost <= 0 {
		maxIdleConnsPerHost = DefaultMaxIdleConnsPerHost
	}
	idleConnTimeout := cfg.IdleConnTimeout
	if idleConnTimeout <= 0 {
		idleConnTimeout = DefaultIdleConnTimeout
	}

	// Use awshttp.BuildableClient so AWS_CA_BUNDLE / custom RootCAs in
	// LoadDefaultConfig works cleanly alongside connection pooling and PQ TLS 1.3.
	buildableClient := awshttp.NewBuildableClient().
		WithTimeout(30 * time.Second).
		WithTransportOptions(func(tr *http.Transport) {
			tr.MaxIdleConns = maxIdleConns
			tr.MaxIdleConnsPerHost = maxIdleConnsPerHost
			tr.IdleConnTimeout = idleConnTimeout
			tr.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{
					tls.X25519MLKEM768,
					tls.SecP256r1MLKEM768,
					tls.SecP384r1MLKEM1024,
				},
			}
		})

	// Build AWS config with custom buildable HTTP client. When static keys are
	// omitted, fall back to the AWS SDK default credential chain (IRSA, EKS Pod
	// Identity, STS session tokens, and IMDSv2).
	loadOpts := []func(*config.LoadOptions) error{
		config.WithRegion(region),
		config.WithHTTPClient(buildableClient),
	}
	if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
		loadOpts = append(loadOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				cfg.AccessKeyID,
				cfg.SecretAccessKey,
				cfg.SessionToken,
			),
		))
	}
	awsCfg, err := config.LoadDefaultConfig(context.Background(), loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}
	if strings.TrimSpace(cfg.AssumeRoleARN) != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		awsCfg.Credentials = stscreds.NewAssumeRoleProvider(stsClient, strings.TrimSpace(cfg.AssumeRoleARN), func(o *stscreds.AssumeRoleOptions) {
			if cfg.ExternalID != "" {
				o.ExternalID = aws.String(cfg.ExternalID)
			}
		})
	}

	transport := buildableClient.GetTransport()
	if bc, ok := awsCfg.HTTPClient.(*awshttp.BuildableClient); ok {
		transport = bc.GetTransport()
	}
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}

	// Create S3 client with optional endpoint override
	opts := func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.UsePathStyle
	}

	client := s3.NewFromConfig(awsCfg, opts)

	backend := &S3Backend{
		client:           client,
		bucket:           cfg.Bucket,
		prefix:           strings.TrimSuffix(cfg.Prefix, "/"),
		transport:        transport,
		httpClient:       httpClient,
		encryptionMode:   cfg.normalizedS3EncryptionMode(),
		sseKMSKeyID:      cfg.s3KMSKeyID(),
		serverSideEnc:    strings.TrimSpace(cfg.ServerSideEncryption),
		bucketKeyEnabled: cfg.BucketKeyEnabled,
	}

	if cfg.AsyncEnabled {
		workerCount := cfg.WorkerCount
		if workerCount <= 0 {
			workerCount = 4
		}
		queueSize := cfg.QueueSize
		if queueSize <= 0 {
			queueSize = 100
		}

		ctx, cancel := context.WithCancel(context.Background())
		asb := &AsyncS3Backend{
			S3Backend: backend,
			jobs:      make(chan asyncJob, queueSize),
			ctx:       ctx,
			cancel:    cancel,
		}

		for i := 0; i < workerCount; i++ {
			asb.wg.Add(1)
			go asb.worker()
		}
		return asb, nil
	}

	return backend, nil
}

// Bucket returns the S3 bucket name
func (b *S3Backend) Bucket() string { return b.bucket }

// Prefix returns the S3 key prefix
func (b *S3Backend) Prefix() string { return b.prefix }

// GetHTTPTransport returns the underlying HTTP transport used for connection pooling
func (b *S3Backend) GetHTTPTransport() *http.Transport {
	return b.transport
}

// GetHTTPClient returns the HTTP client used by this S3 backend
func (b *S3Backend) GetHTTPClient() *http.Client {
	return b.httpClient
}

// ObjectVersion returns the version ID of the most recently written object, if available.
func (b *S3Backend) ObjectVersion() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.lastObjectVersion
}

// Bucket runs the bucket operation.
func (b *AsyncS3Backend) Bucket() string { return b.S3Backend.Bucket() }

// Prefix runs the prefix operation.
func (b *AsyncS3Backend) Prefix() string { return b.S3Backend.Prefix() }

// GetHTTPTransport returns the http transport.
func (b *AsyncS3Backend) GetHTTPTransport() *http.Transport { return b.S3Backend.GetHTTPTransport() }

// GetHTTPClient returns the http client.
func (b *AsyncS3Backend) GetHTTPClient() *http.Client { return b.S3Backend.GetHTTPClient() }

// WriteSnapshot runs the write snapshot operation.
func (b *AsyncS3Backend) WriteSnapshot(ctx context.Context, name string, data []byte) error {
	return b.S3Backend.WriteSnapshot(ctx, name, data)
}

// ReadSnapshot runs the read snapshot operation.
func (b *AsyncS3Backend) ReadSnapshot(ctx context.Context, name string) (io.ReadCloser, error) {
	return b.S3Backend.ReadSnapshot(ctx, name)
}

// WriteSnapshotFile runs the write snapshot file operation.
func (b *AsyncS3Backend) WriteSnapshotFile(ctx context.Context, name, ext string, r io.Reader) error {
	return b.S3Backend.WriteSnapshotFile(ctx, name, ext, r)
}

// ReadSnapshotFile runs the read snapshot file operation.
func (b *AsyncS3Backend) ReadSnapshotFile(ctx context.Context, name, ext string) (io.ReadCloser, error) {
	return b.S3Backend.ReadSnapshotFile(ctx, name, ext)
}

// ListSnapshots runs the list snapshots operation.
func (b *AsyncS3Backend) ListSnapshots(ctx context.Context) ([]string, error) {
	return b.S3Backend.ListSnapshots(ctx)
}

// DeleteSnapshot runs the delete snapshot operation.
func (b *AsyncS3Backend) DeleteSnapshot(ctx context.Context, name string) error {
	return b.S3Backend.DeleteSnapshot(ctx, name)
}

// buildS3Key constructs the S3 key for a snapshot
func buildS3Key(prefix, name string) string {
	return buildS3KeyWithExt(prefix, name, ".parquet")
}

func buildS3KeyWithExt(prefix, name, ext string) string {
	key := path.Join("snapshots", name+ext)
	if prefix != "" {
		prefix = strings.TrimSuffix(prefix, "/")
		key = path.Join(prefix, key)
	}
	return key
}

// WriteSnapshot uploads snapshot data to S3
func (b *S3Backend) WriteSnapshot(ctx context.Context, name string, data []byte) error {
	return b.WriteSnapshotFile(ctx, name, ".parquet", bytes.NewReader(data))
}

// WriteSnapshotFile writes a snapshot file with a custom extension
func (b *S3Backend) WriteSnapshotFile(ctx context.Context, name, ext string, r io.Reader) error {
	key := buildS3KeyWithExt(b.prefix, name, ext)

	// For generic readers, we may not know the size easily for multipart optimization
	// unless r is bytes.Reader/Buffer or *os.File
	// AWS SDK PutObject can take io.Reader.
	// Determine content type based on extension?
	contentType := "application/octet-stream"
	if ext == ".parquet" {
		contentType = "application/vnd.apache.parquet"
	}

	// Simple upload for now. For large files (multipart), we'd need size or Manager.
	// Assuming io.Reader is streamable.

	putInput := &s3.PutObjectInput{
		Bucket:      aws.String(b.bucket),
		Key:         aws.String(key),
		Body:        r,
		ContentType: aws.String(contentType),
	}
	b.applyServerSideEncryption(putInput)

	out, err := b.client.PutObject(ctx, putInput)
	if err != nil {
		return NewS3Error("upload", b.bucket, name, err)
	}
	if out != nil && out.VersionId != nil {
		b.mu.Lock()
		b.lastObjectVersion = aws.ToString(out.VersionId)
		b.mu.Unlock()
	}

	return nil
}

func (b *S3Backend) applyServerSideEncryption(input *s3.PutObjectInput) {
	if input == nil {
		return
	}
	switch {
	case strings.EqualFold(b.serverSideEnc, string(types.ServerSideEncryptionAwsKms)):
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
	case strings.EqualFold(b.serverSideEnc, string(types.ServerSideEncryptionAes256)):
		input.ServerSideEncryption = types.ServerSideEncryptionAes256
	case b.encryptionMode == "sse-kms", b.encryptionMode == "aws:kms", b.encryptionMode == "kms":
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
	case b.encryptionMode == "sse-s3", b.encryptionMode == "aes256":
		input.ServerSideEncryption = types.ServerSideEncryptionAes256
	}
	if b.sseKMSKeyID != "" {
		if input.ServerSideEncryption == "" {
			input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		}
		input.SSEKMSKeyId = aws.String(b.sseKMSKeyID)
	}
	if b.bucketKeyEnabled {
		input.BucketKeyEnabled = aws.Bool(true)
	}
}

// WriteSnapshotAsync queues a snapshot for background upload
func (b *AsyncS3Backend) WriteSnapshotAsync(name string, data []byte) {
	select {
	case b.jobs <- asyncJob{name: name, data: data}:
	default:
		// Drop if full
	}
}

func (b *AsyncS3Backend) worker() {
	defer b.wg.Done()
	for {
		select {
		case <-b.ctx.Done():
			return
		case job := <-b.jobs:
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
			_ = b.WriteSnapshot(ctx, job.name, job.data)
			cancel()
		}
	}
}

// WriteSnapshotAsync on sync backend is just a wrapper
func (b *S3Backend) WriteSnapshotAsync(name string, data []byte) {
	_ = b.WriteSnapshot(context.Background(), name, data)
}

// Close gracefully shuts down workers
func (b *AsyncS3Backend) Close() {
	b.cancel()
	b.wg.Wait()
}

// ReadSnapshot downloads snapshot data from S3
func (b *S3Backend) ReadSnapshot(ctx context.Context, name string) (io.ReadCloser, error) {
	return b.ReadSnapshotFile(ctx, name, ".parquet")
}

// ReadSnapshotFile downloads snapshot data with custom extension from S3
func (b *S3Backend) ReadSnapshotFile(ctx context.Context, name, ext string) (io.ReadCloser, error) {
	key := buildS3KeyWithExt(b.prefix, name, ext)

	result, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		// Check for NoSuchKey error
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, &NotFoundError{Name: name}
		}
		// Also check for NotFound in error message (some S3-compatible services)
		if strings.Contains(err.Error(), "NoSuchKey") || strings.Contains(err.Error(), "NotFound") {
			return nil, &NotFoundError{Name: name}
		}
		return nil, NewS3Error("download", b.bucket, name, err)
	}

	return result.Body, nil
}

// ListSnapshots returns all collection names that have snapshots
func (b *S3Backend) ListSnapshots(ctx context.Context) ([]string, error) {
	prefix := path.Join(b.prefix, "snapshots") + "/"
	if b.prefix == "" {
		prefix = "snapshots/"
	}

	var collections []string
	paginator := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.bucket),
		Prefix: aws.String(prefix),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, NewS3Error("list", b.bucket, b.prefix, err)
		}

		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			// Extract collection name from key
			base := path.Base(key)
			if strings.HasSuffix(base, ".parquet") {
				name := strings.TrimSuffix(base, ".parquet")
				collections = append(collections, name)
			}
		}
	}

	return collections, nil
}

// DeleteSnapshot removes a snapshot from S3
func (b *S3Backend) DeleteSnapshot(ctx context.Context, name string) error {
	key := buildS3Key(b.prefix, name)

	_, err := b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return NewS3Error("delete", b.bucket, name, err)
	}

	return nil
}
