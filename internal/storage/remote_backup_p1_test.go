package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"sync"
	"testing"

	"github.com/23skdu/longbow/internal/security"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

type recordingS3Client struct {
	mu       sync.Mutex
	putInput []*s3.PutObjectInput
	objects  map[string][]byte
	version  string
}

func newRecordingS3Client(version string) *recordingS3Client {
	return &recordingS3Client{
		objects: make(map[string][]byte),
		version: version,
	}
}

func (r *recordingS3Client) PutObject(_ context.Context, params *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	data, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.objects[aws.ToString(params.Key)] = data
	copied := *params
	r.putInput = append(r.putInput, &copied)
	ver := r.version
	r.mu.Unlock()
	return &s3.PutObjectOutput{VersionId: aws.String(ver)}, nil
}

func (r *recordingS3Client) GetObject(_ context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	r.mu.Lock()
	data, ok := r.objects[aws.ToString(params.Key)]
	r.mu.Unlock()
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func (r *recordingS3Client) DeleteObject(_ context.Context, params *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	r.mu.Lock()
	delete(r.objects, aws.ToString(params.Key))
	r.mu.Unlock()
	return &s3.DeleteObjectOutput{}, nil
}

func (r *recordingS3Client) ListObjectsV2(_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return &s3.ListObjectsV2Output{}, nil
}

func (r *recordingS3Client) HeadObject(_ context.Context, _ *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return &s3.HeadObjectOutput{}, nil
}

func TestS3BackendSSEAndVersionCapture(t *testing.T) {
	ctx := context.Background()
	rec := newRecordingS3Client("ver-kms-001")
	backend := &S3Backend{
		client:           rec,
		bucket:           "backup-bucket",
		prefix:           "prod",
		encryptionMode:   "sse-kms",
		sseKMSKeyID:      "arn:aws:kms:us-west-2:123456789012:key/test-key",
		bucketKeyEnabled: true,
	}

	// Wrap with CipherEngine and verify both SSE-KMS headers and ciphertext body.
	masterKey := make([]byte, 32)
	_, err := rand.Read(masterKey)
	require.NoError(t, err)
	kp, err := security.NewLocalKeyProvider(masterKey)
	require.NoError(t, err)
	ce, err := NewCipherEngine(ctx, kp)
	require.NoError(t, err)

	wrapped := NewEncryptedSnapshotBackend(backend, ce)
	plain := []byte("sensitive-snapshot-vector-archive")
	require.NoError(t, wrapped.WriteSnapshotFile(ctx, "snap-1", ".tar.gz", bytes.NewReader(plain)))

	ov, ok := wrapped.(interface{ ObjectVersion() string })
	require.True(t, ok)
	require.Equal(t, "ver-kms-001", ov.ObjectVersion())
	require.Len(t, rec.putInput, 1)
	in := rec.putInput[0]
	require.Equal(t, types.ServerSideEncryptionAwsKms, in.ServerSideEncryption)
	require.Equal(t, "arn:aws:kms:us-west-2:123456789012:key/test-key", aws.ToString(in.SSEKMSKeyId))
	require.True(t, aws.ToBool(in.BucketKeyEnabled))

	rawStored := rec.objects["prod/snapshots/snap-1.tar.gz"]
	require.NotContains(t, string(rawStored), "sensitive-snapshot")

	rc, err := wrapped.ReadSnapshotFile(ctx, "snap-1", ".tar.gz")
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, plain, got)

	// Verify SSE-S3 header path as well.
	recS3 := newRecordingS3Client("ver-s3-002")
	backendS3 := &S3Backend{
		client:         recS3,
		bucket:         "backup-bucket",
		encryptionMode: "sse-s3",
	}
	require.NoError(t, backendS3.WriteSnapshotFile(ctx, "snap-2", ".parquet", bytes.NewReader([]byte("pq"))))
	require.Equal(t, types.ServerSideEncryptionAes256, recS3.putInput[0].ServerSideEncryption)
	require.Equal(t, "ver-s3-002", backendS3.ObjectVersion())
}

func TestS3RemoteStorageEncryptionEnforcement(t *testing.T) {
	ctx := context.Background()
	require.Error(t, S3RemoteOptions{RequireEncryption: true}.Validate())
	require.Error(t, S3RemoteOptions{EncryptionMode: "sse-kms"}.Validate())
	require.NoError(t, S3RemoteOptions{EncryptionMode: "sse-kms", KMSKeyID: "kms-1", RequireEncryption: true}.Validate())

	rec := newRecordingS3Client("v1")
	rs := &S3RemoteStorage{client: rec, bucket: "b"}
	require.NoError(t, rs.ConfigureEncryption(S3RemoteOptions{
		EncryptionMode:    "sse-kms",
		KMSKeyID:          "kms-remote-key",
		BucketKeyEnabled:  true,
		RequireEncryption: true,
	}))
	require.NoError(t, rs.Put(ctx, "blocks/1", bytes.NewReader([]byte("block-data"))))
	require.Len(t, rec.putInput, 1)
	require.Equal(t, types.ServerSideEncryptionAwsKms, rec.putInput[0].ServerSideEncryption)
	require.Equal(t, "kms-remote-key", aws.ToString(rec.putInput[0].SSEKMSKeyId))
	require.True(t, aws.ToBool(rec.putInput[0].BucketKeyEnabled))

	// Fail closed if RequireEncryption is set without an encryption mode.
	unenc := &S3RemoteStorage{client: rec, bucket: "b", requireEncryption: true}
	require.Error(t, unenc.Put(ctx, "blocks/2", bytes.NewReader([]byte("plain"))))
}

func TestGCSRemoteStorageEncryptionValidation(t *testing.T) {
	require.Error(t, GCSRemoteOptions{RequireEncryption: true}.Validate())
	require.Error(t, GCSRemoteOptions{EncryptionMode: "cmek"}.Validate())
	require.NoError(t, GCSRemoteOptions{
		EncryptionMode:    "cmek",
		CMEKKeyID:         "projects/p/locations/us/keyRings/r/cryptoKeys/k",
		RequireEncryption: true,
	}.Validate())
}
