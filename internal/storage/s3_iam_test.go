package storage

import "testing"

func TestS3BackendConfigIAMValidation(t *testing.T) {
	// Static keys unset + UseDefaultCredentials=false + no AWS runtime env -> fail.
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")

	noCreds := &S3BackendConfig{Bucket: "test-bucket", Region: "us-east-1"}
	if err := noCreds.Validate(); err == nil {
		t.Fatal("expected missing credentials error when no static keys or IAM role config are set")
	}

	// Half-specified static keys must fail even when UseDefaultCredentials=true.
	halfStatic := &S3BackendConfig{
		Bucket:                "test-bucket",
		AccessKeyID:           "AKIAONLY",
		UseDefaultCredentials: true,
	}
	if err := halfStatic.Validate(); err == nil {
		t.Fatal("expected error when only AccessKeyID is provided")
	}

	// Explicit UseDefaultCredentials with SSE-KMS passes validation without static keys.
	defaultIAM := &S3BackendConfig{
		Bucket:                "test-bucket",
		Region:                "us-east-1",
		UseDefaultCredentials: true,
		AssumeRoleARN:         "arn:aws:iam::123456789012:role/longbow-backup",
		ExternalID:            "longbow-ext-1",
		EncryptionMode:        "sse-kms",
		KMSKeyID:              "arn:aws:kms:us-east-1:123456789012:key/1234",
		BucketKeyEnabled:      true,
		RequireEncryption:     true,
	}
	if err := defaultIAM.Validate(); err != nil {
		t.Fatalf("expected IAM config to validate, got: %v", err)
	}

	// IRSA web-identity token env automatically satisfies credential validation.
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/var/run/secrets/eks.amazonaws.com/serviceaccount/token")
	irsaCfg := &S3BackendConfig{Bucket: "test-bucket", Region: "us-east-1"}
	if err := irsaCfg.Validate(); err != nil {
		t.Fatalf("expected IRSA env config to validate, got: %v", err)
	}
}
