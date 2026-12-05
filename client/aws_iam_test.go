package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/23skdu/longbow/internal/security"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestAcquireAWSPodIdentityCredentials(t *testing.T) {
	authFile := filepath.Join(t.TempDir(), "pod-auth-token")
	require.NoError(t, os.WriteFile(authFile, []byte("eks-pod-auth-secret\n"), 0600))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "eks-pod-auth-secret", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"AccessKeyId":"TESTACCESSKEY","SecretAccessKey":"testsecret","Token":"testsession","RoleArn":"arn:aws:iam::123456789012:role/pod-role"}`))
	}))
	defer srv.Close()

	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", srv.URL)
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", authFile)
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "")

	creds, err := AcquireAWSPodIdentityCredentials(context.Background())
	require.NoError(t, err)
	require.Equal(t, "TESTACCESSKEY", creds.AccessKeyID)
	require.Equal(t, "testsession", creds.Token)
	require.Equal(t, "arn:aws:iam::123456789012:role/pod-role", creds.RoleARN)
}

func TestBuildAWSSTSCallerIdentityTokenAndAuthenticate(t *testing.T) {
	tok, err := BuildAWSSTSCallerIdentityToken(
		context.Background(),
		"us-east-1",
		"TESTACCESSKEY",
		"testsecretkey",
		"testsessiontoken",
		"https://sts.us-east-1.amazonaws.com/",
	)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(tok, security.AWSSTSTokenPrefix))

	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(tok, security.AWSSTSTokenPrefix))
	require.NoError(t, err)
	var proof security.AWSSTSCallerIdentityProof
	require.NoError(t, json.Unmarshal(raw, &proof))
	require.Equal(t, http.MethodPost, proof.Method)
	require.Equal(t, "https://sts.us-east-1.amazonaws.com/", proof.URL)
	require.Contains(t, proof.Headers["Authorization"], "AWS4-HMAC-SHA256")
	require.Equal(t, "testsessiontoken", proof.Headers["X-Amz-Security-Token"])

	// Verify AuthenticateWithAWSIAM Pod Identity end-to-end against mock Flight server.
	podSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"AccessKeyId":"TESTACCESSKEY","SecretAccessKey":"testsecret","Token":"podsess"}`))
	}))
	defer podSrv.Close()
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", podSrv.URL)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer(grpc.Creds(insecure.NewCredentials()))
	mock := &mockOIDCExchangeServer{}
	flight.RegisterFlightServiceServer(gs, mock)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	sc, err := NewSmartClientWithConfig(ClientConfig{Addr: lis.Addr().String()})
	require.NoError(t, err)
	defer func() { _ = sc.Close() }()

	sess, err := sc.AuthenticateWithAWSIAM(context.Background(), "us-east-1", 5*time.Minute)
	require.NoError(t, err)
	require.Equal(t, "lbk_short_session_123", sess)
	require.True(t, strings.HasPrefix(mock.seenAuth, "Bearer "+security.AWSSTSTokenPrefix))
}
