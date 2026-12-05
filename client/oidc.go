package client

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/23skdu/longbow/internal/security"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"google.golang.org/grpc/metadata"
)

const defaultGoogleMetadataURL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"

// SetAPIKey updates the bearer token / API key used by WithAuthContext.
func (c *SmartClient) SetAPIKey(token string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.apiKey = token
	c.mu.Unlock()
}

// AcquireAWSWebIdentityToken reads an EKS/IRSA web identity JWT from
// AWS_WEB_IDENTITY_TOKEN_FILE.
func AcquireAWSWebIdentityToken() (string, error) {
	tokenFile := strings.TrimSpace(os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE"))
	if tokenFile == "" {
		return "", errors.New("AWS_WEB_IDENTITY_TOKEN_FILE is not set")
	}
	raw, err := os.ReadFile(filepath.Clean(tokenFile)) // #nosec G304 G703 - standard AWS IRSA token file path from env
	if err != nil {
		return "", fmt.Errorf("read AWS web identity token file: %w", err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("AWS web identity token file is empty")
	}
	return tok, nil
}

// AuthenticateWithAWSIAM acquires either an EKS IRSA web-identity JWT or an
// EKS Pod Identity / STS GetCallerIdentity proof token and exchanges it for a
// short-lived Longbow session credential.
func (c *SmartClient) AuthenticateWithAWSIAM(ctx context.Context, region string, ttl time.Duration) (string, error) {
	if strings.TrimSpace(os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")) != "" {
		jwtTok, err := AcquireAWSWebIdentityToken()
		if err != nil {
			return "", err
		}
		return c.ExchangeOIDCToken(ctx, jwtTok, ttl)
	}
	creds, err := AcquireAWSPodIdentityCredentials(ctx)
	if err != nil {
		return "", err
	}
	proofTok, err := BuildAWSSTSCallerIdentityToken(ctx, region, creds.AccessKeyID, creds.SecretAccessKey, creds.Token)
	if err != nil {
		return "", err
	}
	return c.ExchangeOIDCToken(ctx, proofTok, ttl)
}

// AWSPodIdentityCredentials holds temporary credentials returned by the EKS Pod Identity Agent.
type AWSPodIdentityCredentials struct {
	AccessKeyID     string `json:"AccessKeyId"`
	SecretAccessKey string `json:"SecretAccessKey"`
	Token           string `json:"Token"`
	RoleARN         string `json:"RoleArn,omitempty"`
}

// AcquireAWSPodIdentityCredentials fetches temporary IAM credentials from the
// EKS Pod Identity Agent (`AWS_CONTAINER_CREDENTIALS_FULL_URI` + optional
// `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` / `AWS_CONTAINER_AUTHORIZATION_TOKEN`).
func AcquireAWSPodIdentityCredentials(ctx context.Context) (*AWSPodIdentityCredentials, error) {
	fullURI := strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"))
	if fullURI == "" {
		if rel := strings.TrimSpace(os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")); rel != "" {
			fullURI = "http://169.254.170.2" + rel
		}
	}
	if fullURI == "" {
		return nil, errors.New("AWS_CONTAINER_CREDENTIALS_FULL_URI is not set")
	}
	authTok := strings.TrimSpace(os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN"))
	if authFile := strings.TrimSpace(os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")); authFile != "" {
		raw, err := os.ReadFile(filepath.Clean(authFile)) // #nosec G304 G703 - standard EKS Pod Identity token path
		if err != nil {
			return nil, fmt.Errorf("read AWS container authorization token file: %w", err)
		}
		authTok = strings.TrimSpace(string(raw))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURI, nil) // #nosec G107 G704 - EKS Pod Identity agent endpoint from env
	if err != nil {
		return nil, err
	}
	if authTok != "" {
		req.Header.Set("Authorization", authTok)
	}
	httpc := &http.Client{Timeout: 5 * time.Second}
	resp, err := httpc.Do(req) // #nosec G704 - EKS Pod Identity endpoint
	if err != nil {
		return nil, fmt.Errorf("fetch EKS Pod Identity credentials: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("EKS Pod Identity agent status %d", resp.StatusCode)
	}
	var creds AWSPodIdentityCredentials
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&creds); err != nil {
		return nil, fmt.Errorf("decode EKS Pod Identity credentials: %w", err)
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return nil, errors.New("EKS Pod Identity response missing temporary credentials")
	}
	return &creds, nil
}

// BuildAWSSTSCallerIdentityToken signs an AWS STS GetCallerIdentity HTTP POST
// request using AWS SigV4 and encodes it as a Longbow aws-sts-v1 bearer proof.
func BuildAWSSTSCallerIdentityToken(ctx context.Context, region, accessKey, secretKey, sessionToken string, stsEndpoint ...string) (string, error) {
	if region == "" {
		region = strings.TrimSpace(os.Getenv("AWS_REGION"))
	}
	if region == "" {
		region = "us-east-1"
	}
	if accessKey == "" || secretKey == "" {
		return "", errors.New("aws access key and secret key are required")
	}
	endpoint := fmt.Sprintf("https://sts.%s.amazonaws.com/", region)
	if len(stsEndpoint) > 0 && strings.TrimSpace(stsEndpoint[0]) != "" {
		endpoint = strings.TrimSpace(stsEndpoint[0])
	}
	const body = "Action=GetCallerIdentity&Version=2011-06-15"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(body)) // #nosec G704 - request is only SigV4-signed locally; server allowlists STS endpoints
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	sum := sha256.Sum256([]byte(body))
	signer := v4.NewSigner()
	if err := signer.SignHTTP(ctx, aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
	}, req, hex.EncodeToString(sum[:]), "sts", region, time.Now().UTC()); err != nil {
		return "", fmt.Errorf("sign AWS STS request: %w", err)
	}
	headers := make(map[string]string, len(req.Header))
	for k, vals := range req.Header {
		if len(vals) > 0 {
			headers[k] = vals[0]
		}
	}
	proof := security.AWSSTSCallerIdentityProof{
		Method:  http.MethodPost,
		URL:     endpoint,
		Headers: headers,
		Body:    body,
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		return "", err
	}
	return security.AWSSTSTokenPrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// AcquireGoogleIDToken fetches a Google Cloud IAM identity token from the GCE
// metadata server for the requested audience.
func AcquireGoogleIDToken(ctx context.Context, audience string) (string, error) {
	return acquireGoogleIDTokenFromEndpoint(ctx, defaultGoogleMetadataURL, audience)
}

func acquireGoogleIDTokenFromEndpoint(ctx context.Context, endpoint, audience string) (string, error) {
	if strings.TrimSpace(audience) == "" {
		return "", errors.New("audience is required")
	}
	u := endpoint + "?audience=" + url.QueryEscape(audience) + "&format=full"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil) // #nosec G107 G704 - GCE metadata endpoint
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	httpc := &http.Client{Timeout: 5 * time.Second}
	resp, err := httpc.Do(req) // #nosec G704 - GCE metadata endpoint
	if err != nil {
		return "", fmt.Errorf("fetch Google ID token: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("google metadata status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(body))
	if tok == "" {
		return "", errors.New("empty Google ID token response")
	}
	return tok, nil
}

// ExchangeOIDCToken exchanges a federated OIDC JWT for a short-lived Longbow
// session token via the ExchangeOIDCToken Flight action and updates SmartClient's
// active bearer credential.
func (c *SmartClient) ExchangeOIDCToken(ctx context.Context, oidcToken string, ttl time.Duration) (string, error) {
	if c == nil {
		return "", errors.New("nil SmartClient")
	}
	if strings.TrimSpace(oidcToken) == "" {
		return "", errors.New("oidcToken is required")
	}
	payload, err := json.Marshal(map[string]any{
		"token":       oidcToken,
		"ttl_seconds": int64(ttl.Seconds()),
	})
	if err != nil {
		return "", err
	}
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+oidcToken)
	c.mu.RLock()
	tenantID := c.tenantID
	c.mu.RUnlock()
	if tenantID != "" {
		callCtx = metadata.AppendToOutgoingContext(callCtx, "x-tenant-id", tenantID)
	}

	stream, err := c.DoAction(callCtx, &flight.Action{
		Type: "ExchangeOIDCToken",
		Body: payload,
	})
	if err != nil {
		return "", fmt.Errorf("ExchangeOIDCToken action: %w", err)
	}
	res, err := stream.Recv()
	if err != nil {
		return "", fmt.Errorf("ExchangeOIDCToken recv: %w", err)
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(res.Body, &out); err != nil {
		return "", fmt.Errorf("ExchangeOIDCToken decode: %w", err)
	}
	if out.Token == "" {
		return "", errors.New("ExchangeOIDCToken returned empty token")
	}
	c.SetAPIKey(out.Token)
	return out.Token, nil
}
