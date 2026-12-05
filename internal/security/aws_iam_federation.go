package security

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/23skdu/longbow/internal/metrics"
)

// AWSSTSTokenPrefix identifies presigned/signed AWS STS GetCallerIdentity proof tokens.
const AWSSTSTokenPrefix = "aws-sts-v1." // #nosec G101 - proof format prefix constant, not a credential

var awsSTSAllowedHostRe = regexp.MustCompile(`^sts(\.[a-z0-9-]+)?\.amazonaws\.com(\.cn)?$`)

// IAMRoleMapping defines deterministic derivation of Longbow RBAC role,
// tenant/namespace scope, datasets, and RLS filters from an AWS IAM Role ARN
// or EKS IRSA ServiceAccount identity.
type IAMRoleMapping struct {
	// Matchers (non-empty matchers must ALL match when multiple are supplied):
	RoleARNPattern  string `json:"role_arn_pattern,omitempty"`
	SubjectPattern  string `json:"subject_pattern,omitempty"`
	K8sNamespace    string `json:"k8s_namespace,omitempty"`
	ServiceAccount  string `json:"service_account,omitempty"`
	PrincipalTagKey string `json:"principal_tag_key,omitempty"`
	PrincipalTagVal string `json:"principal_tag_value,omitempty"`

	// Derived Longbow entitlements:
	Role       string            `json:"role"`
	TenantID   string            `json:"tenant_id,omitempty"`
	Namespace  string            `json:"namespace,omitempty"`
	Datasets   []string          `json:"datasets,omitempty"`
	RowFilters map[string]string `json:"row_filters,omitempty"`
	Admin      bool              `json:"admin,omitempty"`
}

// AWSSTSCallerIdentityProof represents a SigV4-signed AWS STS GetCallerIdentity
// HTTP request forwarded to Longbow for EKS Pod Identity or IAM Role proof.
type AWSSTSCallerIdentityProof struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body,omitempty"`
}

type stsGetCallerIdentityXML struct {
	Result struct {
		UserID  string `xml:"UserId"`
		Account string `xml:"Account"`
		Arn     string `xml:"Arn"`
	} `xml:"GetCallerIdentityResult"`
}

type awsDerivedContext struct {
	Mechanism       string
	RoleARN         string
	CanonicalRole   string
	AccountID       string
	K8sNamespace    string
	ServiceAccount  string
	PrincipalTags   map[string]string
	HasPrincipalARN bool
}

// CanonicalIAMRoleARN normalizes an AWS STS assumed-role ARN
// (`arn:aws:sts::<acct>:assumed-role/<role>/<session>`) or IAM role ARN
// (`arn:aws:iam::<acct>:role/<role>`) into canonical `arn:aws:iam::<acct>:role/<role>`
// form plus extracts the 12-digit AWS account ID.
func CanonicalIAMRoleARN(rawARN string) (canonical string, accountID string) {
	trimmed := strings.TrimSpace(rawARN)
	parts := strings.Split(trimmed, ":")
	if len(parts) < 6 {
		return trimmed, ""
	}
	acct := parts[4]
	service := parts[2]
	resource := strings.Join(parts[5:], ":")
	if service == "sts" && strings.HasPrefix(resource, "assumed-role/") {
		sub := strings.TrimPrefix(resource, "assumed-role/")
		segs := strings.SplitN(sub, "/", 2)
		if len(segs) >= 1 && segs[0] != "" {
			return fmt.Sprintf("arn:%s:iam::%s:role/%s", parts[1], acct, segs[0]), acct
		}
	}
	return trimmed, acct
}

// ParseEKSSubject extracts Kubernetes namespace and ServiceAccount name from
// an EKS IRSA JWT `sub` claim (`system:serviceaccount:<namespace>:<name>`).
func ParseEKSSubject(sub string) (k8sNS, sa string, ok bool) {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(sub, prefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(sub, prefix)
	parts := strings.SplitN(rest, ":", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func matchWildcard(pattern, value string) bool {
	if pattern == "" {
		return true
	}
	if pattern == "*" {
		return value != ""
	}
	// Iterative two-pointer glob supporting multiple '*' segments safely without regex compilation.
	pIdx, vIdx := 0, 0
	starIdx, matchIdx := -1, 0
	for vIdx < len(value) {
		if pIdx < len(pattern) && (pattern[pIdx] == value[vIdx] || pattern[pIdx] == '?') {
			pIdx++
			vIdx++
		} else if pIdx < len(pattern) && pattern[pIdx] == '*' {
			starIdx = pIdx
			matchIdx = vIdx
			pIdx++
		} else if starIdx != -1 {
			pIdx = starIdx + 1
			matchIdx++
			vIdx = matchIdx
		} else {
			return false
		}
	}
	for pIdx < len(pattern) && pattern[pIdx] == '*' {
		pIdx++
	}
	return pIdx == len(pattern)
}

func extractAWSEKSContext(raw map[string]interface{}, sub string) awsDerivedContext {
	dc := awsDerivedContext{
		PrincipalTags: make(map[string]string),
	}
	if kns, ksa, ok := ParseEKSSubject(sub); ok {
		dc.Mechanism = "irsa"
		dc.K8sNamespace = kns
		dc.ServiceAccount = ksa
	}
	if k8sObj, ok := raw["kubernetes.io"].(map[string]interface{}); ok {
		if dc.Mechanism == "" {
			dc.Mechanism = "irsa"
		}
		if ns, _ := k8sObj["namespace"].(string); ns != "" && dc.K8sNamespace == "" {
			dc.K8sNamespace = ns
		}
		if saObj, ok := k8sObj["serviceaccount"].(map[string]interface{}); ok {
			if name, _ := saObj["name"].(string); name != "" && dc.ServiceAccount == "" {
				dc.ServiceAccount = name
			}
		}
	}

	for _, key := range []string{"arn", "role_arn", "aws:SourceArn", "aws:arn"} {
		if v, _ := raw[key].(string); strings.TrimSpace(v) != "" {
			dc.RoleARN = strings.TrimSpace(v)
			dc.CanonicalRole, dc.AccountID = CanonicalIAMRoleARN(dc.RoleARN)
			dc.HasPrincipalARN = true
			if dc.Mechanism == "" {
				dc.Mechanism = "sts"
			}
			break
		}
	}

	for _, tagKey := range []string{"https://aws.amazon.com/tags", "principal_tags", "aws:PrincipalTag"} {
		if m, ok := raw[tagKey].(map[string]interface{}); ok {
			// Handle Cognito/IAM SAML nested principal_tags map (`{"principal_tags": {...}}`).
			if nested, ok := m["principal_tags"].(map[string]interface{}); ok {
				m = nested
			}
			for k, v := range m {
				switch val := v.(type) {
				case string:
					dc.PrincipalTags[k] = val
				case []interface{}:
					if len(val) > 0 {
						if s, ok := val[0].(string); ok {
							dc.PrincipalTags[k] = s
						}
					}
				}
			}
		}
	}
	return dc
}

func validateAWSIAMTrustPolicy(cfg OIDCIssuerConfig, oidc *OIDCClaims) error {
	if oidc == nil {
		return nil
	}
	dc := extractAWSEKSContext(oidc.Raw, oidc.Subject)
	if dc.Mechanism == "" && cfg.Provider == OIDCProviderAWS {
		dc.Mechanism = "irsa"
	}

	if cfg.AWSAccountID != "" && dc.AccountID != "" && dc.AccountID != cfg.AWSAccountID {
		if dc.Mechanism != "" {
			metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "deny").Inc()
		}
		return fmt.Errorf("aws account %q does not match allowed account %q", dc.AccountID, cfg.AWSAccountID)
	}

	if cfg.TrustPolicyARN != "" {
		// Enforce TrustPolicyARN when an ARN is present or when TrustPolicyARN targets
		// an EKS ServiceAccount / Role ARN pattern.
		if dc.HasPrincipalARN {
			if !matchWildcard(cfg.TrustPolicyARN, dc.RoleARN) && !matchWildcard(cfg.TrustPolicyARN, dc.CanonicalRole) {
				metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "deny").Inc()
				return fmt.Errorf("aws trust policy ARN mismatch: identity %q rejected", dc.RoleARN)
			}
		} else if !strings.HasPrefix(cfg.TrustPolicyARN, "arn:") {
			if !matchWildcard(cfg.TrustPolicyARN, oidc.Subject) {
				metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "deny").Inc()
				return fmt.Errorf("aws trust policy subject mismatch: %q rejected", oidc.Subject)
			}
		} else if len(cfg.RoleMappings) == 0 && oidc.Raw["role_arn"] == nil && oidc.Raw["arn"] == nil {
			// When TrustPolicyARN is an IAM ARN and the issuer sends an EKS IRSA JWT without
			// role_arn claim, require either matching kubernetes.io binding or explicit RoleMappings.
			roleFromARN := extractIAMRoleName(cfg.TrustPolicyARN)
			if roleFromARN == "" || (dc.ServiceAccount != "" && !matchWildcard(roleFromARN, dc.ServiceAccount) && !strings.Contains(dc.ServiceAccount, roleFromARN)) {
				// Allow explicit kubernetes role_mappings even if SA name differs from IAM role name.
				if dc.ServiceAccount == "" {
					metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "deny").Inc()
					return fmt.Errorf("aws trust policy requires IAM role ARN or EKS serviceaccount binding")
				}
			}
		}
	}

	if cfg.StrictRoleMapping {
		if _, ok := findMatchingIAMMapping(cfg.RoleMappings, oidc.Subject, dc); !ok {
			if dc.Mechanism != "" {
				metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "deny").Inc()
			}
			return fmt.Errorf("strict role mapping rejected principal %q", oidc.Subject)
		}
	}

	if dc.Mechanism != "" {
		metrics.AWSIAMFederationTotal.WithLabelValues(dc.Mechanism, "allow").Inc()
	}
	return nil
}

func extractIAMRoleName(arn string) string {
	idx := strings.LastIndex(arn, ":role/")
	if idx == -1 {
		return ""
	}
	rolePath := arn[idx+len(":role/"):]
	if slash := strings.LastIndex(rolePath, "/"); slash != -1 {
		return rolePath[slash+1:]
	}
	return rolePath
}

func findMatchingIAMMapping(mappings []IAMRoleMapping, sub string, dc awsDerivedContext) (IAMRoleMapping, bool) {
	for _, m := range mappings {
		if m.SubjectPattern != "" && !matchWildcard(m.SubjectPattern, sub) {
			continue
		}
		if m.RoleARNPattern != "" {
			if !dc.HasPrincipalARN {
				continue
			}
			if !matchWildcard(m.RoleARNPattern, dc.RoleARN) && !matchWildcard(m.RoleARNPattern, dc.CanonicalRole) {
				continue
			}
		}
		if m.K8sNamespace != "" && !matchWildcard(m.K8sNamespace, dc.K8sNamespace) {
			continue
		}
		if m.ServiceAccount != "" && !matchWildcard(m.ServiceAccount, dc.ServiceAccount) {
			continue
		}
		if m.PrincipalTagKey != "" {
			tagVal, ok := dc.PrincipalTags[m.PrincipalTagKey]
			if !ok || (m.PrincipalTagVal != "" && !matchWildcard(m.PrincipalTagVal, tagVal)) {
				continue
			}
		}
		return m, true
	}
	return IAMRoleMapping{}, false
}

func applyAWSIAMDerivation(cfg OIDCIssuerConfig, raw map[string]interface{}, tc *TenantContext) {
	if tc == nil {
		return
	}
	dc := extractAWSEKSContext(raw, tc.UserID)

	if mapping, ok := findMatchingIAMMapping(cfg.RoleMappings, tc.UserID, dc); ok {
		if mapping.Role != "" {
			tc.Roles = append(tc.Roles, mapping.Role)
		}
		if mapping.Admin {
			tc.IsAdmin = true
		}
		if tc.TenantID == "" && mapping.TenantID != "" {
			tc.TenantID = mapping.TenantID
		}
		if tc.Namespace == "" && mapping.Namespace != "" {
			tc.Namespace = mapping.Namespace
		}
		if len(tc.Datasets) == 0 && len(mapping.Datasets) > 0 {
			tc.Datasets = append(tc.Datasets, mapping.Datasets...)
		}
		if len(mapping.RowFilters) > 0 {
			if tc.RowFilters == nil {
				tc.RowFilters = make(map[string]string, len(mapping.RowFilters))
			}
			for k, v := range mapping.RowFilters {
				if _, exists := tc.RowFilters[k]; !exists {
					tc.RowFilters[k] = v
				}
			}
		}
	}

	// Derive tenant/namespace/datasets from AWS PrincipalTags when explicit claims did not set them.
	if tc.TenantID == "" {
		if v := dc.PrincipalTags["longbow:tenant"]; v != "" {
			tc.TenantID = v
		}
	}
	if tc.Namespace == "" {
		if v := dc.PrincipalTags["longbow:namespace"]; v != "" {
			tc.Namespace = v
		}
	}
	if len(tc.Datasets) == 0 {
		if v := dc.PrincipalTags["longbow:datasets"]; v != "" {
			for _, ds := range strings.Split(v, ",") {
				if trimmed := strings.TrimSpace(ds); trimmed != "" {
					tc.Datasets = append(tc.Datasets, trimmed)
				}
			}
		}
	}
	// Principal tags can grant scoped non-admin roles unless StrictRoleMapping matched only explicit rules.
	if len(tc.Roles) == 0 && !cfg.StrictRoleMapping {
		if roleTag := strings.ToLower(strings.TrimSpace(dc.PrincipalTags["longbow:role"])); roleTag != "" && roleTag != "admin" {
			tc.Roles = append(tc.Roles, roleTag)
		}
	}

	// Fallback EKS ServiceAccount scope (only when non-strict and explicit claims were omitted).
	if cfg.Provider == OIDCProviderAWS && !cfg.StrictRoleMapping {
		if tc.Namespace == "" && dc.K8sNamespace != "" {
			tc.Namespace = dc.K8sNamespace
		}
		if tc.TenantID == "" && dc.K8sNamespace != "" {
			tc.TenantID = dc.K8sNamespace
		}
	}
}

// validateAWSSTSToken verifies a SigV4-signed AWS STS GetCallerIdentity proof
// token (`aws-sts-v1.<base64url(JSON)>`), calls AWS STS (or configured VPC/test
// STSEndpoint), checks TrustPolicyARN & RoleMappings, and returns OIDCClaims.
func (m *OIDCManager) validateAWSSTSToken(ctx context.Context, rawToken string) (*OIDCClaims, error) {
	encoded := strings.TrimPrefix(rawToken, AWSSTSTokenPrefix)
	rawJSON, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("sts token decode: %w", err)
	}
	var proof AWSSTSCallerIdentityProof
	if err := json.Unmarshal(rawJSON, &proof); err != nil {
		return nil, fmt.Errorf("sts proof unmarshal: %w", err)
	}
	if !strings.EqualFold(proof.Method, http.MethodPost) && !strings.EqualFold(proof.Method, http.MethodGet) {
		return nil, errors.New("sts proof requires GET or POST")
	}

	u, err := url.Parse(proof.URL)
	if err != nil || u.Hostname() == "" {
		return nil, errors.New("sts proof contains invalid URL")
	}

	cfg, ok := m.findAWSEndpointIssuer(u)
	if !ok {
		return nil, ErrInvalidProvider
	}

	if err := validateSTSEndpoint(u, cfg); err != nil {
		return nil, err
	}

	reqBody := io.Reader(nil)
	if proof.Body != "" {
		reqBody = strings.NewReader(proof.Body)
	}
	req, err := http.NewRequestWithContext(ctx, strings.ToUpper(proof.Method), u.String(), reqBody) // #nosec G107 G704 - STS host strictly allowlisted by validateSTSEndpoint
	if err != nil {
		return nil, err
	}
	for k, v := range proof.Headers {
		// Prevent caller-supplied Host header smuggling outside AWS STS host.
		if strings.EqualFold(k, "Host") {
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := m.httpc.Do(req) // #nosec G704 - validated AWS STS endpoint
	if err != nil {
		metrics.AWSIAMFederationTotal.WithLabelValues("pod_identity", "deny").Inc()
		return nil, fmt.Errorf("sts GetCallerIdentity failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		metrics.AWSIAMFederationTotal.WithLabelValues("pod_identity", "deny").Inc()
		return nil, fmt.Errorf("sts GetCallerIdentity status %d", resp.StatusCode)
	}

	var parsed stsGetCallerIdentityXML
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("sts XML decode: %w", err)
	}
	if strings.TrimSpace(parsed.Result.Arn) == "" {
		return nil, errors.New("sts response missing Arn")
	}
	canonARN, acct := CanonicalIAMRoleARN(parsed.Result.Arn)
	rawClaims := map[string]interface{}{
		"sub":      canonARN,
		"iss":      cfg.IssuerURL,
		"aud":      cfg.Audience,
		"arn":      parsed.Result.Arn,
		"role_arn": canonARN,
		"account":  acct,
		"user_id":  parsed.Result.UserID,
	}
	claims := &OIDCClaims{
		Subject:   canonARN,
		Issuer:    cfg.IssuerURL,
		Audience:  []string{cfg.Audience},
		Expiry:    time.Now().Add(15 * time.Minute).Unix(),
		IssuedAt:  time.Now().Unix(),
		Raw:       rawClaims,
		Provider:  OIDCProviderAWS,
		IssuerCfg: cfg,
	}
	if err := validateAWSIAMTrustPolicy(cfg, claims); err != nil {
		return nil, err
	}
	return claims, nil
}

func (m *OIDCManager) findAWSEndpointIssuer(u *url.URL) (OIDCIssuerConfig, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, c := range m.config.Issuers {
		if c.Provider != OIDCProviderAWS {
			continue
		}
		if c.STSEndpoint != "" {
			if su, err := url.Parse(c.STSEndpoint); err == nil && strings.EqualFold(su.Host, u.Host) {
				return c, true
			}
		} else if awsSTSAllowedHostRe.MatchString(strings.ToLower(u.Hostname())) {
			return c, true
		}
	}
	return OIDCIssuerConfig{}, false
}

func validateSTSEndpoint(u *url.URL, cfg OIDCIssuerConfig) error {
	if cfg.STSEndpoint != "" {
		su, err := url.Parse(cfg.STSEndpoint)
		if err != nil {
			return fmt.Errorf("invalid configured sts_endpoint: %w", err)
		}
		if !strings.EqualFold(su.Scheme, u.Scheme) || !strings.EqualFold(su.Host, u.Host) {
			return errors.New("sts URL does not match configured sts_endpoint")
		}
		return nil
	}
	if u.Scheme != "https" || !awsSTSAllowedHostRe.MatchString(strings.ToLower(u.Hostname())) {
		return fmt.Errorf("disallowed sts host %q", u.Hostname())
	}
	return nil
}
