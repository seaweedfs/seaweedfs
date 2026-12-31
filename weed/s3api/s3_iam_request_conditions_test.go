package s3api

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSTSSessionPolicyEvaluatesRequestConditions(t *testing.T) {
	ctx := context.Background()
	iamManager := setupGroupsRolesIAMManager(t)
	s3iam := NewS3IAMIntegration(iamManager, "localhost:8888")

	require.NoError(t, iamManager.CreatePolicy(ctx, "", "RequestConditionPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{
			{
				Effect:   "Allow",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::cond-bucket/*", "arn:aws:s3:::kms-bucket/*", "arn:aws:s3:::tls-bucket/*", "arn:aws:s3:::copy-bucket/*", "arn:aws:s3:::copy-only-bucket/*", "arn:aws:s3:::copy-version-bucket/*", "arn:aws:s3:::lock-bucket/*"},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::copy-version-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringEquals": {"s3:x-amz-copy-source": "src/x?versionId=old"},
				},
			},
			{
				Effect:   "Allow",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::copy-other-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringNotEquals": {"s3:x-amz-copy-source": "src/secret"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::copy-only-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"Null": {"s3:x-amz-copy-source": "true"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::copy-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringNotLike": {"s3:x-amz-copy-source": []interface{}{"src/public/*", "/src/shared/*", "src/a%20b/*"}},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::lock-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"NumericGreaterThan": {"s3:object-lock-remaining-retention-days": "10"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::cond-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringEquals": {"s3:x-amz-object-lock-mode": []string{"GOVERNANCE", "COMPLIANCE"}},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::cond-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringEquals": {"s3:RequestObjectTag/classification": "secret"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::kms-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringNotEquals": {"s3:x-amz-server-side-encryption": "aws:kms"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::tls-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"Bool": {"aws:SecureTransport": "false"},
				},
			},
			{
				Effect:   "Deny",
				Action:   []string{"s3:PutObject"},
				Resource: []string{"arn:aws:s3:::cond-bucket/*"},
				Condition: map[string]map[string]interface{}{
					"StringEquals": {"s3:authType": "REST-QUERY-STRING"},
				},
			},
		},
	}))
	require.NoError(t, iamManager.CreateRole(ctx, "", "RequestConditionRole", &integration.RoleDefinition{
		RoleName: "RequestConditionRole",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": "test-oidc"},
				Action:    []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		},
		AttachedPolicies: []string{"RequestConditionPolicy"},
	}))
	response, err := iamManager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/RequestConditionRole",
		WebIdentityToken: groupsRolesJWT(t, "condition-user", nil, nil),
		RoleSessionName:  "condition-session",
	})
	require.NoError(t, err)
	identity, errCode := authenticateSessionToken(t, s3iam, response.Credentials.SessionToken)
	require.Equal(t, s3err.ErrNone, errCode)

	// "kms" is an upload created with aws:kms, any other one without encryption
	s3iam.uploadConditions = func(_, _, uploadID string) map[string][]string {
		if uploadID == "kms" {
			return map[string][]string{"s3:x-amz-server-side-encryption": {"aws:kms"}}
		}
		return nil
	}

	retainFor := func(days int) map[string]string {
		until := time.Now().Add(time.Duration(days) * 24 * time.Hour)
		return map[string]string{"X-Amz-Object-Lock-Mode": "GOVERNANCE", "X-Amz-Object-Lock-Retain-Until-Date": until.Format(time.RFC3339)}
	}

	tests := []struct {
		name    string
		method  string
		bucket  string
		query   string
		headers map[string]string
		secure  bool
		want    s3err.ErrorCode
	}{
		{name: "plain write", bucket: "cond-bucket", want: s3err.ErrNone},
		{name: "object lock mode", bucket: "cond-bucket", headers: map[string]string{"X-Amz-Object-Lock-Mode": "GOVERNANCE"}, want: s3err.ErrAccessDenied},
		{name: "copy", bucket: "copy-bucket", headers: map[string]string{"X-Amz-Copy-Source": "/src/%70ublic/x"}, want: s3err.ErrNone},
		{name: "copy, slash in the policy", bucket: "copy-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/shared/x"}, want: s3err.ErrNone},
		{name: "copy, encoded in the policy", bucket: "copy-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/a%20b/x"}, want: s3err.ErrNone},
		{name: "copy where nothing else is allowed", bucket: "copy-only-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/x"}, want: s3err.ErrNone},
		{name: "upload where only copies are allowed", bucket: "copy-only-bucket", want: s3err.ErrAccessDenied},
		{name: "copy from elsewhere", bucket: "copy-bucket", headers: map[string]string{"X-Amz-Copy-Source": "/src/secret/x"}, want: s3err.ErrAccessDenied},
		{name: "copy of a denied version", bucket: "copy-version-bucket", headers: map[string]string{"X-Amz-Copy-Source": "/src/%78?versionId=old"}, want: s3err.ErrAccessDenied},
		{name: "copy of another version", bucket: "copy-version-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/x?versionId=new"}, want: s3err.ErrNone},
		{name: "copy of an object with a denied version", bucket: "copy-version-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/x"}, want: s3err.ErrNone},
		{name: "copy of a version of an object that is not allowed", bucket: "copy-other-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/secret?versionId=null"}, want: s3err.ErrAccessDenied},
		{name: "copy of a version of another object", bucket: "copy-other-bucket", headers: map[string]string{"X-Amz-Copy-Source": "src/x?versionId=null"}, want: s3err.ErrNone},
		{name: "retention of 10 days", bucket: "lock-bucket", headers: retainFor(10), want: s3err.ErrNone},
		{name: "retention of 100 days", bucket: "lock-bucket", headers: retainFor(100), want: s3err.ErrAccessDenied},
		{name: "presigned v4", bucket: "cond-bucket", query: "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key%2F20261119%2Fus-east-1%2Fs3%2Faws4_request", want: s3err.ErrAccessDenied},
		{name: "presigned v2", bucket: "cond-bucket", query: "?AWSAccessKeyId=key&Expires=1&Signature=sig", want: s3err.ErrAccessDenied},
		{name: "request object tag", bucket: "cond-bucket", headers: map[string]string{"X-Amz-Tagging": "classification=secret"}, want: s3err.ErrAccessDenied},
		{name: "other request object tag", bucket: "cond-bucket", headers: map[string]string{"X-Amz-Tagging": "classification=public"}, want: s3err.ErrNone},
		{name: "kms encryption", bucket: "kms-bucket", headers: map[string]string{"X-Amz-Server-Side-Encryption": "aws:kms"}, want: s3err.ErrNone},
		{name: "kms encryption any case", bucket: "kms-bucket", headers: map[string]string{"X-Amz-Server-Side-Encryption": "AWS:KMS"}, want: s3err.ErrNone},
		{name: "other encryption", bucket: "kms-bucket", headers: map[string]string{"X-Amz-Server-Side-Encryption": "AES256"}, want: s3err.ErrAccessDenied},
		{name: "no encryption", bucket: "kms-bucket", want: s3err.ErrAccessDenied},
		{name: "insecure transport", bucket: "tls-bucket", want: s3err.ErrAccessDenied},
		{name: "secure transport", bucket: "tls-bucket", secure: true, want: s3err.ErrNone},
		{name: "part of an encrypted upload", bucket: "kms-bucket", query: "?partNumber=1&uploadId=kms", want: s3err.ErrNone},
		{name: "completion of an encrypted upload", method: http.MethodPost, bucket: "kms-bucket", query: "?uploadId=kms", want: s3err.ErrNone},
		{name: "part of a plain upload", bucket: "kms-bucket", query: "?partNumber=1&uploadId=plain", want: s3err.ErrAccessDenied},
		{name: "completion of a plain upload", method: http.MethodPost, bucket: "kms-bucket", query: "?uploadId=plain", want: s3err.ErrAccessDenied},
		{name: "upload id on a plain put", bucket: "kms-bucket", query: "?uploadId=kms", want: s3err.ErrAccessDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			method := tt.method
			if method == "" {
				method = http.MethodPut
			}
			req := httptest.NewRequest(method, "/"+tt.bucket+"/file.txt"+tt.query, http.NoBody)
			req = mux.SetURLVars(req, map[string]string{"bucket": tt.bucket, "object": "file.txt"})
			if tt.query == "" {
				req.Header.Set("Authorization", "Bearer "+identity.SessionToken)
			}
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			if tt.secure {
				req.TLS = &tls.ConnectionState{}
			}
			assert.Equal(t, tt.want, s3iam.AuthorizeAction(ctx, identity, s3_constants.ACTION_WRITE, tt.bucket, "file.txt", req))
		})
	}
}

// A claim named like a request condition key does not stand in for it when the
// request leaves it out; principal tags from the session still apply.
func TestSTSSessionClaimsDoNotFillRequestConditionKeys(t *testing.T) {
	ctx := context.Background()
	iamManager := setupGroupsRolesIAMManager(t)
	s3iam := NewS3IAMIntegration(iamManager, "localhost:8888")

	allowIf := func(bucket, op, key, value string) policy.Statement {
		return policy.Statement{
			Effect:    "Allow",
			Action:    []string{"s3:PutObject"},
			Resource:  []string{"arn:aws:s3:::" + bucket + "/*"},
			Condition: map[string]map[string]interface{}{op: {key: value}},
		}
	}
	require.NoError(t, iamManager.CreatePolicy(ctx, "", "ClaimConditionPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{
			{Effect: "Allow", Action: []string{"s3:PutObject"}, Resource: []string{"arn:aws:s3:::kms-bucket/*"}},
			{
				Effect:    "Deny",
				Action:    []string{"s3:PutObject"},
				Resource:  []string{"arn:aws:s3:::kms-bucket/*"},
				Condition: map[string]map[string]interface{}{"StringNotEquals": {"s3:x-amz-server-side-encryption": "aws:kms"}},
			},
			allowIf("tag-bucket", "StringEquals", "s3:RequestObjectTag/team", "data"),
			allowIf("agent-bucket", "StringEquals", "aws:UserAgent", "trusted-agent"),
			allowIf("rtag-bucket", "StringEquals", "aws:RequestTag/team", "data"),
			allowIf("ptag-bucket", "StringEquals", "aws:PrincipalTag/dept", "eng"),
		},
	}))
	require.NoError(t, iamManager.CreateRole(ctx, "", "ClaimConditionRole", &integration.RoleDefinition{
		RoleName: "ClaimConditionRole",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": "test-oidc"},
				Action:    []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		},
		AttachedPolicies: []string{"ClaimConditionPolicy"},
	}))
	response, err := iamManager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/ClaimConditionRole",
		WebIdentityToken: groupsRolesJWT(t, "claim-user", nil, nil),
		RoleSessionName:  "claim-session",
	})
	require.NoError(t, err)
	identity, errCode := authenticateSessionToken(t, s3iam, response.Credentials.SessionToken)
	require.Equal(t, s3err.ErrNone, errCode)
	claims := map[string]interface{}{
		"s3:x-amz-server-side-encryption": "aws:kms",
		"s3:RequestObjectTag/team":        "data",
		"aws:UserAgent":                   "trusted-agent",
		"aws:RequestTag/team":             "data",
		"aws:PrincipalTag/dept":           "eng",
	}
	for k, v := range identity.Claims {
		claims[k] = v
	}
	identity.Claims = claims

	tests := []struct {
		name    string
		bucket  string
		headers map[string]string
		want    s3err.ErrorCode
	}{
		{name: "no encryption", bucket: "kms-bucket", want: s3err.ErrAccessDenied},
		{name: "kms encryption", bucket: "kms-bucket", headers: map[string]string{"X-Amz-Server-Side-Encryption": "aws:kms"}, want: s3err.ErrNone},
		{name: "no request object tag", bucket: "tag-bucket", want: s3err.ErrAccessDenied},
		{name: "request object tag", bucket: "tag-bucket", headers: map[string]string{"X-Amz-Tagging": "team=data"}, want: s3err.ErrNone},
		{name: "no user agent", bucket: "agent-bucket", want: s3err.ErrAccessDenied},
		{name: "user agent", bucket: "agent-bucket", headers: map[string]string{"User-Agent": "trusted-agent"}, want: s3err.ErrNone},
		{name: "no request tag", bucket: "rtag-bucket", want: s3err.ErrAccessDenied},
		{name: "principal tag", bucket: "ptag-bucket", want: s3err.ErrNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/"+tt.bucket+"/file.txt", http.NoBody)
			req.Header.Set("Authorization", "Bearer "+identity.SessionToken)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			assert.Equal(t, tt.want, s3iam.AuthorizeAction(ctx, identity, s3_constants.ACTION_WRITE, tt.bucket, "file.txt", req))
		})
	}
}
