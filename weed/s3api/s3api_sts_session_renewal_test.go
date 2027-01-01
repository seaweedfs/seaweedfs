package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// newRenewalSTS has the roles App and sts-claim-based, both with a policy that
// allows everything except reads by contractors.
func newRenewalSTS(t *testing.T) (*integration.IAMManager, *IdentityAccessManagement) {
	t.Helper()
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreatePolicy(ctx, "", "NotForContractors", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{
			{Effect: "Allow", Action: []string{"*"}, Resource: []string{"*"}},
			{Effect: "Deny", Action: []string{"s3:GetObject"}, Resource: []string{"*"},
				Condition: map[string]map[string]interface{}{"StringEquals": {"jwt:dept": "contractor"}}},
		},
	}))
	require.NoError(t, manager.CreatePolicy(ctx, "", "AssumeOnly", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}}},
	}))
	for _, name := range []string{"App", "sts-claim-based"} {
		require.NoError(t, manager.CreateRole(ctx, "", name, &integration.RoleDefinition{
			RoleName: name,
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
			AttachedPolicies: []string{"NotForContractors"},
		}))
	}
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{
		Name:        "dev",
		Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
	}}}))
	return manager, iam
}

// signSession signs a session of roleArn with the claims that the options add.
func signSession(t *testing.T, service *sts.STSService, roleArn, principalRole string, options func(*sts.STSSessionClaims)) STSCredentials {
	t.Helper()
	sessionId, err := sts.GenerateSessionId()
	require.NoError(t, err)
	expiration := time.Now().Add(time.Hour)
	principal := "arn:aws:sts::" + defaultAccountID + ":assumed-role/" + principalRole + "/first"
	claims := sts.NewSTSSessionClaims(sessionId, service.Config.Issuer, expiration).
		WithSessionName("first").
		WithRoleInfo(roleArn, principal, principal)
	options(claims)
	token, err := service.GetTokenGenerator().GenerateJWTWithClaims(claims)
	require.NoError(t, err)
	creds, err := service.GetCredentialGenerator().GenerateTemporaryCredentials(sessionId, expiration)
	require.NoError(t, err)
	return STSCredentials{AccessKeyId: creds.AccessKeyId, SecretAccessKey: creds.SecretAccessKey, SessionToken: token}
}

func renewTestSession(t *testing.T, h *STSHandlers, caller STSCredentials) (STSCredentials, *httptest.ResponseRecorder) {
	t.Helper()
	body := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"next"}}.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Amz-Security-Token", caller.SessionToken)
	require.NoError(t, signRequestV4(req, caller.AccessKeyId, caller.SecretAccessKey))
	rec := httptest.NewRecorder()
	h.HandleSTSRequest(rec, req)
	var resp AssumeRoleResponse
	if rec.Code == http.StatusOK {
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	}
	return resp.Result.Credentials, rec
}

// A renewed session is still the one of the user that the identity provider
// authenticated, so conditions on the claims of that user hold for it.
func TestRenewedSessionKeepsItsClaims(t *testing.T) {
	ctx := context.Background()
	manager, iam := newRenewalSTS(t)
	h := NewSTSHandlers(manager.GetSTSService(), iam)
	role, err := manager.GetRole(ctx, "App")
	require.NoError(t, err)
	requestContext := map[string]interface{}{"dept": "contractor", "sub": "alice", "groups": []interface{}{"a", "b"}}
	parentUser := sts.ComputeParentUser("alice", "https://idp.test")
	session := signSession(t, manager.GetSTSService(), "arn:aws:iam::"+defaultAccountID+":role/App", "App", func(claims *sts.STSSessionClaims) {
		claims.WithRoleId(role.RoleId).WithIdentityProvider("idp", "alice", "https://idp.test").
			WithParentUser(parentUser).WithRequestContext(requestContext)
	})

	access := func(creds STSCredentials, method string, action Action) s3err.ErrorCode {
		r := httptest.NewRequest(method, "/bucket/key", nil)
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		identity, _, errCode := iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyId)
		require.Equal(t, s3err.ErrNone, errCode)
		return iam.VerifyActionPermission(r, identity, action, "bucket", "key")
	}
	for _, name := range []string{"first", "renewed", "renewed again"} {
		assert.Equal(t, s3err.ErrNone, access(session, http.MethodPut, s3_constants.ACTION_WRITE), "%s: PUT", name)
		assert.Equal(t, s3err.ErrAccessDenied, access(session, http.MethodGet, s3_constants.ACTION_READ), "%s: GET", name)

		info, err := manager.GetSTSService().ValidateSessionToken(ctx, session.SessionToken)
		require.NoError(t, err)
		assert.Equal(t, requestContext, info.RequestContext["req_ctx"], name)
		assert.Equal(t, role.RoleId, info.RoleId, name)
		assert.Equal(t, parentUser, info.ParentUser, name)
		assert.Equal(t, []string{"idp", "alice", "https://idp.test"}, []string{info.IdentityProvider, info.ExternalUserId, info.ProviderIssuer}, name)

		var rec *httptest.ResponseRecorder
		session, rec = renewTestSession(t, h, session)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
}

// A session that ends with an access key does so after it was renewed, too.
func TestRenewedSessionKeepsItsAccessKey(t *testing.T) {
	manager, iam := newRenewalSTS(t)
	h := NewSTSHandlers(manager.GetSTSService(), iam)
	session := signSession(t, manager.GetSTSService(), "arn:aws:iam::"+defaultAccountID+":role/App", "App", func(claims *sts.STSSessionClaims) {
		claims.WithIdentityProvider(icebergVendedCredentialsProvider, "dev", "").
			WithSourceAccessKeyId("devkey").WithBoundAccessKey("devkey", "")
	})
	session, rec := renewTestSession(t, h, session)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	use := func() s3err.ErrorCode {
		_, _, errCode := iam.validateSTSSessionToken(httptest.NewRequest(http.MethodGet, "/bucket/key", nil), session.SessionToken, session.AccessKeyId)
		return errCode
	}
	assert.Equal(t, s3err.ErrNone, use())
	iam.RemoveIdentity("dev")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(), "user deleted")
}

// Only the session of a role can be renewed.
func TestSessionWithoutRoleIsNotRenewed(t *testing.T) {
	manager, iam := newRenewalSTS(t)
	h := NewSTSHandlers(manager.GetSTSService(), iam)
	assumeOnly := func(claims *sts.STSSessionClaims) { claims.WithPolicies([]string{"AssumeOnly"}) }

	for name, session := range map[string]STSCredentials{
		"policies of an identity provider": signSession(t, manager.GetSTSService(), sts.ClaimBasedPolicyRoleArn, "sts-claim-based", assumeOnly),
		"ARN of a session":                 signSession(t, manager.GetSTSService(), "arn:aws:sts::"+defaultAccountID+":assumed-role/App/zero", "App", assumeOnly),
		"ARN of a user":                    signSession(t, manager.GetSTSService(), "arn:aws:iam::"+defaultAccountID+":user/App", "App", assumeOnly),
	} {
		_, rec := renewTestSession(t, h, session)
		assert.Equal(t, http.StatusForbidden, rec.Code, "%s: %s", name, rec.Body.String())
	}

	// Nor one whose restrictions cannot be read, as when it just expired.
	unreadable := sts.NewSTSService()
	require.NoError(t, unreadable.Initialize(&sts.STSConfig{
		TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
		MaxSessionLength: sts.FlexibleDuration{Duration: time.Hour},
		Issuer:           "another-issuer",
		SigningKey:       []byte("another-signing-key-at-least-32-bytes-long"),
	}))
	session := signSession(t, manager.GetSTSService(), "arn:aws:iam::"+defaultAccountID+":role/App", "App", assumeOnly)
	_, rec := renewTestSession(t, NewSTSHandlers(unreadable, iam), session)
	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
}
