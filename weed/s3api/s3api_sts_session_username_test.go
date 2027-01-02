package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

const sessionUserAccessKey, sessionUserSecretKey = "AKIABOB000000000000", "bobSecret123"

func newSharedRoleIAM(t *testing.T) (*integration.IAMManager, *IdentityAccessManagement) {
	t.Helper()
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreateRole(context.Background(), "", "SharedRole", &integration.RoleDefinition{
		RoleName: "SharedRole",
		TrustPolicy: &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
		},
	}))
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "bob",
			Credentials: []*iam_pb.Credential{{AccessKey: sessionUserAccessKey, SecretKey: sessionUserSecretKey}},
			Actions:     []string{"Read:home"},
		}},
	}))
	return manager, iam
}

func assumeSharedRole(t *testing.T, manager *integration.IAMManager, iam *IdentityAccessManagement, accessKey, secretKey, sessionToken, sessionName string) AssumeRoleResult {
	t.Helper()
	rec := postAssumeSharedRole(t, manager, iam, accessKey, secretKey, sessionToken, sessionName, "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp AssumeRoleResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	return resp.Result
}

func postAssumeSharedRole(t *testing.T, manager *integration.IAMManager, iam *IdentityAccessManagement, accessKey, secretKey, sessionToken, sessionName, sessionPolicy string) *httptest.ResponseRecorder {
	t.Helper()
	form := url.Values{
		"Action":          {"AssumeRole"},
		"Version":         {"2011-06-15"},
		"RoleArn":         {"arn:aws:iam::" + defaultAccountID + ":role/SharedRole"},
		"RoleSessionName": {sessionName},
	}
	if sessionPolicy != "" {
		form.Set("Policy", sessionPolicy)
	}
	body := form.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", sessionToken)
	}
	require.NoError(t, signRequestV4(req, accessKey, secretKey))

	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
	return rec
}

// A role session's ARN ends in the session name its caller chose, so a caller
// that names its session after another user must not get that user's
// ${aws:username}.
func TestAssumeRole_SessionNameIsNotTheUsername(t *testing.T) {
	ctx := context.Background()
	manager, iam := newSharedRoleIAM(t)
	iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("home", `{"Version":"2012-10-17","Statement":[
	  {"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::home/${aws:username}/*"},
	  {"Effect":"Deny","Principal":"*","Action":"s3:GetObject","NotResource":"arn:aws:s3:::home/${aws:username}/*"}]}`))

	result := assumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "alice")
	creds := result.Credentials
	assert.Equal(t, "arn:aws:sts::"+defaultAccountID+":assumed-role/SharedRole/alice", result.AssumedRoleUser.Arn)

	session, err := manager.GetSTSService().ValidateSessionToken(ctx, creds.SessionToken)
	require.NoError(t, err)
	assert.Equal(t, "bob", session.ExternalUserId, "the session records its caller")

	get := func(key string) s3err.ErrorCode {
		t.Helper()
		r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/home/"+key, 0, nil)
		require.NoError(t, err)
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
		r = mux.SetURLVars(r, map[string]string{"bucket": "home", "object": key})
		_, errCode := iam.authRequest(r, s3_constants.ACTION_READ)
		return errCode
	}
	assert.Equal(t, s3err.ErrAccessDenied, get("alice/notes.txt"), "the session name must not select another user's folder")
	assert.Equal(t, s3err.ErrNone, get("bob/notes.txt"), "the caller keeps its own folder")
}

// A role session that assumes a role passes on its own user, not its session
// ID or the name it picks for the new session.
func TestAssumeRole_ChainedSessionKeepsTheUser(t *testing.T) {
	manager, iam := newSharedRoleIAM(t)
	first := assumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "bob").Credentials
	chained := assumeSharedRole(t, manager, iam, first.AccessKeyId, first.SecretAccessKey, first.SessionToken, "alice").Credentials

	session, err := manager.GetSTSService().ValidateSessionToken(context.Background(), chained.SessionToken)
	require.NoError(t, err)
	assert.Equal(t, "bob", session.ExternalUserId)
}

// A role session whose inline policy does not allow sts:AssumeRole on a role
// cannot chain into that role and shed the policy.
func TestAssumeRole_ChainedSessionIsBoundedBySessionPolicy(t *testing.T) {
	manager, iam := newSharedRoleIAM(t)
	sharedRole := "arn:aws:iam::" + defaultAccountID + ":role/SharedRole"
	chain := func(sessionPolicy string) int {
		t.Helper()
		rec := postAssumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "scoped", sessionPolicy)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		first := resp.Result.Credentials
		return postAssumeSharedRole(t, manager, iam, first.AccessKeyId, first.SecretAccessKey, first.SessionToken, "chained", "").Code
	}

	assert.Equal(t, http.StatusForbidden, chain(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`))
	assert.Equal(t, http.StatusForbidden, chain(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:iam::`+defaultAccountID+`:role/OtherRole"}]}`))
	assert.Equal(t, http.StatusOK, chain(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"`+sharedRole+`"}]}`))
}

// A bucket policy granting a role's sessions does not lift the inline policy a
// session was issued with.
func TestAssumeRole_SessionPolicyBoundsBucketPolicyAllow(t *testing.T) {
	manager, iam := newSharedRoleIAM(t)
	iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("home", `{"Version":"2012-10-17","Statement":[
	  {"Effect":"Allow","Principal":{"AWS":"arn:aws:sts::`+defaultAccountID+`:assumed-role/SharedRole/*"},"Action":["s3:GetObject","s3:PutObject"],"Resource":"arn:aws:s3:::home/*"},
	  {"Effect":"Allow","Principal":{"AWS":"arn:aws:sts::`+defaultAccountID+`:assumed-role/SharedRole/*"},"Action":"s3:ListBucket","Resource":"arn:aws:s3:::home"}]}`))

	assume := func(sessionPolicy string) STSCredentials {
		t.Helper()
		rec := postAssumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "scoped", sessionPolicy)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		return resp.Result.Credentials
	}
	send := func(creds STSCredentials, method, target string, vars map[string]string, action Action) s3err.ErrorCode {
		t.Helper()
		r, err := newTestRequest(method, "http://s3.seaweedfs.test/home"+target, 0, nil)
		require.NoError(t, err)
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
		r = mux.SetURLVars(r, vars)
		_, errCode := iam.authRequest(r, action)
		return errCode
	}
	do := func(creds STSCredentials, method string, action Action, key string) s3err.ErrorCode {
		t.Helper()
		return send(creds, method, "/"+key, map[string]string{"bucket": "home", "object": key}, action)
	}
	list := func(creds STSCredentials, prefix string) s3err.ErrorCode {
		t.Helper()
		return send(creds, http.MethodGet, "?prefix="+prefix, map[string]string{"bucket": "home"}, s3_constants.ACTION_LIST)
	}

	scoped := assume(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::home/tenant-a/*"},
	  {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::home","Condition":{"StringLike":{"s3:prefix":["","tenant-a/*"]}}}]}`)
	assert.Equal(t, s3err.ErrNone, do(scoped, http.MethodGet, s3_constants.ACTION_READ, "tenant-a/notes.txt"))
	assert.Equal(t, s3err.ErrAccessDenied, do(scoped, http.MethodGet, s3_constants.ACTION_READ, "tenant-b/notes.txt"), "read outside the session policy")
	assert.Equal(t, s3err.ErrAccessDenied, do(scoped, http.MethodPut, s3_constants.ACTION_WRITE, "tenant-a/new.txt"), "write the session policy does not allow")
	assert.Equal(t, s3err.ErrNone, list(scoped, "tenant-a/"), "listing the prefix the session policy allows")
	assert.Equal(t, s3err.ErrAccessDenied, list(scoped, "tenant-b/"), "listing outside the session policy")
	assert.Equal(t, s3err.ErrNone, list(scoped, ""), "an empty prefix is the s3:prefix \"\"")
	assert.Equal(t, s3err.ErrNone, send(scoped, http.MethodGet, "", map[string]string{"bucket": "home"}, s3_constants.ACTION_LIST), "an omitted prefix is the s3:prefix \"\"")

	unrestricted := assume("")
	assert.Equal(t, s3err.ErrNone, do(unrestricted, http.MethodGet, s3_constants.ACTION_READ, "tenant-b/notes.txt"), "a session without a session policy keeps the bucket policy grant")
}

// A session's attributes reach the explicit-deny check, so a condition on
// them applies there as it does on ordinary requests.
func TestExplicitDenyCheckSeesIdentityClaims(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreatePolicy(context.Background(), "", "DenyEngAssume", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:    "Deny",
			Action:    []string{"sts:AssumeRole"},
			Resource:  []string{"*"},
			Condition: map[string]map[string]interface{}{"StringEquals": {"aws:PrincipalTag/team": "eng"}},
		}},
	}))
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	roleArn := "arn:aws:iam::" + defaultAccountID + ":role/SharedRole"
	denied := func(team string) bool {
		identity := &Identity{Name: "alice", PolicyNames: []string{"DenyEngAssume"}, Claims: map[string]interface{}{"aws:PrincipalTag/team": team}}
		req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", nil)
		return iam.isActionExplicitlyDeniedByIAM(req, identity, "arn:aws:iam::"+defaultAccountID+":user/alice", "sts:AssumeRole", roleArn, false)
	}

	assert.True(t, denied("eng"))
	assert.False(t, denied("ops"))
}
