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

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A policy that names a role is for the sessions of the role, and one that names a user
// for the session that the user assumes for itself. There are a role and a user "app"
// here, a role with the name that claim-based
// sessions have in their ARN, and one that is stored with an ARN of another account.
func TestPoliciesAreForTheSessionsOfWhomTheyName(t *testing.T) {
	for _, roleArn := range []string{"arn:aws:iam:::role/app", "arn:aws:iam:::role/sts-claim-based", "arn:aws:iam::123456789012:role/app"} {
		t.Run(roleArn, func(t *testing.T) { testPoliciesAreForTheSessionsOfWhomTheyName(t, roleArn) })
	}
}

func testPoliciesAreForTheSessionsOfWhomTheyName(t *testing.T, appRole string) {
	roleName := utils.ExtractRoleNameFromArn(appRole)
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreatePolicy(ctx, "", "all", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{"s3:*", "sts:AssumeRole"}, Resource: []string{"*"},
	}}}))
	const appUser, devUser = "arn:aws:iam::" + defaultAccountID + ":user/app", "arn:aws:iam::" + defaultAccountID + ":user/dev"
	roleSession := "arn:aws:sts::" + defaultAccountID + ":assumed-role/" + roleName + "/session"
	for name, trusted := range map[string]string{roleName: devUser, "trusts-role": appRole, "trusts-user": appUser, "trusts-session": roleSession} {
		storedArn := ""
		if name == roleName {
			storedArn = appRole
		}
		require.NoError(t, manager.CreateRole(ctx, "", name, &integration.RoleDefinition{
			RoleArn:          storedArn,
			AttachedPolicies: []string{"all"},
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
				Effect: "Allow", Principal: map[string]interface{}{"AWS": trusted}, Action: []string{"sts:AssumeRole"},
			}}},
		}))
	}
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, ""), policyEngine: NewBucketPolicyEngine()}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "app", PolicyNames: []string{"all"}, Credentials: []*iam_pb.Credential{{AccessKey: "appkey", SecretKey: "appsecret"}}},
		{Name: "dev", PolicyNames: []string{"all"}, Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}}},
	}}))
	assume := func(caller STSCredentials, roleArn string) (int, STSCredentials) {
		form := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"session"}}
		if roleArn != "" {
			form.Set("RoleArn", roleArn)
		}
		body := form.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if caller.SessionToken != "" {
			req.Header.Set("X-Amz-Security-Token", caller.SessionToken)
		}
		require.NoError(t, signRequestV4(req, caller.AccessKeyId, caller.SecretAccessKey))
		rec := httptest.NewRecorder()
		NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
		var resp AssumeRoleResponse
		if rec.Code == http.StatusOK {
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			require.Regexp(t, `:assumed-role/(user~)?[a-z-]+/session$`, resp.Result.AssumedRoleUser.Arn)
		}
		return rec.Code, resp.Result.Credentials
	}
	session := func(caller STSCredentials, roleArn string) STSCredentials {
		t.Helper()
		code, creds := assume(caller, roleArn)
		require.Equal(t, http.StatusOK, code)
		return creds
	}
	app, dev := STSCredentials{AccessKeyId: "appkey", SecretAccessKey: "appsecret"}, STSCredentials{AccessKeyId: "devkey", SecretAccessKey: "devsecret"}
	ofUser, ofRole := session(app, ""), session(dev, appRole)
	callers := map[string]STSCredentials{
		"user app": app, "session of user app": ofUser,
		"user dev": dev, "session of role app": ofRole, "session that it assumed for itself": session(ofRole, ""),
	}
	get := func(caller STSCredentials) s3err.ErrorCode {
		r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/bucket/key", 0, nil)
		require.NoError(t, err)
		if caller.SessionToken != "" {
			r.Header.Set("X-Amz-Security-Token", caller.SessionToken)
		}
		require.NoError(t, signRequestV4(r, caller.AccessKeyId, caller.SecretAccessKey))
		_, errCode := iam.authRequest(mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": "key"}), s3_constants.ACTION_READ)
		return errCode
	}

	isRole := map[string]bool{"session of role app": true, "session that it assumed for itself": true}
	isUser := map[string]bool{"user app": true, "session of user app": true}
	for denied, owns := range map[string]map[string]bool{
		appRole:                          isRole,
		"arn:aws:iam:::role/" + roleName: isRole,
		"arn:aws:iam::" + defaultAccountID + ":role/" + roleName: isRole,
		roleSession: isRole,
		"arn:aws:sts::" + defaultAccountID + ":assumed-role/user~app/session": {"session of user app": true},
		appUser:                    isUser,
		"arn:aws:iam:::role/other": nil,
		"arn:aws:iam::999999999999:role/" + roleName: nil,
	} {
		require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bucket", `{"Version":"2012-10-17","Statement":[
		  {"Effect":"Deny","Principal":{"AWS":"`+denied+`"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`))
		for name, caller := range callers {
			want := s3err.ErrNone
			if owns[name] {
				want = s3err.ErrAccessDenied
			}
			assert.Equal(t, want, get(caller), "%s with a Deny for %s", name, denied)
		}
	}
	require.NoError(t, iam.policyEngine.engine.DeleteBucketPolicy("bucket"))

	for role, trusts := range map[string]map[string]bool{"arn:aws:iam:::role/trusts-role": isRole, "arn:aws:iam:::role/trusts-session": isRole, "arn:aws:iam:::role/trusts-user": isUser} {
		for name, caller := range callers {
			code, _ := assume(caller, role)
			assert.Equal(t, trusts[name], code == http.StatusOK, "%s assumes %s: %d", name, role, code)
		}
	}

	// The session that a role's session assumes for itself ends with the role, too.
	require.NoError(t, manager.DeleteRole(ctx, roleName))
	for name, caller := range callers {
		assert.Equal(t, isRole[name], get(caller) != s3err.ErrNone, "%s after the role is deleted", name)
	}
}

// Whose session it is comes from the session alone. An attribute that an identity
// provider put into the token does not count.
func TestSessionOwnersAreNotTakenFromTheToken(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreateRole(context.Background(), "", "testRole", &integration.RoleDefinition{}))
	stsService := manager.GetSTSService()
	config := stsService.Config
	iam := NewIdentityAccessManagementWithStore(&S3ApiServerOption{}, nil, "memory")
	iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
	const session = "arn:aws:sts::assumed-role/testRole/alice"
	token, err := sts.NewTokenGenerator(config.SigningKey, config.Issuer).GenerateJWTWithClaims(
		sts.NewSTSSessionClaims("owners", config.Issuer, time.Now().Add(time.Hour)).
			WithSessionName("alice").
			WithRoleInfo("arn:aws:iam::role/testRole", session, session).
			WithRequestContext(map[string]interface{}{s3_constants.SessionOwnersClaim: []string{"arn:aws:iam:::role/admin"}}))
	require.NoError(t, err)
	sessionInfo, err := stsService.ValidateSessionToken(context.Background(), token)
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/bucket/key", nil)
	require.NoError(t, err)
	identity, _, errCode := iam.validateSTSSessionToken(req, token, sessionInfo.Credentials.AccessKeyId)
	require.Equal(t, s3err.ErrNone, errCode)
	assert.Contains(t, identity.Claims[s3_constants.SessionOwnersClaim], "arn:aws:iam:::role/testRole")
	assert.NotContains(t, identity.Claims[s3_constants.SessionOwnersClaim], "arn:aws:iam:::role/admin")
}
