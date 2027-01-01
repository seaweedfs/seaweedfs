package s3api

import (
	"context"
	"encoding/xml"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// An admin that assumes a named role gets the role's permissions, not its own:
// the is_admin claim bypasses base policy evaluation, so carrying it into a
// role session would silently ignore the role's attached policies.
func TestAssumeRole_AdminCallerScopedToRolePolicies(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	manager.SetSessionRevocationStore(integration.NewMemorySessionRevocationStore())

	require.NoError(t, manager.CreatePolicy(ctx, "", "ReadOnlyPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:GetObject"},
			Resource: []string{"arn:aws:s3:::*/*"},
		}},
	}))
	require.NoError(t, manager.CreateRole(ctx, "", "ReadOnlyRole", &integration.RoleDefinition{
		RoleName: "ReadOnlyRole",
		TrustPolicy: &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
		},
		AttachedPolicies: []string{"ReadOnlyPolicy"},
	}))

	const accessKey, secretKey = "adminkey", "adminsecret"
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "admin",
			Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
			Actions:     []string{"Admin"},
		}},
	}))

	body := url.Values{
		"Action":          {"AssumeRole"},
		"Version":         {"2011-06-15"},
		"RoleArn":         {"arn:aws:iam::" + defaultAccountID + ":role/ReadOnlyRole"},
		"RoleSessionName": {"admin-session"},
	}.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	require.NoError(t, signRequestV4(req, accessKey, secretKey))

	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var resp AssumeRoleResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	sessionToken := resp.Result.Credentials.SessionToken
	require.NotEmpty(t, sessionToken)

	session, err := manager.GetSTSService().ValidateSessionToken(ctx, sessionToken)
	require.NoError(t, err)
	assert.NotContains(t, session.RequestContext, "is_admin", "a role session must not inherit the caller's admin standing")

	allowed := func(action, resource string) bool {
		t.Helper()
		ok, err := manager.IsActionAllowed(ctx, &integration.ActionRequest{
			Principal:      session.Principal,
			Action:         action,
			Resource:       resource,
			SessionToken:   sessionToken,
			RequestContext: session.RequestContext,
			PolicyNames:    session.Policies,
		})
		require.NoError(t, err)
		return ok
	}

	assert.True(t, allowed("s3:GetObject", "arn:aws:s3:::bucket/key"), "the role's own policy still applies")
	assert.False(t, allowed("s3:DeleteBucket", "arn:aws:s3:::bucket"), "the role's policy bounds the session")
}

// Assuming a session for oneself is the one path that keeps the caller's admin
// standing, and it has to name the caller even when the identity carries no
// principal ARN of its own — otherwise the session ARN has an empty role name.
func TestAssumeRole_SelfAssumptionWithoutPrincipalArn(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)

	const accessKey, secretKey = "adminkey", "adminsecret"
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "admin",
			Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
			Actions:     []string{"Admin"},
		}},
	}))
	for _, ident := range iam.identities {
		ident.PrincipalArn = ""
	}

	body := url.Values{
		"Action":          {"AssumeRole"},
		"Version":         {"2011-06-15"},
		"RoleSessionName": {"self-session"},
	}.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	require.NoError(t, signRequestV4(req, accessKey, secretKey))

	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var resp AssumeRoleResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, "arn:aws:sts::"+defaultAccountID+":assumed-role/user~admin/self-session", resp.Result.AssumedRoleUser.Arn)

	session, err := manager.GetSTSService().ValidateSessionToken(ctx, resp.Result.Credentials.SessionToken)
	require.NoError(t, err)
	assert.Equal(t, true, session.RequestContext["is_admin"], "a self-assumed session keeps the caller's admin standing")
}

// The session an administrator assumed for itself is held by a Deny in the
// administrator's attached policies, as the administrator is.
func TestAssumeRole_SelfAssumptionKeepsDenyOfAttachedPolicy(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "admin",
			Credentials: []*iam_pb.Credential{{AccessKey: "adminkey", SecretKey: "adminsecret"}},
			Actions:     []string{"Admin"},
			PolicyNames: []string{"DenyVault"},
		}},
	}))
	require.NoError(t, iam.PutPolicy("DenyVault", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":["arn:aws:s3:::vault","arn:aws:s3:::vault/*"]}]}`))

	body := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"self-session"}}.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	require.NoError(t, signRequestV4(req, "adminkey", "adminsecret"))
	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp AssumeRoleResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	creds := resp.Result.Credentials

	for bucket, want := range map[string]s3err.ErrorCode{"vault": s3err.ErrAccessDenied, "mine": s3err.ErrNone} {
		for method, action := range map[string]Action{
			http.MethodGet:    s3_constants.ACTION_READ,
			http.MethodPut:    s3_constants.ACTION_WRITE,
			http.MethodDelete: s3_constants.ACTION_WRITE,
		} {
			r := httptest.NewRequest(method, "/"+bucket+"/key", nil)
			r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
			session, _, errCode := iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyId)
			require.Equal(t, s3err.ErrNone, errCode)
			assert.Equal(t, want, iam.VerifyActionPermission(r, session, action, bucket, "key"), "%s in %s", method, bucket)
		}
	}
}

// The Admin action of a user whose inline policy has s3:* on every resource
// stands for that policy, so a session the user assumed for itself administers
// IAM only as far as the user's policies go.
func TestAssumeRole_SelfAssumptionKeepsScopeOfInlinePolicy(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name, document         string
		actions                []string
		createUser, deleteUser s3err.ErrorCode
	}{
		{"s3", dataPlanePolicy, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"s3 and iam", strings.ReplaceAll(dataPlanePolicy, `"s3:*"`, `["s3:*","iam:*"]`), nil, s3err.ErrNone, s3err.ErrNone},
		{"s3 and one iam action", strings.ReplaceAll(dataPlanePolicy, `"s3:*"`, `["s3:*","iam:CreateUser"]`), nil, s3err.ErrNone, s3err.ErrAccessDenied},
		{"own Admin action", "", []string{"Admin"}, s3err.ErrNone, s3err.ErrNone},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager := newTestSTSIntegrationManager(t)
			iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{
				Name:        "dev",
				Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
				Actions:     tt.actions,
			}, {Name: "victim"}}).iam
			iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
			if tt.document != "" {
				_, iamErr := NewEmbeddedIamApi(iam.credentialManager, iam, false).ExecuteAction(ctx, url.Values{
					"Action": {"PutUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p"}, "PolicyDocument": {tt.document},
				}, false, "")
				require.Nil(t, iamErr)
			}

			body := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"self-session"}}.Encode()
			req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			require.NoError(t, signRequestV4(req, "devkey", "devsecret"))
			rec := httptest.NewRecorder()
			NewSTSHandlers(manager.GetSTSService(), iam).handleAssumeRole(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var resp AssumeRoleResponse
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			creds := resp.Result.Credentials

			withSession := func(r *http.Request) *http.Request {
				r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
				return r
			}
			session, _, errCode := iam.validateSTSSessionToken(withSession(iamPostRequest("")), creds.SessionToken, creds.AccessKeyId)
			require.Equal(t, s3err.ErrNone, errCode)
			put := withSession(httptest.NewRequest(http.MethodPut, "/bucket/key", nil))
			assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(put, session, s3_constants.ACTION_WRITE, "bucket", "key"), "s3")
			assert.Equal(t, tt.createUser, iam.AuthorizeIamAction(withSession(iamPostRequest("")), session, "CreateUser", "new"), "CreateUser")
			assert.Equal(t, tt.deleteUser, iam.AuthorizeIamAction(withSession(iamPostRequest("")), session, "DeleteUser", "victim"), "DeleteUser")

			// The session follows what becomes of the user.
			createUser := func() s3err.ErrorCode {
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
				return iam.AuthorizeIamAction(withSession(iamPostRequest("")), session, "CreateUser", "new")
			}
			if tt.document != "" {
				_, iamErr := NewEmbeddedIamApi(iam.credentialManager, iam, false).ExecuteAction(ctx, url.Values{
					"Action": {"PutUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p"}, "PolicyDocument": {strings.ReplaceAll(dataPlanePolicy, "s3:*", "s3:GetObject")},
				}, false, "")
				require.Nil(t, iamErr)
				assert.Equal(t, s3err.ErrAccessDenied, createUser(), "narrower policy")
				_, iamErr = NewEmbeddedIamApi(iam.credentialManager, iam, false).ExecuteAction(ctx, url.Values{
					"Action": {"DeleteUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p"},
				}, false, "")
				require.Nil(t, iamErr)
				assert.Equal(t, s3err.ErrAccessDenied, createUser(), "no policy")
			}
			dev, err := iam.credentialManager.GetUser(ctx, "dev")
			require.NoError(t, err)
			dev.Disabled = true
			require.NoError(t, iam.credentialManager.UpdateUser(ctx, "dev", dev))
			assert.Equal(t, s3err.ErrAccessDenied, createUser(), "disabled user")
			require.NoError(t, iam.credentialManager.DeleteUser(ctx, "dev"))
			assert.Equal(t, s3err.ErrAccessDenied, createUser(), "no user")
			require.NoError(t, iam.credentialManager.CreateUser(ctx, &iam_pb.Identity{Name: "dev"}))
			assert.Equal(t, s3err.ErrAccessDenied, createUser(), "another user of that name")
		})
	}
}

// Without a RoleArn the session is the user's: it has the user's policies and
// nothing of a role that happens to have the user's name.
func TestAssumeRole_SelfAssumptionHasTheUsersPolicies(t *testing.T) {
	ctx := context.Background()
	readAndAssume := &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:GetObject", "sts:AssumeRole"}, Resource: []string{"*"}}},
	}
	const assumeOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*"}]}`
	for _, tt := range []struct {
		name     string
		identity *iam_pb.Identity
		groups   []*iam_pb.Group
		put      s3err.ErrorCode
	}{
		{"attached policy", &iam_pb.Identity{PolicyNames: []string{"ReadAndAssume"}}, nil, s3err.ErrAccessDenied},
		{"policy of a group", &iam_pb.Identity{}, []*iam_pb.Group{{Name: "readers", Members: []string{"dev"}, PolicyNames: []string{"ReadAndAssume"}}}, s3err.ErrAccessDenied},
		{"admin", &iam_pb.Identity{Actions: []string{"Admin"}}, nil, s3err.ErrNone},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager := newTestSTSIntegrationManager(t)
			require.NoError(t, manager.CreatePolicy(ctx, "", "ReadAndAssume", readAndAssume))
			require.NoError(t, manager.CreatePolicy(ctx, "", "AllOfS3", &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:*", "sts:AssumeRole"}, Resource: []string{"*"}}},
			}))
			for role, trusted := range map[string]string{"dev": "other", "writer": "dev"} {
				require.NoError(t, manager.CreateRole(ctx, "", role, &integration.RoleDefinition{
					RoleName: role,
					TrustPolicy: &policy.PolicyDocument{
						Version:   "2012-10-17",
						Statement: []policy.Statement{{Effect: "Allow", Principal: "arn:aws:iam::" + defaultAccountID + ":user/" + trusted, Action: []string{"sts:AssumeRole"}}},
					},
					AttachedPolicies: []string{"AllOfS3"},
				}))
			}
			iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
			tt.identity.Name = "dev"
			tt.identity.Credentials = []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{tt.identity}, Groups: tt.groups}))

			assume := func(caller STSCredentials, params url.Values) (creds STSCredentials, status int) {
				form := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"a-session"}}
				maps.Copy(form, params)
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
				}
				return resp.Result.Credentials, rec.Code
			}
			access := func(creds STSCredentials, method string, action Action) s3err.ErrorCode {
				r := httptest.NewRequest(method, "/bucket/key", nil)
				r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
				session, _, errCode := iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyId)
				require.Equal(t, s3err.ErrNone, errCode)
				return iam.VerifyActionPermission(r, session, action, "bucket", "key")
			}
			user := STSCredentials{AccessKeyId: "devkey", SecretAccessKey: "devsecret"}

			session, status := assume(user, nil)
			require.Equal(t, http.StatusOK, status)
			assert.Equal(t, s3err.ErrNone, access(session, http.MethodGet, s3_constants.ACTION_READ), "GET")
			assert.Equal(t, tt.put, access(session, http.MethodPut, s3_constants.ACTION_WRITE), "PUT")

			// A session that is restricted by its own policy does not get rid of
			// the restriction by assuming another one.
			session, status = assume(user, url.Values{"Policy": {assumeOnly}})
			require.Equal(t, http.StatusOK, status)
			assert.Equal(t, s3err.ErrAccessDenied, access(session, http.MethodGet, s3_constants.ACTION_READ), "GET of a restricted session")
			_, status = assume(session, nil)
			assert.Equal(t, http.StatusForbidden, status, "session of a session")

			// The session of a role still can.
			session, status = assume(user, url.Values{"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/writer"}})
			require.Equal(t, http.StatusOK, status)
			session, status = assume(session, nil)
			require.Equal(t, http.StatusOK, status)
			assert.Equal(t, s3err.ErrNone, access(session, http.MethodPut, s3_constants.ACTION_WRITE), "PUT of a role's session")

			// It keeps the policy that restricts it.
			session, status = assume(user, url.Values{"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/writer"}, "Policy": {assumeOnly}})
			require.Equal(t, http.StatusOK, status)
			session, status = assume(session, nil)
			require.Equal(t, http.StatusOK, status)
			assert.Equal(t, s3err.ErrAccessDenied, access(session, http.MethodPut, s3_constants.ACTION_WRITE), "PUT of a restricted role's session")
			_, status = assume(session, url.Values{"Policy": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`}})
			assert.Equal(t, http.StatusForbidden, status, "restricted role's session with another policy")
		})
	}
}
