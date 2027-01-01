package s3api

import (
	"context"
	"encoding/json"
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
)

func stsStatus(t *testing.T, h *STSHandlers, caller STSCredentials, form url.Values) int {
	t.Helper()
	body := form.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if caller.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", caller.SessionToken)
	}
	require.NoError(t, signRequestV4(req, caller.AccessKeyId, caller.SecretAccessKey))
	rec := httptest.NewRecorder()
	h.HandleSTSRequest(rec, req)
	return rec.Code
}

// The policies and Actions of a user allow GetFederationToken for the names, and
// AssumeRole without a RoleArn for the user, that their Resource has.
func TestSTSActionsGoByTheResource(t *testing.T) {
	const (
		ok, no    = http.StatusOK, http.StatusForbidden
		federated = "arn:aws:sts::" + defaultAccountID + ":federated-user/"
		own       = "arn:aws:iam::" + defaultAccountID + ":user/dev"
		role      = "arn:aws:iam::" + defaultAccountID + ":role/ops"
	)
	statement := func(effect, action, element, resource string) string {
		return `{"Effect":"` + effect + `","Action":"` + action + `","` + element + `":"` + resource + `"}`
	}
	allow := func(action, resource string) string { return statement("Allow", action, "Resource", resource) }
	deny := func(action, resource string) string { return statement("Deny", action, "Resource", resource) }
	everything := allow("*", "*")

	for _, tt := range []struct {
		name            string
		statements      []string
		actions         []string
		app, other, own int
	}{
		{"any resource", []string{allow("sts:*", "*")}, nil, ok, ok, ok},
		{"everything", []string{everything}, nil, ok, ok, ok},
		{"no policy for it", []string{allow("s3:*", "*")}, nil, no, no, no},
		{"everything in a bucket", []string{allow("*", "arn:aws:s3:::home/*")}, nil, no, no, no},
		{"everything in S3", []string{allow("*", "arn:aws:s3:::*")}, nil, no, no, no},
		{"one name", []string{allow("sts:GetFederationToken", federated+"app")}, nil, ok, no, no},
		{"one name, another account", []string{allow("sts:GetFederationToken", "arn:aws:sts::111122223333:federated-user/app")}, nil, no, no, no},
		{"a pattern", []string{allow("sts:GetFederationToken", federated+"a*")}, nil, ok, no, no},
		{"every name", []string{allow("sts:GetFederationToken", "arn:aws:sts::*:federated-user/*")}, nil, ok, ok, no},
		{"the name of the user", []string{allow("sts:GetFederationToken", federated+"${aws:username}")}, nil, no, no, no},
		{"all but a name", []string{statement("Allow", "sts:GetFederationToken", "NotResource", federated+"other")}, nil, ok, no, no},
		{"a name denied", []string{everything, deny("sts:GetFederationToken", federated+"other")}, nil, ok, no, ok},
		{"a name denied, another account", []string{everything, deny("sts:GetFederationToken", "arn:aws:sts::111122223333:federated-user/other")}, nil, ok, ok, ok},
		{"a name denied, no account", []string{everything, deny("sts:GetFederationToken", "arn:aws:sts:::federated-user/other")}, nil, ok, no, ok},
		{"all but a name denied, no account", []string{everything, statement("Deny", "sts:GetFederationToken", "NotResource", "arn:aws:sts:::federated-user/app")}, nil, ok, no, ok},
		{"all but a name denied", []string{everything, statement("Deny", "sts:GetFederationToken", "NotResource", federated+"app")}, nil, ok, no, ok},
		{"every name denied", []string{everything, deny("sts:GetFederationToken", "*")}, nil, no, no, ok},

		{"the user", []string{allow("sts:AssumeRole", own)}, nil, no, no, ok},
		{"the user as the IAM API has it", []string{allow("sts:AssumeRole", "arn:aws:iam:::user/dev")}, nil, no, no, ok},
		{"the user by a variable", []string{allow("sts:AssumeRole", "arn:aws:iam::*:user/${aws:username}")}, nil, no, no, ok},
		{"all but the user", []string{statement("Allow", "sts:AssumeRole", "NotResource", own)}, nil, no, no, no},
		{"all but the user as the IAM API has it", []string{statement("Allow", "sts:AssumeRole", "NotResource", "arn:aws:iam:::user/dev")}, nil, no, no, no},
		{"another user", []string{allow("sts:AssumeRole", "arn:aws:iam::"+defaultAccountID+":user/boss")}, nil, no, no, no},
		{"a role", []string{allow("sts:AssumeRole", role)}, nil, no, no, no},
		{"everything, a role denied", []string{everything, deny("sts:AssumeRole", role)}, nil, ok, ok, no},

		{"Admin", nil, []string{"Admin"}, ok, ok, ok},
		{"Admin with a Deny", []string{deny("sts:GetFederationToken", federated+"other")}, []string{"Admin"}, ok, no, ok},
		{"Admin of every bucket", nil, []string{"Admin:*"}, ok, ok, ok},
		{"Admin of some buckets", nil, []string{"Admin:a*"}, no, no, no},
		{"* of some buckets", nil, []string{"*:a*"}, no, no, no},
		{"* as an action", nil, []string{"*"}, ok, ok, ok},
		{"the action", nil, []string{"sts:GetFederationToken", "sts:AssumeRole"}, ok, ok, ok},
		{"the action on a name", nil, []string{"sts:GetFederationToken:" + federated + "app"}, ok, no, no},
		{"the action on the user", nil, []string{"sts:AssumeRole:arn:aws:iam:::user/dev"}, no, no, ok},
		{"S3 actions", nil, []string{"Read", "Write:home"}, no, no, no},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager := newTestSTSIntegrationManager(t)
			dev := &iam_pb.Identity{
				Name:        "dev",
				Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
				Actions:     tt.actions,
			}
			if len(tt.statements) > 0 {
				var document policy.PolicyDocument
				require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+strings.Join(tt.statements, ",")+`]}`), &document))
				require.NoError(t, manager.CreatePolicy(context.Background(), "", "p", &document))
				dev.PolicyNames = []string{"p"}
			}
			manager.SetUserStore(&mockUserStore{users: map[string]*iam_pb.Identity{"dev": dev}})
			iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{dev}}))
			h := NewSTSHandlers(manager.GetSTSService(), iam)

			assert.Equal(t, tt.app, stsStatus(t, h, sessionDevKey, url.Values{"Action": {"GetFederationToken"}, "Name": {"app"}}), "GetFederationToken for app")
			assert.Equal(t, tt.other, stsStatus(t, h, sessionDevKey, url.Values{"Action": {"GetFederationToken"}, "Name": {"other"}}), "GetFederationToken for other")
			assert.Equal(t, tt.own, stsStatus(t, h, sessionDevKey, assumeSelf), "AssumeRole without a RoleArn")
		})
	}
}

// The Admin action that stands for an inline policy covers S3 only.
func TestGetFederationTokenOfInlinePolicy(t *testing.T) {
	inlineWith := func(statement string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"},{` + statement + `}]}`
	}
	for document, want := range map[string]int{
		dataPlanePolicy: http.StatusForbidden,
		strings.ReplaceAll(dataPlanePolicy, `"s3:*"`, `["s3:*","sts:GetFederationToken"]`):                                         http.StatusOK,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`:                                    http.StatusOK,
		inlineWith(`"Effect":"Allow","Action":"sts:GetFederationToken","Resource":"arn:aws:sts:::federated-user/app"`):             http.StatusOK,
		inlineWith(`"Effect":"Allow","Action":"sts:GetFederationToken","Resource":"arn:aws:sts::999999999999:federated-user/app"`): http.StatusForbidden,
	} {
		iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{
			Name:        "dev",
			Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
		}}).iam
		manager := newTestSTSIntegrationManager(t)
		iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
		manager.SetUserStore(&mockUserStore{})
		_, iamErr := NewEmbeddedIamApi(iam.credentialManager, iam, false).ExecuteAction(context.Background(), url.Values{
			"Action": {"PutUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p"}, "PolicyDocument": {document},
		}, false, "")
		require.Nil(t, iamErr)
		assert.Equal(t, want, stsStatus(t, NewSTSHandlers(manager.GetSTSService(), iam), sessionDevKey, federate), document)
	}
}

// The S3 policy engine, which has the attached policies as well, goes by the same ARNs.
func TestGetFederationTokenOfAttachedDeny(t *testing.T) {
	for resource, want := range map[string]int{
		"arn:aws:sts:::federated-user/app":             http.StatusOK,
		"arn:aws:sts::*:federated-user/app":            http.StatusOK,
		"arn:aws:sts:::federated-user/other":           http.StatusForbidden,
		"arn:aws:sts::999999999999:federated-user/app": http.StatusForbidden,
	} {
		manager := newTestSTSIntegrationManager(t)
		manager.SetUserStore(&mockUserStore{})
		iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
		dev := sessionUserDev()
		dev.PolicyNames = []string{"p"}
		require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{dev}}))
		require.NoError(t, iam.PutPolicy("p", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"},`+
			`{"Effect":"Deny","Action":"sts:GetFederationToken","NotResource":"`+resource+`"}]}`))
		assert.Equal(t, want, stsStatus(t, NewSTSHandlers(manager.GetSTSService(), iam), sessionDevKey, federate), resource)
	}
}

// The session of a role renews itself if the policies of the role allow it the role.
func TestRenewedRoleSessionGoesByTheResource(t *testing.T) {
	ctx := context.Background()
	for resource, want := range map[string]int{
		"*":                         http.StatusOK,
		"arn:aws:iam:::role/writer": http.StatusOK,
		"arn:aws:iam::" + defaultAccountID + ":role/writer": http.StatusOK,
		"arn:aws:iam::" + defaultAccountID + ":role/other":  http.StatusForbidden,
		"arn:aws:s3:::*": http.StatusForbidden,
	} {
		manager := newTestSTSIntegrationManager(t)
		require.NoError(t, manager.CreatePolicy(ctx, "", "p", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: "Allow", Action: []string{"*"}, Resource: []string{resource},
		}}}))
		require.NoError(t, manager.CreateRole(ctx, "", "writer", &integration.RoleDefinition{
			RoleName: "writer",
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
				Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"},
			}}},
			AttachedPolicies: []string{"p"},
		}))
		iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
		require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{sessionUserBoss()}}))
		h := NewSTSHandlers(manager.GetSTSService(), iam)
		session := requestSession(t, h, sessionBossKey, url.Values{
			"Action": {"AssumeRole"}, "RoleSessionName": {"first"}, "RoleArn": {"arn:aws:iam:::role/writer"},
		})
		assert.Equal(t, want, stsStatus(t, h, session, assumeSelf), resource)
	}
}

// The policies of a caller are asked about a role by the account that it is stored with,
// or by that of the server, however the request writes the ARN.
func TestAssumeRoleAsksPoliciesByOneARN(t *testing.T) {
	ctx := context.Background()
	const own, stored = "111122223333", "444455556666"
	arns := func(account string) string { return "arn:aws:iam::" + account + ":role/ops" }
	for _, tt := range []struct {
		name, role, element, resource string
		want                          int
	}{
		{"own account", "", "Resource", arns(own), http.StatusOK},
		{"no account", "", "Resource", arns(""), http.StatusOK},
		{"placeholder", "", "Resource", arns(defaultAccountID), http.StatusOK},
		{"another account", "", "Resource", arns("999999999999"), http.StatusForbidden},
		{"all but own account", "", "NotResource", arns(own), http.StatusForbidden},
		{"all but no account", "", "NotResource", arns(""), http.StatusForbidden},
		{"all but placeholder", "", "NotResource", arns(defaultAccountID), http.StatusForbidden},
		{"all but another role", "", "NotResource", "arn:aws:iam:::role/other", http.StatusOK},
		{"stored account", arns(stored), "Resource", arns(stored), http.StatusOK},
		{"all but stored account", arns(stored), "NotResource", arns(stored), http.StatusForbidden},
	} {
		manager := newTestSTSIntegrationManager(t)
		manager.GetSTSService().Config.AccountId = own
		var document policy.PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","`+tt.element+`":"`+tt.resource+`"}]}`), &document))
		require.NoError(t, manager.CreatePolicy(ctx, "", "p", &document))
		require.NoError(t, manager.CreateRole(ctx, "", "ops", &integration.RoleDefinition{
			RoleName: "ops",
			RoleArn:  tt.role,
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
				Effect: "Allow", Principal: map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":root"}, Action: []string{"sts:AssumeRole"},
			}}},
		}))
		iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
		dev := sessionUserDev()
		dev.PolicyNames = []string{"p"}
		require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{dev}}))
		h := NewSTSHandlers(manager.GetSTSService(), iam)

		for _, roleArn := range []string{arns(""), arns(defaultAccountID), "arn:aws:iam::role/ops"} {
			form := url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"session"}, "RoleArn": {roleArn}}
			assert.Equal(t, tt.want, stsStatus(t, h, sessionDevKey, form), "%s: %s", tt.name, roleArn)
		}
	}
}
