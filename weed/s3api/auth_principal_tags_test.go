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

func taggedUser(name, team string, actions ...string) *iam_pb.Identity {
	return &iam_pb.Identity{
		Name:        name,
		Credentials: []*iam_pb.Credential{{AccessKey: name + "key", SecretKey: name + "secret"}},
		Actions:     actions,
		PolicyNames: []string{"staff"},
		Tags:        []*iam_pb.UserTag{{Key: "team", Value: team}},
	}
}

func taggedUserKey(name string) STSCredentials {
	return STSCredentials{AccessKeyId: name + "key", SecretAccessKey: name + "secret"}
}

// newTaggedUsersIAM serves dora of team blue, emil of team red and the admin
// root of team blue. The objects named iam-* and bucket-* are not for team blue.
func newTaggedUsersIAM(t *testing.T, manager *integration.IAMManager, fromStaticFile bool) *IdentityAccessManagement {
	t.Helper()
	iam := &IdentityAccessManagement{policyEngine: NewBucketPolicyEngine()}
	require.NoError(t, iam.loadS3ApiConfigurationWithSource(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			taggedUser("dora", "blue"), taggedUser("emil", "red"), taggedUser("root", "blue", "Admin"),
		},
		ServiceAccounts: []*iam_pb.ServiceAccount{{
			Id: "sa:dora:1", ParentUser: "dora", Actions: []string{"Read"},
			Credential: &iam_pb.Credential{AccessKey: "dorasakey", SecretKey: "dorasasecret"},
		}},
		Policies: []*iam_pb.Policy{{Name: "staff", Content: `{"Version":"2012-10-17","Statement":[
		  {"Effect":"Allow","Action":["sts:AssumeRole","sts:GetFederationToken"],"Resource":"*"},
		  {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"},
		  {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::teams/${aws:PrincipalTag/team}/*"},
		  {"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/iam-deny",
		   "Condition":{"StringEquals":{"aws:PrincipalTag/team":"blue"}}},
		  {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::other/iam-allow",
		   "Condition":{"StringNotEquals":{"aws:PrincipalTag/team":"blue"}}}]}`}},
	}, fromStaticFile))
	if manager != nil {
		iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
	}
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("shared", `{"Version":"2012-10-17","Statement":[
	  {"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/bucket-deny",
	   "Condition":{"StringEquals":{"aws:PrincipalTag/team":"blue"}}}]}`))
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("other", `{"Version":"2012-10-17","Statement":[
	  {"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::other/bucket-allow",
	   "Condition":{"StringNotEquals":{"aws:PrincipalTag/team":"blue"}}}]}`))
	return iam
}

func readAs(t *testing.T, iam *IdentityAccessManagement, creds STSCredentials, path string) s3err.ErrorCode {
	t.Helper()
	r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/"+path, 0, nil)
	require.NoError(t, err)
	if creds.SessionToken != "" {
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	}
	require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
	bucket, object, _ := strings.Cut(path, "/")
	_, errCode := iam.authRequest(mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": object}), s3_constants.ACTION_READ)
	return errCode
}

func postSTSAs(t *testing.T, manager *integration.IAMManager, iam *IdentityAccessManagement, creds STSCredentials, form url.Values) (*httptest.ResponseRecorder, STSCredentials) {
	t.Helper()
	form.Set("Version", "2011-06-15")
	body := form.Encode()
	r, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if creds.SessionToken != "" {
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	}
	require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).HandleSTSRequest(rec, r)

	var federated GetFederationTokenResponse
	var assumed AssumeRoleResponse
	if xml.Unmarshal(rec.Body.Bytes(), &federated) == nil {
		return rec, federated.Result.Credentials
	}
	_ = xml.Unmarshal(rec.Body.Bytes(), &assumed)
	return rec, assumed.Result.Credentials
}

func TestUserTagsInPolicyConditions(t *testing.T) {
	for _, tt := range []struct {
		name                       string
		integrated, fromStaticFile bool
	}{
		{"attached policies", false, false},
		{"IAM integration", true, false},
		{"config file", true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var manager *integration.IAMManager
			if tt.integrated {
				manager = newTestSTSIntegrationManager(t)
			}
			iam := newTaggedUsersIAM(t, manager, tt.fromStaticFile)
			serviceAccount := STSCredentials{AccessKeyId: "dorasakey", SecretAccessKey: "dorasasecret"}
			for _, path := range []string{"shared/iam-deny", "shared/bucket-deny", "other/iam-allow", "other/bucket-allow", "teams/red/plan"} {
				assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, taggedUserKey("dora"), path), path)
				assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, serviceAccount, path), "service account, "+path)
				assert.Equal(t, s3err.ErrNone, readAs(t, iam, taggedUserKey("emil"), path), path)
			}
			for _, path := range []string{"shared/any", "teams/blue/plan"} {
				assert.Equal(t, s3err.ErrNone, readAs(t, iam, taggedUserKey("dora"), path), path)
			}
			assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, taggedUserKey("root"), "shared/iam-deny"), "a Deny is for an admin, too")
		})
	}
}

// A new tag counts from the next request on.
func TestUserTagsAreCurrent(t *testing.T) {
	iam := newTaggedUsersIAM(t, newTestSTSIntegrationManager(t), false)
	require.NoError(t, storeAndUpsertIdentity(iam, taggedUser("emil", "blue")))
	require.NoError(t, storeAndUpsertIdentity(iam, taggedUser("dora", "red")))
	for _, path := range []string{"shared/iam-deny", "shared/bucket-deny"} {
		assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, taggedUserKey("emil"), path), path)
		assert.Equal(t, s3err.ErrNone, readAs(t, iam, taggedUserKey("dora"), path), path)
	}
}

// The sessions that stand for the user have the tags of the user.
func TestUserTagsInSessionsOfTheUser(t *testing.T) {
	for name, form := range map[string]url.Values{
		"federation token":     {"Action": {"GetFederationToken"}, "Name": {"app"}},
		"self-assumed session": {"Action": {"AssumeRole"}, "RoleSessionName": {"app"}},
	} {
		t.Run(name, func(t *testing.T) {
			manager := newTestSTSIntegrationManager(t)
			manager.SetUserStore(&mockUserStore{})
			iam := newTaggedUsersIAM(t, manager, false)
			rec, session := postSTSAs(t, manager, iam, taggedUserKey("dora"), form)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			for _, path := range []string{"shared/iam-deny", "shared/bucket-deny", "other/iam-allow", "other/bucket-allow"} {
				assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, session, path), path)
			}
			assert.Equal(t, s3err.ErrNone, readAs(t, iam, session, "shared/any"))

			require.NoError(t, storeAndUpsertIdentity(iam, taggedUser("dora", "red")))
			assert.Equal(t, s3err.ErrNone, readAs(t, iam, session, "shared/iam-deny"), "the tags are those the user has now")
		})
	}
}

// A config file can have a user without a name.
func TestUserTagsInSessionsOfAUserWithoutAName(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	manager.SetUserStore(&mockUserStore{})
	iam := newTaggedUsersIAM(t, manager, true)
	require.NoError(t, iam.loadS3ApiConfigurationWithSource(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{taggedUser("", "blue")},
		Policies: []*iam_pb.Policy{{Name: "staff", Content: `{"Version":"2012-10-17","Statement":[
		  {"Effect":"Allow","Action":["sts:GetFederationToken","s3:GetObject"],"Resource":"*"}]}`}},
	}, true))
	rec, session := postSTSAs(t, manager, iam, taggedUserKey(""), url.Values{"Action": {"GetFederationToken"}, "Name": {"app"}})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, s3err.ErrAccessDenied, readAs(t, iam, session, "shared/bucket-deny"))
	assert.Equal(t, s3err.ErrNone, readAs(t, iam, session, "shared/any"))
}

func TestUserTagsInTrustPolicy(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	manager.SetUserStore(&mockUserStore{})
	iam := newTaggedUsersIAM(t, manager, false)
	iam.nameToIdentity[""] = &Identity{Claims: userTagClaims([]*iam_pb.UserTag{{Key: "team", Value: "green"}})} // a config file can have a user without a name
	require.NoError(t, manager.CreateRole(context.Background(), "", "Staff", &integration.RoleDefinition{
		RoleName: "Staff",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"},
				Condition: map[string]map[string]interface{}{"StringNotEquals": {"aws:PrincipalTag/team": "blue"}},
			}},
		},
	}))
	assumeStaff := url.Values{
		"Action":          {"AssumeRole"},
		"RoleArn":         {"arn:aws:iam::" + defaultAccountID + ":role/Staff"},
		"RoleSessionName": {"app"},
	}

	rec, _ := postSTSAs(t, manager, iam, taggedUserKey("dora"), assumeStaff)
	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	rec, roleSession := postSTSAs(t, manager, iam, taggedUserKey("emil"), assumeStaff)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	rec, self := postSTSAs(t, manager, iam, taggedUserKey("dora"), url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"app"}})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	rec, _ = postSTSAs(t, manager, iam, self, assumeStaff)
	assert.Equal(t, http.StatusForbidden, rec.Code, "a session of the user")

	// The session of a role is the role, which does not have the tags of the user.
	r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/shared/any", 0, nil)
	require.NoError(t, err)
	r.Header.Set("X-Amz-Security-Token", roleSession.SessionToken)
	require.NoError(t, signRequestV4(r, roleSession.AccessKeyId, roleSession.SecretAccessKey))
	identity, errCode := iam.AuthenticateRequest(r)
	require.Equal(t, s3err.ErrNone, errCode)
	assert.NotContains(t, identity.Claims, "aws:PrincipalTag/team")
}

// The tags of a web identity session are in its claims.
func TestSessionTagsInBucketPolicyConditions(t *testing.T) {
	vars := principalVariables("arn:aws:sts::"+defaultAccountID+":assumed-role/Staff/app", map[string]interface{}{
		"aws:PrincipalTag/team": "blue", "team": "red", "aws:SourceIp": "10.0.0.1",
	})
	assert.Equal(t, []string{"blue"}, vars["aws:PrincipalTag/team"])
	assert.NotContains(t, vars, "aws:SourceIp")
}
