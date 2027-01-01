package s3api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func attachToRole(t *testing.T, manager *integration.IAMManager, roleName string, policyNames ...string) {
	t.Helper()
	require.NoError(t, manager.UpdateRole(context.Background(), roleName, func(role *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		role.AttachedPolicies = policyNames
		return role, nil
	}))
}

// newRoleSessionSTS serves dev, who can assume the role Reader with the policy Read.
func newRoleSessionSTS(t *testing.T) (*STSHandlers, *integration.IAMManager) {
	t.Helper()
	h := newUserSessionSTS(t)
	manager := h.iam.iamIntegration.(*S3IAMIntegration).GetIAMManager()
	require.NoError(t, manager.CreateRole(context.Background(), "", "Reader", &integration.RoleDefinition{
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
			{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}},
		}},
		AttachedPolicies: []string{"Read"},
	}))
	return h, manager
}

var assumeReader = url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"s1"}, "RoleArn": {"arn:aws:iam::role/Reader"}}

type failingRoleStore struct{ integration.RoleStore }

func (failingRoleStore) GetRole(context.Context, string, string) (*integration.RoleDefinition, error) {
	return nil, errors.New("the filer does not answer")
}

// A session of a role has the policies that are attached to the role at the time of
// the request.
func TestRoleSessionFollowsTheAttachedPolicies(t *testing.T) {
	h, manager := newRoleSessionSTS(t)
	session := requestSession(t, h, sessionDevKey, assumeReader)
	renewed := requestSession(t, h, session, assumeSelf)

	for _, tt := range []struct {
		name     string
		policies []string
		want     s3err.ErrorCode
	}{
		{"as issued", []string{"Read"}, s3err.ErrNone},
		{"detached", nil, s3err.ErrAccessDenied},
		{"another policy", []string{"DenyAll"}, s3err.ErrAccessDenied},
		{"attached again", []string{"Read"}, s3err.ErrNone},
		{"with a Deny", []string{"Read", "DenyAll"}, s3err.ErrAccessDenied},
	} {
		attachToRole(t, manager, "Reader", tt.policies...)
		assert.Equal(t, tt.want, readWithSession(t, h, session), tt.name)
		assert.Equal(t, tt.want, readWithSession(t, h, renewed), "renewed session: %s", tt.name)
	}

	attachToRole(t, manager, "Reader", "Read")
	require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))
	store := manager.GetRoleStore()
	manager.SetRoleStore(failingRoleStore{store})
	assert.Equal(t, s3err.ErrInternalError, readWithSession(t, h, session), "the role cannot be read")
	manager.SetRoleStore(store)
	assert.Equal(t, s3err.ErrNone, readWithSession(t, h, session), "the role can be read again")
}

// A policy of the role that is attached later counts for a session that had none.
func TestRoleSessionGetsPoliciesAttachedLater(t *testing.T) {
	h, manager := newRoleSessionSTS(t)
	attachToRole(t, manager, "Reader")
	session := requestSession(t, h, sessionDevKey, assumeReader)
	require.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session))
	attachToRole(t, manager, "Reader", "Read")
	assert.Equal(t, s3err.ErrNone, readWithSession(t, h, session))
}

// A session of an earlier version can carry no role ID, and goes by the name of the
// role. One that a session assumed for itself there does not tell whose it is.
func TestRoleSessionOfEarlierVersionFollowsTheRole(t *testing.T) {
	const principal = "arn:aws:sts::" + defaultAccountID + ":assumed-role/Reader/s1"
	h, manager := newRoleSessionSTS(t)
	issue := func(roleArn string) STSCredentials {
		sessionId, err := sts.GenerateSessionId()
		require.NoError(t, err)
		expiration := time.Now().Add(time.Hour)
		token, err := h.stsService.GetTokenGenerator().GenerateJWTWithClaims(
			sts.NewSTSSessionClaims(sessionId, h.stsService.Config.Issuer, expiration).
				WithSessionName("s1").WithRoleInfo(roleArn, "Reader:s1", principal).WithPolicies([]string{"Read"}))
		require.NoError(t, err)
		creds, err := h.stsService.GetCredentialGenerator().GenerateTemporaryCredentials(sessionId, expiration)
		require.NoError(t, err)
		return STSCredentials{AccessKeyId: creds.AccessKeyId, SecretAccessKey: creds.SecretAccessKey, SessionToken: token}
	}

	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, issue(principal)), "renewed by an earlier version")
	session := issue("arn:aws:iam::" + defaultAccountID + ":role/Reader")
	require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))
	attachToRole(t, manager, "Reader")
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "policy detached")
	attachToRole(t, manager, "Reader", "Read")
	require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))
	require.NoError(t, manager.DeleteRole(context.Background(), "Reader"))
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "role deleted")
}

// The table catalogs accept a session as long as S3 does: until its role is deleted or
// replaced.
func TestCatalogsRefuseSessionWithoutItsRole(t *testing.T) {
	lists := newNamespaceLists(t)
	session := lists.session(t, &integration.RoleDefinition{}, "")
	requireCode := func(step string, session *credentials.Credentials, want int) {
		t.Helper()
		for api := range namespaceListPaths {
			code, body := lists.serve(t, api, session, false)
			require.Equal(t, want, code, "%s, %s: %s", step, api, body)
		}
	}
	requireCode("role exists", session, http.StatusOK)

	require.NoError(t, lists.manager.DeleteRole(context.Background(), "engineer"))
	requireCode("role deleted", session, http.StatusForbidden)

	replaced := lists.session(t, &integration.RoleDefinition{}, "")
	requireCode("role replaced", session, http.StatusForbidden)
	requireCode("session of the new role", replaced, http.StatusOK)
}
