package integration

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

// ${aws:username} of a role session is the user the session was issued to,
// not the session name its caller chose or a value forwarded in the request
// context.
func TestAssumedRoleUsernameIsTheSessionUser(t *testing.T) {
	ctx := context.Background()
	manager := setupIntegratedIAMSystem(t)
	require.NoError(t, manager.CreatePolicy(ctx, "", "OwnFolderPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:GetObject"},
			Resource: []string{"arn:aws:s3:::home/${aws:username}/*"},
		}},
	}))
	require.NoError(t, manager.CreateRole(ctx, "", "SharedRole", &RoleDefinition{
		RoleName: "SharedRole",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": "test-oidc"},
				Action:    []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		},
		AttachedPolicies: []string{"OwnFolderPolicy"},
	}))

	response, err := manager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/SharedRole",
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "alice",
	})
	require.NoError(t, err)
	session, err := manager.GetSTSService().ValidateSessionToken(ctx, response.Credentials.SessionToken)
	require.NoError(t, err)
	require.NotEmpty(t, session.ExternalUserId)
	require.NotEqual(t, "alice", session.ExternalUserId)

	allowed := func(resource string) bool {
		t.Helper()
		ok, err := manager.IsActionAllowed(ctx, &ActionRequest{
			Principal:      response.AssumedRoleUser.Arn,
			Action:         "s3:GetObject",
			Resource:       resource,
			SessionToken:   response.Credentials.SessionToken,
			RequestContext: map[string]interface{}{"aws:username": "alice"},
		})
		require.NoError(t, err)
		return ok
	}
	assert.False(t, allowed("arn:aws:s3:::home/alice/notes.txt"), "the session name must not select another user's folder")
	assert.True(t, allowed("arn:aws:s3:::home/"+session.ExternalUserId+"/notes.txt"), "the session's user keeps its folder")
}

// aws:username and aws:userid are those of a user wherever the server knows one, and
// the role's only where it does not.
func TestPrincipalContextNamesTheUserOfARole(t *testing.T) {
	const role, session = "arn:aws:iam::role/team/Staff", "arn:aws:sts::000000000000:assumed-role/Staff/alice"
	id := sts.ComputeParentUser("eve", "https://idp.example")
	for _, tt := range []struct {
		name, principal string
		session         *sts.SessionInfo
		context         map[string]interface{}
		user, userID    interface{}
	}{
		{"OIDC token", role, nil, map[string]interface{}{"aws:username": "eve", "aws:userid": id}, "eve", id},
		{"OIDC session", session, &sts.SessionInfo{ExternalUserId: "eve", ParentUser: id}, nil, "eve", id},
		{"session of another user", session, &sts.SessionInfo{ExternalUserId: "bob"}, map[string]interface{}{"aws:username": "alice", "aws:userid": id}, "bob", "bob"},
		{"session without a user", session, &sts.SessionInfo{}, map[string]interface{}{"aws:username": "alice"}, nil, "Staff"},
		{"role", role, nil, map[string]interface{}{"aws:username": "eve", "aws:userid": "eve"}, "Staff", "team/Staff"},
		{"user", "arn:aws:iam::000000000000:user/bob", nil, nil, "bob", "bob"},
	} {
		requestContext := tt.context
		if requestContext == nil {
			requestContext = make(map[string]interface{})
		}
		setPrincipalContext(requestContext, tt.principal, tt.session)
		assert.Equal(t, tt.user, requestContext["aws:username"], tt.name)
		assert.Equal(t, tt.userID, requestContext["aws:userid"], tt.name)
	}
}

// A trust policy can name the OIDC user behind a session by its aws:userid. Its name
// may also be the one of an IAM user, and stays unknown there.
func TestTrustPolicyKnowsTheUseridOfAnOIDCSession(t *testing.T) {
	manager := setupIntegratedIAMSystem(t)
	id := sts.ComputeParentUser("eve", "https://idp.example")
	deny := func(key, value string) policy.Statement {
		return policy.Statement{Effect: "Deny", Principal: "*", Action: []string{"sts:AssumeRole"},
			Condition: map[string]map[string]interface{}{"StringEquals": {key: value}}}
	}
	for _, tt := range []struct {
		key, value string
		denied     bool
	}{{"aws:userid", id, true}, {"aws:userid", "eve", false}, {"aws:username", "eve", false}} {
		require.NoError(t, manager.CreateRole(context.Background(), "", "Next", &RoleDefinition{
			RoleName: "Next",
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
				{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}, deny(tt.key, tt.value),
			}},
		}))
		ctx := sts.WithCallerSession(context.Background(), &sts.SessionInfo{ExternalUserId: "eve", ParentUser: id, RoleArn: "arn:aws:iam::role/Staff"})
		err := manager.ValidateTrustPolicyForPrincipal(ctx, "arn:aws:iam::role/Next", "arn:aws:sts::000000000000:assumed-role/Staff/app")
		assert.Equal(t, tt.denied, err != nil, "%s %s: %v", tt.key, tt.value, err)
	}
}
