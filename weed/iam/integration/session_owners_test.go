package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

type unreadableRoleStore struct{ RoleStore }

func (unreadableRoleStore) GetRole(context.Context, string, string) (*RoleDefinition, error) {
	return nil, errors.New("filer is away")
}

// The ARN that the IAM API returns for a role is the one it is stored with. However a
// caller writes the role, that ARN and not the one of the caller is the role's.
func TestSessionOwnersIncludeTheStoredRoleArn(t *testing.T) {
	ctx := context.Background()
	m := newMemoryIAMManager(t)
	const stored = "arn:aws:iam::123456789012:role/app"
	require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{RoleArn: stored}))
	require.NoError(t, m.CreateRole(ctx, "", "plain", &RoleDefinition{}))
	names := m.stsService.RoleARNs

	for _, arn := range []string{stored, "arn:aws:iam:::role/app", "arn:aws:iam::role/app", "arn:aws:iam::999999999999:role/app"} {
		want := append(names(arn), stored)
		owners, err := m.SessionOwners(ctx, &sts.SessionInfo{RoleArn: arn}, "arn:aws:sts::000000000000:assumed-role/app/session")
		require.NoError(t, err)
		assert.Equal(t, want, owners, "session of %s", arn)
		// An OIDC token that is used as it is has no session, and the role as its principal.
		owners, err = m.SessionOwners(ctx, nil, arn)
		require.NoError(t, err)
		assert.Equal(t, want, owners, "OIDC token for %s", arn)
	}

	const user = "arn:aws:iam::000000000000:user/app"
	for roleArn, want := range map[string][]string{
		"arn:aws:iam:::role/plain":  names("arn:aws:iam:::role/plain"),
		"arn:aws:iam:::role/gone":   names("arn:aws:iam:::role/gone"),
		user:                        {user},
		sts.ClaimBasedPolicyRoleArn: nil,
	} {
		owners, err := m.SessionOwners(ctx, &sts.SessionInfo{RoleArn: roleArn}, "arn:aws:sts::000000000000:assumed-role/app/session")
		require.NoError(t, err)
		assert.Equal(t, want, owners, roleArn)
	}

	// Without the role a Deny for it could be missed.
	m.roleStore = unreadableRoleStore{m.roleStore}
	_, err := m.SessionOwners(ctx, &sts.SessionInfo{RoleArn: stored}, "")
	assert.Error(t, err)

	// Who has no role does not need the role store.
	const roleSession = "arn:aws:sts::000000000000:assumed-role/app/session"
	for name, tt := range map[string]struct {
		session   *sts.SessionInfo
		principal string
		want      []string
	}{
		"claim-based session":               {&sts.SessionInfo{RoleArn: sts.ClaimBasedPolicyRoleArn}, roleSession, nil},
		"session a user assumed for itself": {&sts.SessionInfo{RoleArn: user}, roleSession, []string{user}},
		"federation token":                  {&sts.SessionInfo{RoleArn: user}, "arn:aws:sts::000000000000:federated-user/app", []string{user}},
		"old token with the session's ARN":  {&sts.SessionInfo{RoleArn: roleSession}, roleSession, nil},
		"user":                              {nil, user, nil},
		"session's ARN without a token":     {nil, roleSession, nil},
	} {
		owners, err := m.SessionOwners(ctx, tt.session, tt.principal)
		assert.NoError(t, err, name)
		assert.Equal(t, tt.want, owners, name)
	}
}

// A role that is replaced during a request does not change whose session it is: the
// names come from the definition that the session was checked against.
func TestSessionOwnersComeFromTheCheckedRole(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const before, after = "arn:aws:iam::111111111111:role/app", "arn:aws:iam::222222222222:role/app"
	trust, err := m.GetRole(ctx, "S3ReadOnlyRole")
	require.NoError(t, err)
	require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{RoleArn: before, TrustPolicy: trust.TrustPolicy, AttachedPolicies: trust.AttachedPolicies}))
	resp, err := m.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          before,
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "replaced",
	})
	require.NoError(t, err)
	replacement, err := m.GetRole(ctx, "app")
	require.NoError(t, err)
	replacement.RoleId, replacement.RoleArn = NewRoleID(), after

	roles := m.roleStore
	for _, tt := range []struct {
		effect, principal, action string
		allowed, denied           bool
	}{
		{"Allow", before, "s3:PutObject", true, false},
		{"Allow", after, "s3:PutObject", false, false},
		{"Deny", before, "s3:GetObject", false, true},
		{"Deny", "arn:aws:iam:::role/app", "s3:GetObject", false, true},
		{"Deny", after, "s3:GetObject", true, false},
	} {
		document := &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: tt.effect, Principal: map[string]interface{}{"AWS": tt.principal},
			Action: []string{tt.action}, Resource: []string{"arn:aws:s3:::test-bucket/*"},
		}}}
		raw, err := json.Marshal(document)
		require.NoError(t, err)
		require.NoError(t, m.UpdateBucketPolicy(ctx, "test-bucket", raw))

		m.roleStore = &replacedAfterFirstReadStore{RoleStore: roles, replacement: replacement}
		allowed, err := m.IsActionAllowed(ctx, &ActionRequest{
			Principal: resp.AssumedRoleUser.Arn, Action: tt.action, Resource: "arn:aws:s3:::test-bucket/file.txt",
			SessionToken: resp.Credentials.SessionToken,
		})
		require.NoError(t, err)
		assert.Equal(t, tt.allowed, allowed, "%s %s for %s", tt.effect, tt.action, tt.principal)

		m.roleStore = &replacedAfterFirstReadStore{RoleStore: roles, replacement: replacement}
		denied, err := m.IsPrincipalActionExplicitlyDenied(ctx, resp.AssumedRoleUser.Arn, tt.action, "arn:aws:s3:::test-bucket/file.txt",
			[]string{"bucket-policy:test-bucket"}, resp.Credentials.SessionToken, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, tt.denied, denied, "%s %s for %s", tt.effect, tt.action, tt.principal)
	}
}
