package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
	owners, err := m.SessionOwners(ctx, nil, user)
	assert.NoError(t, err)
	assert.Empty(t, owners)
}
