package dash

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A role keeps the ARN it was stored with, whatever form a new one gets. One whose
// ARN cannot be read is not suggested.
func TestRolePrincipalArnsAreTheStoredOnes(t *testing.T) {
	store := integration.NewMemoryRoleStore()
	for name, arn := range map[string]string{"old": "arn:aws:iam::role/old", "new": "arn:aws:iam:::role/new", "bare": ""} {
		require.NoError(t, store.StoreRole(context.Background(), "", name, &integration.RoleDefinition{RoleName: name, RoleArn: arn}))
	}

	arns, err := rolePrincipalArns(context.Background(), unreadableRoleStore{store}, "")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"arn:aws:iam::role/old", "arn:aws:iam:::role/new", "arn:aws:iam:::role/bare"}, arns)
}

// unreadableRoleStore also lists a role that cannot be read.
type unreadableRoleStore struct{ integration.RoleStore }

func (s unreadableRoleStore) ListRoles(ctx context.Context, filerAddress string) ([]string, error) {
	names, err := s.RoleStore.ListRoles(ctx, filerAddress)
	return append(names, "broken"), err
}
