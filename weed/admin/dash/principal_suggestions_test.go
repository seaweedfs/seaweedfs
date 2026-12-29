package dash

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A role keeps the ARN it was stored with, whatever form a new one gets.
func TestRolePrincipalArnsAreTheStoredOnes(t *testing.T) {
	store := integration.NewMemoryRoleStore()
	for name, arn := range map[string]string{"old": "arn:aws:iam::role/old", "new": "arn:aws:iam:::role/new", "bare": ""} {
		require.NoError(t, store.StoreRole(context.Background(), "", name, &integration.RoleDefinition{RoleName: name, RoleArn: arn}))
	}

	arns, err := rolePrincipalArns(context.Background(), store, "")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"arn:aws:iam::role/old", "arn:aws:iam:::role/new", "arn:aws:iam:::role/bare"}, arns)
}
