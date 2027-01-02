package credential_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangeUserActionsWhilePoliciesChange(t *testing.T) {
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))

	reads := 0
	actionsUntil := func(changes int) func(*iam_pb.Identity) ([]string, error) {
		reads = 0
		return func(*iam_pb.Identity) ([]string, error) {
			reads++
			return []string{"Read:" + strconv.Itoa(min(reads, changes))}, nil
		}
	}

	require.NoError(t, cm.ChangeUserActions(ctx, "alice", actionsUntil(5)))
	alice, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Equal(t, []string{"Read:5"}, alice.Actions)

	assert.ErrorContains(t, cm.ChangeUserActions(ctx, "alice", actionsUntil(1000)), "gave up after 30 attempts")
	assert.Equal(t, 60, reads)
}
