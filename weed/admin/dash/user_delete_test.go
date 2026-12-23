package dash

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

func TestDeleteObjectStoreUserRefusedWithServiceAccounts(t *testing.T) {
	// Not the registered memory store: that one is shared by the tests of this package.
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	s := &AdminServer{credentialManager: cm}
	ctx := context.Background()

	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
	sa, err := s.CreateServiceAccount(ctx, CreateServiceAccountRequest{ParentUser: "alice"})
	require.NoError(t, err)

	require.ErrorIs(t, s.DeleteObjectStoreUser("alice"), ErrUserHasServiceAccounts)
	_, err = cm.GetUser(ctx, "alice")
	require.NoError(t, err, "a refused deletion must keep the user")

	// Another user's service account does not matter.
	require.NoError(t, s.DeleteObjectStoreUser("bob"))

	require.NoError(t, s.DeleteServiceAccount(ctx, sa.ID))
	require.NoError(t, s.DeleteObjectStoreUser("alice"))
	require.Error(t, s.DeleteObjectStoreUser("alice"), "the user is gone")
}
