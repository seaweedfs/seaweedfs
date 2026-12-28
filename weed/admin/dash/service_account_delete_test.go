package dash

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

func TestDeleteMissingServiceAccountIsNotFound(t *testing.T) {
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	s := &AdminServer{credentialManager: cm}
	ctx := context.Background()

	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	sa, err := s.CreateServiceAccount(ctx, CreateServiceAccountRequest{ParentUser: "alice"})
	require.NoError(t, err)
	require.NoError(t, s.DeleteServiceAccount(ctx, sa.ID))

	require.ErrorIs(t, s.DeleteServiceAccount(ctx, sa.ID), ErrServiceAccountNotFound)
	_, err = s.GetServiceAccountDetails(ctx, sa.ID)
	require.ErrorIs(t, err, ErrServiceAccountNotFound)
}
