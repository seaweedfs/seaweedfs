package grpc

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

// wholeConfigStore counts how often the whole configuration is saved.
type wholeConfigStore struct {
	*memory.MemoryStore
	saves int
}

func (s *wholeConfigStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	s.saves++
	return s.MemoryStore.SaveConfiguration(ctx, config)
}

func TestIamGrpcStore_ChangesOfGroupsSaveOnlyTheGroup(t *testing.T) {
	ctx := context.Background()
	filerStore := &wholeConfigStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, filerStore.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: filerStore}
	store := newStoreOfFiler(t, cm)

	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"bob"}}))
	require.ErrorIs(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs"}), credential.ErrGroupAlreadyExists)
	require.NoError(t, store.UpdateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))

	// The change runs again on what somebody else has stored meanwhile.
	runs := 0
	require.NoError(t, store.ChangeGroup(ctx, "devs", func(group *iam_pb.Group) error {
		if runs++; runs == 1 {
			if err := cm.ChangeGroup(ctx, "devs", func(other *iam_pb.Group) error {
				other.Members = nil
				other.Disabled = true
				return nil
			}); err != nil {
				return err
			}
		}
		group.Members = append(group.Members, "carol")
		return nil
	}))
	require.Equal(t, 2, runs)
	group, err := cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.True(t, group.Disabled)
	require.Equal(t, []string{"carol"}, group.Members)

	require.NoError(t, store.DeleteGroup(ctx, "devs"))
	require.ErrorIs(t, store.DeleteGroup(ctx, "devs"), credential.ErrGroupNotFound)
	require.ErrorIs(t, store.UpdateGroup(ctx, &iam_pb.Group{Name: "devs"}), credential.ErrGroupNotFound)
	require.Zero(t, filerStore.saves)
}
