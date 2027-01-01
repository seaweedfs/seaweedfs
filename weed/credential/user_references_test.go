package credential_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

// loadStore answers LoadConfiguration with its own fields, as a store does that
// still has users in the legacy file, or cannot read it.
type loadStore struct {
	*memory.MemoryStore
	config *iam_pb.S3ApiConfiguration
	err    error
}

func (s *loadStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	return s.config, s.err
}

func TestKeepsWhatMayBelongToAUser(t *testing.T) {
	errLoad := errors.New("cannot load")
	for name, tc := range map[string]struct {
		config *iam_pb.S3ApiConfiguration
		err    error
	}{
		"in the legacy file": {config: &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}}},
		"unknown":            {err: errLoad},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := &memory.MemoryStore{}
			require.NoError(t, store.Initialize(nil, ""))
			require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
			cm := &credential.CredentialManager{Store: &loadStore{MemoryStore: store, config: tc.config, err: tc.err}}

			wantDelete := tc.err
			if wantDelete == nil {
				wantDelete = credential.ErrUserNotFound
			}
			require.ErrorIs(t, cm.DeleteUser(ctx, "alice"), wantDelete)

			require.ErrorIs(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}), tc.err)
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}), "a name without leftovers does not need the configuration")

			g, err := store.GetGroup(ctx, "devs")
			require.NoError(t, err)
			require.Equal(t, []string{"alice"}, g.Members)
		})
	}
}
