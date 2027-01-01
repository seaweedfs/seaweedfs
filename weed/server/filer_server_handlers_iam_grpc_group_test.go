package weed_server

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/stretchr/testify/require"
)

// fullSaveStore saves the groups of a configuration, as filer_etc does and the memory store does
// not. It keeps which inline policies each new group had at the time it was stored.
type fullSaveStore struct {
	*memory.MemoryStore
	policyErr error
	created   map[string][]string
}

func (s *fullSaveStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	kept := map[string]bool{}
	for _, g := range config.Groups {
		kept[g.Name] = true
		err := s.CreateGroup(ctx, g)
		if err == nil {
			s.created[g.Name], err = s.ListGroupInlinePolicies(ctx, g.Name)
		} else if errors.Is(err, credential.ErrGroupAlreadyExists) {
			err = s.UpdateGroup(ctx, g)
		}
		if err != nil {
			return err
		}
	}
	names, err := s.ListGroups(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !kept[name] {
			if err := s.DeleteGroup(ctx, name); err != nil {
				return err
			}
		}
	}
	return s.MemoryStore.SaveConfiguration(ctx, config)
}

func (s *fullSaveStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if s.policyErr != nil {
		return s.policyErr
	}
	return s.MemoryStore.DeleteGroupInlinePolicy(ctx, groupName, policyName)
}

func TestIamGrpc_PutConfigurationNewGroupStartsWithoutInlinePolicies(t *testing.T) {
	store := &fullSaveStore{MemoryStore: &memory.MemoryStore{}, created: map[string][]string{}}
	require.NoError(t, store.Initialize(nil, ""))
	s := newTestIamGrpcServer(t)
	s.credentialManager = &credential.CredentialManager{Store: store}
	ctx := ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))

	put := func(groups ...*iam_pb.Group) error {
		_, err := s.PutConfiguration(ctx, &iam_pb.PutConfigurationRequest{Configuration: &iam_pb.S3ApiConfiguration{Groups: groups}})
		return err
	}
	inline := func(groupName string) []string {
		names, err := store.ListGroupInlinePolicies(ctx, groupName)
		require.NoError(t, err)
		return names
	}
	devs, ops := &iam_pb.Group{Name: "devs"}, &iam_pb.Group{Name: "ops"}
	require.NoError(t, put(devs, ops))
	for _, name := range []string{"devs", "ops"} {
		require.NoError(t, store.PutGroupInlinePolicy(ctx, name, "rw", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	}

	// A group that is saved again keeps its policies, with other members too.
	require.NoError(t, put(&iam_pb.Group{Name: "devs", Members: []string{"alice"}}, ops))
	require.Equal(t, []string{"rw"}, inline("devs"))
	require.Equal(t, []string{"rw"}, inline("ops"))

	// A group that is deleted and created again does not get them back.
	require.NoError(t, put(ops))
	store.policyErr = errors.New("write refused")
	require.ErrorIs(t, put(devs, ops), store.policyErr)
	_, err := store.GetGroup(ctx, "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound, "the group would have the old policies")

	store.policyErr = nil
	delete(store.created, "devs")
	require.NoError(t, put(devs, ops))
	require.Contains(t, store.created, "devs")
	require.Empty(t, store.created["devs"], "servers are told of the group when it is stored")
	require.Empty(t, inline("devs"))
	require.Equal(t, []string{"rw"}, inline("ops"))

	// The filer store drops the spaces around a name.
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "eng", "old", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	require.NoError(t, put(devs, ops, &iam_pb.Group{Name: "eng "}))
	require.Empty(t, inline("eng"))
}
