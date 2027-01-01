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
// not. It keeps which inline policies each group had when it was last saved.
type fullSaveStore struct {
	*memory.MemoryStore
	policyErr error
	deleteErr error
	loadErr   error
	legacy    []*iam_pb.Group // groups of the legacy file, which only a full load returns
	afterLoad func()
	saved     map[string][]string
}

func (s *fullSaveStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	config, err := s.MemoryStore.LoadConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	config.Groups = append(config.Groups, s.legacy...)
	if s.afterLoad != nil {
		s.afterLoad()
	}
	return config, nil
}

func (s *fullSaveStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	kept := map[string]bool{}
	for _, g := range config.Groups {
		kept[g.Name] = true
		err := s.UpdateGroup(ctx, g)
		if errors.Is(err, credential.ErrGroupNotFound) {
			err = s.CreateGroup(ctx, g)
		}
		if err == nil {
			s.saved[g.Name], err = s.ListGroupInlinePolicies(ctx, g.Name)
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

func (s *fullSaveStore) DeleteGroup(ctx context.Context, groupName string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	return s.MemoryStore.DeleteGroup(ctx, groupName)
}

func (s *fullSaveStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if s.policyErr != nil {
		return s.policyErr
	}
	return s.MemoryStore.DeleteGroupInlinePolicy(ctx, groupName, policyName)
}

func (s *fullSaveStore) addPolicy(t *testing.T, groupName, policyName string) {
	t.Helper()
	require.NoError(t, s.PutGroupInlinePolicy(context.Background(), groupName, policyName, policy_engine.PolicyDocument{Version: "2012-10-17"}))
}

func (s *fullSaveStore) inline(t *testing.T, groupName string) []string {
	t.Helper()
	names, err := s.ListGroupInlinePolicies(context.Background(), groupName)
	require.NoError(t, err)
	return names
}

// newFullSaveTest returns a store, and a function that saves a configuration with the groups.
func newFullSaveTest(t *testing.T) (*fullSaveStore, func(groups ...*iam_pb.Group) error) {
	t.Helper()
	store := &fullSaveStore{MemoryStore: &memory.MemoryStore{}, saved: map[string][]string{}}
	require.NoError(t, store.Initialize(nil, ""))
	s := newTestIamGrpcServer(t)
	s.credentialManager = &credential.CredentialManager{Store: store}
	ctx := ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))
	return store, func(groups ...*iam_pb.Group) error {
		_, err := s.PutConfiguration(ctx, &iam_pb.PutConfigurationRequest{Configuration: &iam_pb.S3ApiConfiguration{Groups: groups}})
		return err
	}
}

func TestIamGrpc_PutConfigurationNewGroupStartsWithoutInlinePolicies(t *testing.T) {
	store, put := newFullSaveTest(t)
	devs, ops := &iam_pb.Group{Name: "devs", Members: []string{"alice"}}, &iam_pb.Group{Name: "ops"}
	require.NoError(t, put(devs, ops))
	store.addPolicy(t, "devs", "rw")
	store.addPolicy(t, "ops", "rw")

	// A group that is saved again keeps its policies, with other members too.
	require.NoError(t, put(&iam_pb.Group{Name: "devs", Members: []string{"bob"}}, ops))
	require.Equal(t, []string{"rw"}, store.inline(t, "devs"))
	require.Equal(t, []string{"rw"}, store.inline(t, "ops"))

	// A group that is deleted and created again does not get them back.
	require.NoError(t, put(ops))
	store.policyErr = errors.New("write refused")
	require.ErrorIs(t, put(devs, ops), store.policyErr)
	_, err := store.GetGroup(context.Background(), "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound, "the group would have the old policies")

	store.policyErr = nil
	require.NoError(t, put(devs, ops))
	require.Empty(t, store.saved["devs"], "the S3 servers are told of the members when they are saved")
	require.Empty(t, store.inline(t, "devs"))
	require.Equal(t, []string{"rw"}, store.inline(t, "ops"))
	group, err := store.GetGroup(context.Background(), "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice"}, group.Members)

	// The filer store drops the spaces around a name.
	store.addPolicy(t, "eng", "old")
	require.NoError(t, put(devs, ops, &iam_pb.Group{Name: "eng "}))
	require.Empty(t, store.inline(t, "eng"))

	// A save still takes a name with a colon, for example from an older backup.
	store.addPolicy(t, "team:a", "old")
	require.NoError(t, put(devs, ops, &iam_pb.Group{Name: "team:a"}))
	require.Empty(t, store.inline(t, "team:a"))
}

func TestIamGrpc_PutConfigurationKeepsInlinePoliciesOfAGroupThatMayExist(t *testing.T) {
	devs := &iam_pb.Group{Name: "devs"}

	t.Run("created by an overlapping save", func(t *testing.T) {
		store, put := newFullSaveTest(t)
		store.addPolicy(t, "devs", "old")
		store.afterLoad = func() {
			store.afterLoad = nil
			require.NoError(t, put(devs))
			require.Empty(t, store.inline(t, "devs"))
			store.addPolicy(t, "devs", "new")
			store.addPolicy(t, "devs", "old")
		}
		require.NoError(t, put(devs))
		require.ElementsMatch(t, []string{"new", "old"}, store.inline(t, "devs"))
	})
	t.Run("still in the legacy file", func(t *testing.T) {
		store, put := newFullSaveTest(t)
		store.addPolicy(t, "devs", "rw")
		store.legacy = []*iam_pb.Group{{Name: "devs"}}
		require.NoError(t, put(devs))
		require.Equal(t, []string{"rw"}, store.inline(t, "devs"))
	})
}

func TestIamGrpc_PutConfigurationWhenStoredGroupsCannotBeRead(t *testing.T) {
	store, put := newFullSaveTest(t)
	devs, ops := &iam_pb.Group{Name: "devs"}, &iam_pb.Group{Name: "ops"}
	require.NoError(t, put(ops))
	store.addPolicy(t, "ops", "rw")
	store.addPolicy(t, "devs", "rw")
	store.loadErr = errors.New("read refused")

	// Whether devs is new is unknown: it is not saved, and its policies stay.
	require.ErrorIs(t, put(ops, devs), store.loadErr)
	_, err := store.GetGroup(context.Background(), "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound)
	require.Equal(t, []string{"rw"}, store.inline(t, "devs"))

	// Groups that are listed, or have no policies under their name, are saved.
	require.NoError(t, put(ops, &iam_pb.Group{Name: "eng"}))
	_, err = store.GetGroup(context.Background(), "eng")
	require.NoError(t, err)
	require.Equal(t, []string{"rw"}, store.inline(t, "ops"))
}

func TestIamGrpc_PutConfigurationReportsAGroupThatStaysUncleared(t *testing.T) {
	store, put := newFullSaveTest(t)
	devs := &iam_pb.Group{Name: "devs", Members: []string{"alice"}}
	store.addPolicy(t, "devs", "old")
	store.policyErr, store.deleteErr = errors.New("write refused"), errors.New("delete refused")

	err := put(devs)
	require.ErrorIs(t, err, store.policyErr)
	require.ErrorIs(t, err, store.deleteErr)
	require.ErrorContains(t, err, "delete group devs before the name is used")

	// Deleting the group, as the error says, lets the next save finish.
	store.policyErr, store.deleteErr = nil, nil
	require.NoError(t, put())
	require.NoError(t, put(devs))
	require.Empty(t, store.inline(t, "devs"))

	// A group that is gone already needs no further cleanup.
	require.NoError(t, put())
	store.addPolicy(t, "devs", "old")
	store.policyErr, store.deleteErr = errors.New("write refused"), credential.ErrGroupNotFound
	err = put(devs)
	require.ErrorIs(t, err, store.policyErr)
	require.NotErrorIs(t, err, store.deleteErr)
}
