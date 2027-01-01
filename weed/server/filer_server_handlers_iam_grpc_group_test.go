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
	"google.golang.org/grpc/codes"
)

// fullSaveStore saves the groups of a configuration, as filer_etc does and the memory store does
// not. It keeps which inline policies each group had when it was last saved.
type fullSaveStore struct {
	*memory.MemoryStore
	policyErr error
	loadErr   error
	legacy    []*iam_pb.Group // groups of the legacy file, which only a full load returns
	onCall    func(call string)
	saved     map[string][]string
}

func (s *fullSaveStore) LoadGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	s.onCall("load policies")
	return s.MemoryStore.LoadGroupInlinePolicies(ctx)
}

func (s *fullSaveStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	s.onCall("load")
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	config, err := s.MemoryStore.LoadConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	config.Groups = append(config.Groups, s.legacy...)
	return config, nil
}

func (s *fullSaveStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	s.onCall("save")
	kept := map[string]bool{}
	for _, g := range config.Groups {
		kept[g.Name] = true
		err := s.MemoryStore.UpdateGroup(ctx, g)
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

func (s *fullSaveStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	s.onCall("update group")
	return s.MemoryStore.UpdateGroup(ctx, group)
}

func (s *fullSaveStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	s.onCall("delete policy")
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

func iamAdminTestContext() context.Context {
	return ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))
}

// newFullSaveTest returns a server, its store, and a function that saves a configuration with the
// groups.
func newFullSaveTest(t *testing.T) (*IamGrpcServer, *fullSaveStore, func(groups ...*iam_pb.Group) error) {
	t.Helper()
	store := &fullSaveStore{MemoryStore: &memory.MemoryStore{}, onCall: func(string) {}, saved: map[string][]string{}}
	require.NoError(t, store.Initialize(nil, ""))
	s := newTestIamGrpcServer(t)
	s.credentialManager = &credential.CredentialManager{Store: store}
	return s, store, func(groups ...*iam_pb.Group) error {
		_, err := s.PutConfiguration(iamAdminTestContext(), &iam_pb.PutConfigurationRequest{Configuration: &iam_pb.S3ApiConfiguration{Groups: groups}})
		return err
	}
}

func TestIamGrpc_PutConfigurationNewGroupStartsWithoutInlinePolicies(t *testing.T) {
	_, store, put := newFullSaveTest(t)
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
	require.Empty(t, store.saved["devs"], "the S3 servers are told of the group when it is saved")
	require.Empty(t, store.inline(t, "devs"))
	require.Equal(t, []string{"rw"}, store.inline(t, "ops"))

	// The filer store drops the spaces around a name, and a save takes a name with a colon.
	store.addPolicy(t, "eng", "old")
	store.addPolicy(t, "team:a", "old")
	require.NoError(t, put(devs, ops, &iam_pb.Group{Name: "eng "}, &iam_pb.Group{Name: "team:a"}))
	require.Empty(t, store.inline(t, "eng"))
	require.Empty(t, store.inline(t, "team:a"))
}

func TestIamGrpc_PutConfigurationKeepsInlinePoliciesOfALegacyGroup(t *testing.T) {
	_, store, put := newFullSaveTest(t)
	store.addPolicy(t, "devs", "rw")
	store.legacy = []*iam_pb.Group{{Name: "devs"}}
	require.NoError(t, put(&iam_pb.Group{Name: "devs"}))
	require.Equal(t, []string{"rw"}, store.inline(t, "devs"))
}

// The check of which groups are new, the cleanup and the save are one step for the other RPCs
// that write groups.
func TestIamGrpc_GroupWritesHoldTheLock(t *testing.T) {
	s, store, put := newFullSaveTest(t)
	var calls []string
	store.onCall = func(call string) {
		if s.groupMu.TryLock() {
			s.groupMu.Unlock()
			t.Errorf("%s without the lock", call)
		}
		calls = append(calls, call)
	}
	store.addPolicy(t, "devs", "old")
	require.NoError(t, put(&iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.Equal(t, []string{"load policies", "load", "delete policy", "save"}, calls)

	calls = nil
	ctx := iamAdminTestContext()
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	_, err := s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	require.NoError(t, err)
	require.Equal(t, []string{"update group"}, calls)

	require.True(t, s.groupMu.TryLock(), "the lock is released")
}

func TestIamGrpc_PutConfigurationWhenStoredGroupsCannotBeRead(t *testing.T) {
	_, store, put := newFullSaveTest(t)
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

func TestIamGrpc_ChangeGroup(t *testing.T) {
	s, store, _ := newFullSaveTest(t)
	ctx := iamAdminTestContext()
	change := func(stored, group *iam_pb.Group) error {
		_, err := s.ChangeGroup(ctx, &iam_pb.ChangeGroupRequest{Stored: stored, Group: group})
		return err
	}
	empty := &iam_pb.Group{Name: "devs"}
	members := &iam_pb.Group{Name: "devs", Members: []string{"alice"}}

	// A new group starts without what an earlier one of the name has left.
	store.addPolicy(t, "devs", "rw")
	require.NoError(t, change(nil, empty))
	require.Empty(t, store.inline(t, "devs"))

	require.NoError(t, change(empty, members))
	stored, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice"}, stored.Members)

	// Nothing is done to a group that is not as the caller has read it.
	requireCode(t, change(nil, empty), codes.Aborted)
	requireCode(t, change(empty, &iam_pb.Group{Name: "devs", Disabled: true}), codes.Aborted)
	requireCode(t, change(empty, nil), codes.Aborted)
	stored, err = store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, members.String(), stored.String())

	require.NoError(t, change(members, nil))
	_, err = store.GetGroup(ctx, "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound)
	requireCode(t, change(members, nil), codes.Aborted)
	requireCode(t, change(members, empty), codes.Aborted)

	requireCode(t, change(nil, nil), codes.InvalidArgument)
	requireCode(t, change(empty, &iam_pb.Group{Name: "ops"}), codes.InvalidArgument)
	_, err = s.ChangeGroup(context.Background(), &iam_pb.ChangeGroupRequest{Group: empty})
	requireCode(t, err, codes.Unauthenticated)
}
