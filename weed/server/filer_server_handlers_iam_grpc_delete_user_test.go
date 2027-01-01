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
	"google.golang.org/grpc/status"
)

// separatePolicyStore keeps inline policies when a user is deleted, the way filer_etc does,
// where they are stored in a different file than the user record.
type separatePolicyStore struct {
	*memory.MemoryStore
	deleteErr error
	policyErr error
}

func (s *separatePolicyStore) DeleteUserInlinePolicy(ctx context.Context, username, policyName string) error {
	if s.policyErr != nil {
		return s.policyErr
	}
	return s.MemoryStore.DeleteUserInlinePolicy(ctx, username, policyName)
}

func (s *separatePolicyStore) DeleteUser(ctx context.Context, username string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	names, err := s.ListUserInlinePolicies(ctx, username)
	if err != nil {
		return err
	}
	if err := s.MemoryStore.DeleteUser(ctx, username); err != nil {
		return err
	}
	for _, name := range names {
		if err := s.PutUserInlinePolicy(ctx, username, name, policy_engine.PolicyDocument{Version: "2012-10-17"}); err != nil {
			return err
		}
	}
	return nil
}

func newDeleteUserTestServer(t *testing.T) (*IamGrpcServer, context.Context, *separatePolicyStore) {
	t.Helper()
	store := &separatePolicyStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	s := newTestIamGrpcServer(t)
	s.credentialManager = &credential.CredentialManager{Store: store}
	ctx := ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))
	for _, name := range []string{"alice", "bob"} {
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: name}))
		require.NoError(t, store.PutUserInlinePolicy(ctx, name, "rw", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	}
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}, PolicyNames: []string{"p"}}))
	return s, ctx, store
}

func TestIamGrpc_CreateUserRefusesAnUnusableName(t *testing.T) {
	s, ctx, _ := newDeleteUserTestServer(t)
	_, err := s.CreateUser(ctx, &iam_pb.CreateUserRequest{Identity: &iam_pb.Identity{Name: "bad/name"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
}

func TestIamGrpc_UpdateUserRefusesRenamingToAnUnusableName(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	_, err := s.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "alice", Identity: &iam_pb.Identity{Name: "bad/name"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	_, err = store.GetUser(ctx, "alice")
	require.NoError(t, err)
}

func TestIamGrpc_UpdateUserWithoutNestedNameKeepsTheName(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	_, err := s.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "alice", Identity: &iam_pb.Identity{
		Credentials: []*iam_pb.Credential{{AccessKey: "AKIAALICE", SecretKey: "secret"}},
	}})
	require.NoError(t, err)
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Equal(t, "alice", alice.Name)
	require.Len(t, alice.Credentials, 1)
	require.Equal(t, "AKIAALICE", alice.Credentials[0].AccessKey)
}

func TestIamGrpc_DeleteUserLeavesNothingToInherit(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)

	_, err := s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	require.NoError(t, err)
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))

	names, err := store.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Empty(t, names, "the new user inherited inline policies")
	g, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, g.Members)
	require.Equal(t, []string{"p"}, g.PolicyNames)
	names, err = store.ListUserInlinePolicies(ctx, "bob")
	require.NoError(t, err)
	require.Equal(t, []string{"rw"}, names, "another user's policies must stay")
}

// The policies and groups may hold Deny statements, so a user that stays must keep them.
func TestIamGrpc_FailedDeleteUserKeepsPoliciesAndGroups(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)

	store.deleteErr = errors.New("store unavailable")
	_, err := s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	requireCode(t, err, codes.Internal)

	names, err := store.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"rw"}, names)
	g, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob"}, g.Members)
}

func TestIamGrpc_DeleteUserRetryFinishesTheCleanup(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)

	store.policyErr = errors.New("store unavailable")
	_, err := s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	requireCode(t, err, codes.Internal)
	_, err = store.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)

	store.policyErr = nil
	_, err = s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	require.NoError(t, err)
	names, err := store.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Empty(t, names)

	_, err = s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	requireCode(t, err, codes.NotFound)
}

func TestIamGrpc_DeleteStaticUserKeepsPoliciesAndGroups(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	s.credentialManager.SetStaticIdentities([]*iam_pb.Identity{{Name: "carol"}})
	require.NoError(t, store.PutUserInlinePolicy(ctx, "carol", "deny", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	g, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	g.Members = append(g.Members, "carol")
	require.NoError(t, store.UpdateGroup(ctx, g))

	_, err = s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "carol"})
	requireCode(t, err, codes.NotFound)

	names, err := store.ListUserInlinePolicies(ctx, "carol")
	require.NoError(t, err)
	require.Equal(t, []string{"deny"}, names)
	g, err = store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob", "carol"}, g.Members)
}

func TestIamGrpc_DeleteUserRefusedWithServiceAccounts(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	require.NoError(t, store.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice"}))

	_, err := s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	requireCode(t, err, codes.FailedPrecondition)
	_, err = store.GetUser(ctx, "alice")
	require.NoError(t, err)
	g, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob"}, g.Members)

	require.NoError(t, store.DeleteServiceAccount(ctx, "sa:alice:1"))
	_, err = s.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: "alice"})
	require.NoError(t, err)
}

// Earlier versions left these behind.
func TestIamGrpc_NewUserInheritsNothing(t *testing.T) {
	for name, create := range map[string]func(s *IamGrpcServer, ctx context.Context, name string) error{
		"CreateUser": func(s *IamGrpcServer, ctx context.Context, name string) error {
			_, err := s.CreateUser(ctx, &iam_pb.CreateUserRequest{Identity: &iam_pb.Identity{Name: name}})
			return err
		},
		"PutConfiguration": func(s *IamGrpcServer, ctx context.Context, name string) error {
			_, err := s.PutConfiguration(ctx, &iam_pb.PutConfigurationRequest{Configuration: &iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}, {Name: name}},
				Groups:     []*iam_pb.Group{{Name: "devs", Members: []string{"alice", "bob"}, PolicyNames: []string{"p"}}},
			}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx, store := newDeleteUserTestServer(t)
			require.NoError(t, store.PutUserInlinePolicy(ctx, "carol", "old", policy_engine.PolicyDocument{Version: "2012-10-17"}))
			require.NoError(t, store.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:carol:1", ParentUser: "carol"}))
			require.NoError(t, store.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:bob:1", ParentUser: "bob"}))
			g, err := store.GetGroup(ctx, "devs")
			require.NoError(t, err)
			g.Members = append(g.Members, "carol")
			require.NoError(t, store.UpdateGroup(ctx, g))

			require.NoError(t, create(s, ctx, "carol"))

			names, err := store.ListUserInlinePolicies(ctx, "carol")
			require.NoError(t, err)
			require.Empty(t, names)
			names, err = store.ListUserInlinePolicies(ctx, "bob")
			require.NoError(t, err)
			require.Equal(t, []string{"rw"}, names, "another user's policies must stay")
			g, err = store.GetGroup(ctx, "devs")
			require.NoError(t, err)
			require.Equal(t, []string{"alice", "bob"}, g.Members)
			_, err = store.GetServiceAccount(ctx, "sa:carol:1")
			require.ErrorIs(t, err, credential.ErrServiceAccountNotFound)
			if name != "PutConfiguration" {
				_, err = store.GetServiceAccount(ctx, "sa:bob:1")
				require.NoError(t, err)
			}
		})
	}
}

func TestIamGrpc_CreatingAnExistingUserKeepsWhatItHas(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	_, err := s.CreateUser(ctx, &iam_pb.CreateUserRequest{Identity: &iam_pb.Identity{Name: "alice"}})
	requireCode(t, err, codes.AlreadyExists)
	names, err := store.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"rw"}, names)
	g, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob"}, g.Members)
}

func TestIamGrpc_RenamingAMissingUserRemovesNothing(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	require.NoError(t, store.PutUserInlinePolicy(ctx, "carol", "old", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	_, err := s.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "nobody", Identity: &iam_pb.Identity{Name: "carol"}})
	requireCode(t, err, codes.NotFound)
	names, err := store.ListUserInlinePolicies(ctx, "carol")
	require.NoError(t, err)
	require.Equal(t, []string{"old"}, names)
}

func TestIamGrpc_RenameToATakenNameChangesNothing(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	s.credentialManager.SetStaticIdentities([]*iam_pb.Identity{{Name: "static"}})
	of := func(name string) policy_engine.PolicyDocument {
		return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{Sid: name}}}
	}
	for _, name := range []string{"alice", "bob", "static"} {
		require.NoError(t, store.PutUserInlinePolicy(ctx, name, "rw", of(name)))
	}
	for _, taken := range []string{"bob", "static"} {
		_, err := s.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "alice", Identity: &iam_pb.Identity{Name: taken}})
		requireCode(t, err, codes.AlreadyExists)
	}
	for _, name := range []string{"alice", "bob", "static"} {
		doc, err := store.GetUserInlinePolicy(ctx, name, "rw")
		require.NoError(t, err)
		require.Equal(t, of(name), *doc)
	}
	_, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
}

// The caller clears the new name before it moves anything there.
func TestIamGrpc_RenameLosesNoInlinePolicy(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	require.NoError(t, store.PutUserInlinePolicy(ctx, "carol", "moved", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	_, err := s.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "alice", Identity: &iam_pb.Identity{Name: "carol"}})
	require.NoError(t, err)
	names, err := store.ListUserInlinePolicies(ctx, "carol")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"moved", "rw"}, names)
	names, err = store.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Empty(t, names)
}
