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
