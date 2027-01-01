package filer_etc

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otherServer returns a store like the one that another server has on the same filer.
func otherServer(store *FilerEtcStore) *FilerEtcStore {
	return &FilerEtcStore{filerAddressFunc: store.filerAddressFunc, grpcDialOption: store.grpcDialOption}
}

// beforeWrite runs change once, when the next write of an IAM file reaches the filer:
// the writer has read the file by then.
func beforeWrite(server *policyTestFilerServer, change func()) {
	var changed atomic.Bool
	server.mu.Lock()
	defer server.mu.Unlock()
	server.beforeCreate = func(string, string) error {
		if changed.CompareAndSwap(false, true) {
			change()
		}
		return nil
	}
}

func TestChangesOfAnotherServerAreKept(t *testing.T) {
	ctx := context.Background()
	read, write := testPolicyDocument("s3:GetObject", "arn:aws:s3:::*"), testPolicyDocument("s3:PutObject", "arn:aws:s3:::*")
	inlineOf := func(t *testing.T, store *FilerEtcStore) []string {
		names := []string{}
		for _, load := range []func(context.Context) (map[string]map[string]policy_engine.PolicyDocument, error){store.LoadInlinePolicies, store.LoadGroupInlinePolicies} {
			owners, err := load(ctx)
			require.NoError(t, err)
			for owner, policies := range owners {
				for name := range policies {
					names = append(names, owner+"/"+name)
				}
			}
		}
		return names
	}
	keysOf := func(t *testing.T, store *FilerEtcStore) []string {
		alice, err := store.GetUser(ctx, "alice")
		require.NoError(t, err)
		keys := []string{}
		for _, key := range alice.Credentials {
			keys = append(keys, key.AccessKey)
		}
		return keys
	}
	membersOf := func(t *testing.T, store *FilerEtcStore) []string {
		ops, err := store.GetGroup(ctx, "ops")
		require.NoError(t, err)
		return ops.Members
	}
	addMember := func(name string) func(group *iam_pb.Group) error {
		return func(group *iam_pb.Group) error {
			group.Members = append(group.Members, name)
			return nil
		}
	}
	attachedTo := func(t *testing.T, store *FilerEtcStore) []string {
		names, err := store.ListAttachedUserPolicies(ctx, "alice")
		require.NoError(t, err)
		return names
	}

	for _, tt := range []struct {
		name            string
		change, another func(store *FilerEtcStore) error
		stored          func(t *testing.T, store *FilerEtcStore) []string
		want            []string
		changed         func(t *testing.T, store *FilerEtcStore) // for a change that stored does not show
	}{
		{"inline policies",
			func(s *FilerEtcStore) error { return s.PutUserInlinePolicy(ctx, "alice", "new", write) },
			func(s *FilerEtcStore) error { return s.PutUserInlinePolicy(ctx, "bob", "new", write) },
			inlineOf, []string{"alice/old", "alice/new", "bob/new", "ops/old"}, nil},
		{"inline policies of a user and of a group",
			func(s *FilerEtcStore) error { return s.PutGroupInlinePolicy(ctx, "ops", "new", write) },
			func(s *FilerEtcStore) error { return s.DeleteUserInlinePolicy(ctx, "alice", "old") },
			inlineOf, []string{"ops/old", "ops/new"}, nil},
		{"a deleted inline policy",
			func(s *FilerEtcStore) error { return s.DeleteGroupInlinePolicy(ctx, "ops", "old") },
			func(s *FilerEtcStore) error { return s.PutUserInlinePolicy(ctx, "alice", "new", write) },
			inlineOf, []string{"alice/old", "alice/new"}, nil},
		{"a deleted managed policy of the old file",
			func(s *FilerEtcStore) error { return s.DeletePolicy(ctx, "legacy") },
			func(s *FilerEtcStore) error { return s.PutUserInlinePolicy(ctx, "alice", "new", write) },
			inlineOf, []string{"alice/old", "alice/new", "ops/old"}, func(t *testing.T, s *FilerEtcStore) {
				managed, err := s.GetPolicies(ctx)
				require.NoError(t, err)
				assert.NotContains(t, managed, "legacy")
			}},
		{"access keys",
			func(s *FilerEtcStore) error {
				return s.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "new"})
			},
			func(s *FilerEtcStore) error {
				return s.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "newer"})
			},
			keysOf, []string{"old", "newer", "new"}, nil},
		{"a deleted access key",
			func(s *FilerEtcStore) error { return s.DeleteAccessKey(ctx, "alice", "old") },
			func(s *FilerEtcStore) error { return s.AttachUserPolicy(ctx, "alice", "write") },
			attachedTo, []string{"read", "write"}, func(t *testing.T, s *FilerEtcStore) { assert.Empty(t, keysOf(t, s)) }},
		{"an access key next to a policy",
			func(s *FilerEtcStore) error { return s.AttachUserPolicy(ctx, "alice", "write") },
			func(s *FilerEtcStore) error {
				return s.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "new"})
			},
			keysOf, []string{"old", "new"}, func(t *testing.T, s *FilerEtcStore) { assert.Contains(t, attachedTo(t, s), "write") }},
		{"attached policies",
			func(s *FilerEtcStore) error { return s.AttachUserPolicy(ctx, "alice", "write") },
			func(s *FilerEtcStore) error { return s.DetachUserPolicy(ctx, "alice", "read") },
			attachedTo, []string{"write"}, nil},
		{"members of a group",
			func(s *FilerEtcStore) error { return s.ChangeGroup(ctx, "ops", addMember("bob")) },
			func(s *FilerEtcStore) error { return s.ChangeGroup(ctx, "ops", addMember("carol")) },
			membersOf, []string{"alice", "carol", "bob"}, nil},
		{"a detached policy",
			func(s *FilerEtcStore) error { return s.DetachUserPolicy(ctx, "alice", "read") },
			func(s *FilerEtcStore) error { return s.AttachUserPolicy(ctx, "alice", "write") },
			attachedTo, []string{"write"}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, server := newPolicyTestStoreWithServer(t)
			other := otherServer(store)
			policies := newPoliciesCollection()
			policies.Policies["legacy"] = read
			policies.InlinePolicies["alice"] = map[string]policy_engine.PolicyDocument{"old": read}
			policies.GroupInlinePolicies["ops"] = map[string]policy_engine.PolicyDocument{"old": read}
			require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))
			require.NoError(t, store.PutPolicy(ctx, "read", read))
			require.NoError(t, store.PutPolicy(ctx, "write", write))
			require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice", PolicyNames: []string{"read"}, Credentials: []*iam_pb.Credential{{AccessKey: "old"}}}))

			require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice"}}))

			beforeWrite(server, func() { assert.NoError(t, tt.another(other)) })
			require.NoError(t, tt.change(store))
			assert.ElementsMatch(t, tt.want, tt.stored(t, store))
			if tt.changed != nil {
				tt.changed(t, store)
			}
		})
	}
}

// Both servers find no record of the name. Only one of them may create it, and a record
// that is deleted does not come back with a change that was made to it before.
func TestRecordsCreatedAndDeletedByAnotherServer(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	other := otherServer(store)

	beforeWrite(server, func() { assert.NoError(t, other.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Disabled: true})) })
	assert.ErrorIs(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}), credential.ErrUserAlreadyExists)
	assert.True(t, storedIdentity(t, server, "alice").Disabled)
	beforeWrite(server, func() { assert.NoError(t, other.DeleteUser(ctx, "alice")) })
	assert.ErrorIs(t, store.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "alice"}), credential.ErrUserNotFound)
	assert.False(t, storedFile(server, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, "alice.json"))

	beforeWrite(server, func() {
		assert.NoError(t, other.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice"}}))
	})
	assert.ErrorIs(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}), credential.ErrGroupAlreadyExists)
	ops, err := store.GetGroup(ctx, "ops")
	require.NoError(t, err)
	assert.Equal(t, []string{"alice"}, ops.Members)
	beforeWrite(server, func() { assert.NoError(t, other.DeleteGroup(ctx, "ops")) })
	assert.ErrorIs(t, store.UpdateGroup(ctx, &iam_pb.Group{Name: "ops"}), credential.ErrGroupNotFound)
	assert.False(t, storedFile(server, filer.IamConfigDirectory+"/"+IamGroupsDirectory, "ops.json"))
}

// As many changes at the same moment as Terraform sends, through two servers.
func TestInlinePoliciesPutAtTheSameTime(t *testing.T) {
	ctx := context.Background()
	store, _ := newPolicyTestStoreWithServer(t)
	servers := []*FilerEtcStore{store, otherServer(store)}
	document := testPolicyDocument("s3:GetObject", "arn:aws:s3:::*")
	const users = 20
	var wg sync.WaitGroup
	for i := range users {
		wg.Go(func() {
			assert.NoError(t, servers[i%2].PutUserInlinePolicy(ctx, fmt.Sprint("user", i), "p", document))
		})
	}
	wg.Wait()
	policies, err := store.LoadInlinePolicies(ctx)
	require.NoError(t, err)
	assert.Len(t, policies, users)
}

// A policy is created only if there is none of the name, in a file of its own or in the old file.
func TestCreatePolicyKeepsTheOneThatIsStored(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	read, write := testPolicyDocument("s3:GetObject", "arn:aws:s3:::*"), testPolicyDocument("s3:PutObject", "arn:aws:s3:::*")
	policies := newPoliciesCollection()
	policies.Policies["legacy"] = read
	require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))
	require.NoError(t, store.CreatePolicy(ctx, "own", read))
	beforeWrite(server, func() { assert.NoError(t, otherServer(store).CreatePolicy(ctx, "other", read)) })

	for _, name := range []string{"other", "own", "legacy"} {
		assert.ErrorIs(t, store.CreatePolicy(ctx, name, write), credential.ErrPolicyAlreadyExists, name)
		stored, err := store.GetPolicy(ctx, name)
		require.NoError(t, err)
		assert.Equal(t, read, *stored, name)
	}
	require.NoError(t, store.PutPolicy(ctx, "own", write))
	stored, err := store.GetPolicy(ctx, "own")
	require.NoError(t, err)
	assert.Equal(t, write, *stored)
}
