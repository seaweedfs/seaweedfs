package postgres

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Changes of one user and one group through two servers at the same time are all kept.
func TestChangesOfTwoServersAtTheSameTime(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	servers := []*PostgresStore{newTestStore(t, db), newTestStore(t, db)}
	ctx := context.Background()
	require.NoError(t, servers[0].CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, servers[0].CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	const changes = 8 // fewer changes of alice in all than maxChangeAttempts
	for i := range changes {
		require.NoError(t, servers[0].PutPolicy(ctx, fmt.Sprint("policy", i), policy_engine.PolicyDocument{Version: "2012-10-17"}))
	}

	var wg sync.WaitGroup
	for i := range changes {
		server, other := servers[i%2], servers[(i+1)%2]
		wg.Go(func() {
			assert.NoError(t, server.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
				alice.Tags = append(alice.Tags, &iam_pb.UserTag{Key: fmt.Sprint(i), Value: "v"})
				return nil
			}))
		})
		wg.Go(func() {
			assert.NoError(t, other.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: fmt.Sprint("key", i), SecretKey: "secret"}))
		})
		wg.Go(func() { assert.NoError(t, other.AttachUserPolicy(ctx, "alice", fmt.Sprint("policy", i))) })
		wg.Go(func() {
			assert.NoError(t, server.ChangeGroup(ctx, "ops", func(ops *iam_pb.Group) error {
				ops.Members = append(ops.Members, fmt.Sprint("user", i))
				return nil
			}))
		})
	}
	wg.Wait()

	alice, err := servers[0].GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Len(t, alice.Tags, changes)
	assert.Len(t, alice.Credentials, changes)
	assert.Len(t, alice.PolicyNames, changes)
	ops, err := servers[0].GetGroup(ctx, "ops")
	require.NoError(t, err)
	assert.Len(t, ops.Members, changes)
}

// A key that is deleted while another server changes its user does not come back.
func TestDeletedKeyStaysDeleted(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	store, other := newTestStore(t, db), newTestStore(t, db)
	ctx := context.Background()
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	addKey := func(key string) {
		require.NoError(t, store.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: key, SecretKey: "secret"}))
	}
	keys := func() []*iam_pb.Credential {
		alice, err := store.GetUser(ctx, "alice")
		require.NoError(t, err)
		return alice.Credentials
	}

	addKey("leaked")
	var once sync.Once
	require.NoError(t, store.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
		once.Do(func() { require.NoError(t, other.DeleteAccessKey(ctx, "alice", "leaked")) })
		alice.Disabled = true
		return nil
	}))
	assert.Empty(t, keys(), "deleted between the read and the write")

	for i := range 50 {
		key := fmt.Sprint("leaked", i)
		addKey(key)
		var wg sync.WaitGroup
		wg.Go(func() {
			assert.NoError(t, store.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
				alice.Disabled = !alice.Disabled
				return nil
			}))
		})
		wg.Go(func() { assert.NoError(t, other.DeleteAccessKey(ctx, "alice", key)) })
		wg.Wait()
		require.Empty(t, keys(), "deleted at the same time")
	}
}

// The IAM API limits the service accounts of a user by the IDs that the user has.
func TestUserHasServiceAccountIds(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	for _, name := range []string{"alice", "bob"} {
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: name}))
		require.NoError(t, store.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:" + name + ":1", ParentUser: name, Credential: &iam_pb.Credential{AccessKey: name}}))
	}
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Equal(t, []string{"sa:alice:1"}, alice.ServiceAccountIds)
}

// Two servers create the same user at the same time. One of them is told that it exists.
func TestUserCreatedByTwoServers(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	servers := []*PostgresStore{newTestStore(t, db), newTestStore(t, db)}
	for i := range 20 {
		errs := make([]error, len(servers))
		var wg sync.WaitGroup
		for s, server := range servers {
			wg.Go(func() {
				errs[s] = server.CreateUser(context.Background(), &iam_pb.Identity{Name: fmt.Sprint("user", i)})
			})
		}
		wg.Wait()
		created := 0
		for _, err := range errs {
			if err == nil {
				created++
			} else {
				assert.ErrorIs(t, err, credential.ErrUserAlreadyExists)
			}
		}
		assert.Equal(t, 1, created)
	}
}

// A policy is created only if there is none of the name.
func TestCreatePolicyKeepsTheOneThatIsStored(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	first, second := policy_engine.PolicyDocument{Version: "2012-10-17"}, policy_engine.PolicyDocument{Version: "2008-10-17"}
	require.NoError(t, store.CreatePolicy(ctx, "p", first))
	require.ErrorIs(t, store.CreatePolicy(ctx, "p", second), credential.ErrPolicyAlreadyExists)
	stored, err := store.GetPolicy(ctx, "p")
	require.NoError(t, err)
	require.Equal(t, first.Version, stored.Version)

	require.NoError(t, store.PutPolicy(ctx, "p", second))
	stored, err = store.GetPolicy(ctx, "p")
	require.NoError(t, err)
	require.Equal(t, second.Version, stored.Version)
}
