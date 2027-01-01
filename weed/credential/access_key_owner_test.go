package credential_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func keys(ids ...string) (creds []*iam_pb.Credential) {
	for _, id := range ids {
		creds = append(creds, &iam_pb.Credential{AccessKey: id, SecretKey: "secret"})
	}
	return creds
}

// An access key id belongs to one user or service account, those of the config file included,
// and the ids of sessions to none.
func TestAccessKeyIdHasOneOwner(t *testing.T) {
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	t.Setenv("TEST_STATIC_KEY", "STATICENV")
	path := filepath.Join(t.TempDir(), "s3.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"identities": [{"name": "admin", "credentials": [{"accessKey": "STATIC", "secretKey": "s"}, {"accessKey": "${TEST_STATIC_KEY}", "secretKey": "s"}]}],
		"serviceAccounts": [{"id": "sa:admin:1", "parentUser": "admin", "credential": {"accessKey": "STATICACCOUNT", "secretKey": "s"}}]
	}`), 0600))
	require.NoError(t, cm.LoadS3ConfigFile(path))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: keys("ALICE")}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob", Credentials: keys("BOB")}))
	require.NoError(t, cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice", Credential: keys("ACCOUNT")[0]}))
	before, err := cm.LoadConfiguration(ctx)
	require.NoError(t, err)

	for _, id := range []string{"ALICE", "ACCOUNT", "STATIC", "STATICENV", "STATICACCOUNT", "ASIA0123456789abcdef"} {
		for what, write := range map[string]func() error{
			"create user": func() error { return cm.CreateUser(ctx, &iam_pb.Identity{Name: "carol", Credentials: keys(id)}) },
			"update user": func() error {
				return cm.UpdateUser(ctx, "bob", &iam_pb.Identity{Name: "bob", Credentials: keys("BOB", id)})
			},
			"change user": func() error {
				return cm.ChangeUser(ctx, "bob", func(bob *iam_pb.Identity) error {
					bob.Credentials = append(bob.Credentials, keys(id)...)
					return nil
				})
			},
			"create key": func() error { return cm.CreateAccessKey(ctx, "bob", keys(id)[0]) },
			"create service account": func() error {
				return cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:bob:1", ParentUser: "bob", Credential: keys(id)[0]})
			},
			"save": func() error {
				return cm.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{
					Identities:      []*iam_pb.Identity{{Name: "alice", Credentials: keys("ALICE")}, {Name: "bob", Credentials: keys("BOB", id)}},
					ServiceAccounts: []*iam_pb.ServiceAccount{{Id: "sa:alice:1", ParentUser: "alice", Credential: keys("ACCOUNT")[0]}},
				})
			},
		} {
			assert.ErrorIs(t, write(), credential.ErrAccessKeyInUse, "%s with %s", what, id)
		}
	}
	require.ErrorIs(t, cm.UpdateServiceAccount(ctx, "sa:alice:1", &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice", Credential: keys("BOB")[0]}), credential.ErrAccessKeyInUse)
	after, err := cm.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.ElementsMatch(t, names(before), names(after))

	// What a user has already is no obstacle, and neither is a free id.
	assert.ErrorIs(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: keys("ALICE")}), credential.ErrUserAlreadyExists)
	require.NoError(t, cm.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "alicia", Credentials: keys("ALICE", "ALICE2")}))
	require.NoError(t, cm.UpdateServiceAccount(ctx, "sa:alice:1", &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alicia", Credential: keys("ACCOUNT")[0], Disabled: true}))
	require.NoError(t, cm.SaveConfiguration(ctx, after))
}

// An id that is stored with two owners does not keep other changes from being saved.
func TestSaveConfigurationWithAnIdOfTwoOwners(t *testing.T) {
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Credentials: keys("SHARED")}, {Name: "bob", Credentials: keys("SHARED")},
	}}
	require.NoError(t, store.SaveConfiguration(ctx, config))
	config.Identities = append(config.Identities, &iam_pb.Identity{Name: "carol"})
	require.NoError(t, cm.SaveConfiguration(ctx, config))
	config.Identities[2].Credentials = keys("SHARED")
	require.ErrorIs(t, cm.SaveConfiguration(ctx, config), credential.ErrAccessKeyInUse)
}

// A user who has a key with an id of the form that sessions have can still be changed.
func TestStoredAccessKeyIdOfTheFormOfASession(t *testing.T) {
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	require.NoError(t, store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Credentials: keys("ASIA0123456789abcdef")},
	}}))
	require.NoError(t, cm.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "alice", Credentials: keys("ASIA0123456789abcdef", "ALICE")}))
	config, err := cm.LoadConfiguration(ctx)
	require.NoError(t, err)
	require.NoError(t, cm.SaveConfiguration(ctx, config))
	config.Identities[0].Name = "alicia"
	require.NoError(t, cm.SaveConfiguration(ctx, config))
	config.Identities[0].Credentials = keys("ASIAfedcba9876543210")
	require.ErrorIs(t, cm.SaveConfiguration(ctx, config), credential.ErrAccessKeyInUse)
}

func names(config *iam_pb.S3ApiConfiguration) (names []string) {
	for _, ident := range config.Identities {
		names = append(names, ident.String())
	}
	for _, sa := range config.ServiceAccounts {
		names = append(names, sa.String())
	}
	return names
}
