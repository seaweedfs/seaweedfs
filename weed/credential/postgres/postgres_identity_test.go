package postgres

import (
	"context"
	"database/sql"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/seaweedfs/seaweedfs/weed/util/pgxutil"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestStore(t *testing.T, db pgxutil.DSNOptions) *PostgresStore {
	t.Helper()
	config := viper.New()
	for key, value := range map[string]any{
		"hostname": db.Hostname, "port": db.Port, "username": db.User, "password": db.Password,
		"database": db.Database, "schema": db.Schema, "sslmode": db.SSLMode,
	} {
		config.Set(key, value)
	}
	store := &PostgresStore{}
	require.NoError(t, store.Initialize(config, ""))
	t.Cleanup(store.Shutdown)
	return store
}

// The IAM API and the shell change groups by saving the whole configuration.
func TestSaveConfigurationSavesGroups(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))

	ctx := context.Background()
	save := func(groups ...*iam_pb.Group) {
		t.Helper()
		saved, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		saved.Groups = groups
		require.NoError(t, store.SaveConfiguration(ctx, saved))
		loaded, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		assert.ElementsMatch(t, groups, loaded.Groups)
	}

	save(&iam_pb.Group{Name: "devs"}, &iam_pb.Group{Name: "ops", Members: []string{"bob"}, Disabled: true})
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "devs", "guard", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	save(&iam_pb.Group{Name: "devs", Members: []string{"alice"}, PolicyNames: []string{"read"}})
	policies, err := store.ListGroupInlinePolicies(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"guard"}, policies)
	save()
}

// An access key that was deactivated, a user that was disabled and the tags of
// a user survive every way a user is written.
func TestKeepsUserAndKeyState(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	check := func(step, name string, inactiveKeys ...string) {
		t.Helper()
		user, err := store.GetUser(ctx, name)
		require.NoError(t, err, step)
		loaded, err := store.LoadConfiguration(ctx)
		require.NoError(t, err, step)
		require.Len(t, loaded.Identities, 1, step)
		for _, got := range []*iam_pb.Identity{user, loaded.Identities[0]} {
			assert.True(t, got.Disabled, "%s: disabled", step)
			require.Len(t, got.Tags, 1, "%s: tags", step)
			assert.Equal(t, "team=storage", got.Tags[0].Key+"="+got.Tags[0].Value, step)
			var keys []string
			for _, key := range got.Credentials {
				assert.Equal(t, iam.StatusTypeInactive, key.Status, "%s: %s", step, key.AccessKey)
				keys = append(keys, key.AccessKey)
			}
			assert.ElementsMatch(t, inactiveKeys, keys, step)
		}
	}

	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{
		Name: "alice", Disabled: true, Tags: []*iam_pb.UserTag{{Key: "team", Value: "storage"}},
		Credentials: []*iam_pb.Credential{{AccessKey: "KEY1", SecretKey: "secret1", Status: iam.StatusTypeInactive}},
	}))
	check("create", "alice", "KEY1")
	require.NoError(t, store.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "KEY2", SecretKey: "secret2", Status: iam.StatusTypeInactive}))
	check("create access key", "alice", "KEY1", "KEY2")
	user, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.NoError(t, store.UpdateUser(ctx, "alice", user))
	check("update", "alice", "KEY1", "KEY2")
	config, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	require.NoError(t, store.SaveConfiguration(ctx, config))
	check("save", "alice", "KEY1", "KEY2")
	require.NoError(t, store.RenameUser(ctx, "alice", "bob"))
	check("rename", "bob", "KEY1", "KEY2")
}

// Users stored before there were columns for the state stay enabled, with
// their keys active.
func TestUpgradeKeepsUsersEnabled(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	dsn, _ := pgxutil.BuildDSN(db)
	conn, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Exec(`
		CREATE TABLE users (username VARCHAR(255) PRIMARY KEY, email VARCHAR(255), account_data JSONB, actions JSONB,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE credentials (id SERIAL PRIMARY KEY, username VARCHAR(255) REFERENCES users(username) ON DELETE CASCADE,
			access_key VARCHAR(255) UNIQUE NOT NULL, secret_key VARCHAR(255) NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
		INSERT INTO users (username, email) VALUES ('old', '');
		INSERT INTO credentials (username, access_key, secret_key) VALUES ('old', 'OLDKEY', 'secret');`)
	require.NoError(t, err)

	user, err := newTestStore(t, db).GetUser(context.Background(), "old")
	require.NoError(t, err)
	assert.False(t, user.Disabled)
	assert.Empty(t, user.Tags)
	require.Len(t, user.Credentials, 1)
	assert.Empty(t, user.Credentials[0].Status)
}

// UpdateUser with another name renames the user, as the other stores do.
func TestUpdateUserRenames(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	for _, name := range []string{"alice", "bob"} {
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{
			Name: name, Credentials: []*iam_pb.Credential{{AccessKey: "KEY" + name, SecretKey: "secret"}},
		}))
		require.NoError(t, store.PutUserInlinePolicy(ctx, name, "of-"+name, policy_engine.PolicyDocument{Version: "2012-10-17"}))
	}
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	alice.Actions = []string{"Read:x"}

	alice.Name = "bob"
	require.ErrorIs(t, store.UpdateUser(ctx, "alice", alice), credential.ErrUserAlreadyExists)
	alice.Name = "carol"
	require.NoError(t, store.UpdateUser(ctx, "alice", alice))

	users, err := store.ListUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"bob", "carol"}, users)
	for name, key := range map[string]string{"bob": "KEYbob", "carol": "KEYalice"} {
		user, err := store.GetUser(ctx, name)
		require.NoError(t, err)
		require.Len(t, user.Credentials, 1)
		require.Equal(t, key, user.Credentials[0].AccessKey)
	}
	renamed, err := store.GetUser(ctx, "carol")
	require.NoError(t, err)
	require.Equal(t, []string{"Read:x"}, renamed.Actions)
	for name, want := range map[string][]string{"bob": {"of-bob"}, "carol": {"of-alice"}} {
		policies, err := store.ListUserInlinePolicies(ctx, name)
		require.NoError(t, err)
		require.Equal(t, want, policies)
	}
}

// The filer does not copy the inline policies of a user that it renames in this store.
func TestFilerRenamesAUserWithInlinePolicies(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	server := weed_server.NewIamGrpcServer(&credential.CredentialManager{Store: credential.NewPropagatingCredentialStore(store, nil, nil)},
		security.NewGuard(nil, "", 0, "", 0, "", ""))
	ctx := context.Background()
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "p", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	_, err := server.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: "alice", Identity: &iam_pb.Identity{Name: "carol"}})
	require.NoError(t, err)
	users, err := store.ListUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"carol"}, users)
	policies, err := store.ListUserInlinePolicies(ctx, "carol")
	require.NoError(t, err)
	require.Equal(t, []string{"p"}, policies)
}
