package postgres

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The IAM API and the shell change groups by saving the whole configuration.
func TestSaveConfigurationSavesGroups(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	config := viper.New()
	for key, value := range map[string]any{
		"hostname": db.Hostname, "port": db.Port, "username": db.User, "password": db.Password,
		"database": db.Database, "schema": db.Schema, "sslmode": db.SSLMode,
	} {
		config.Set(key, value)
	}
	store := &PostgresStore{}
	require.NoError(t, store.Initialize(config, ""))
	defer store.Shutdown()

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
