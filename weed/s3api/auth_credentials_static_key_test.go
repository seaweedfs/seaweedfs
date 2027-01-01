package s3api

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An access key id in the config file is the one of the file, also if the store has it for
// another user or service account.
func TestAccessKeyIdOfTheConfigFileKeepsItsOwner(t *testing.T) {
	ctx := context.Background()
	key := func(id string) *iam_pb.Credential { return &iam_pb.Credential{AccessKey: id, SecretKey: "stored"} }
	alice := func() *iam_pb.Identity {
		return &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{key("STATIC"), key("ALICE")}}
	}
	iam := newTestS3ApiServerWithMemoryIAM(t, nil).iam
	path := writeTempIamConfig(t, `{"identities":[{"name":"admin","credentials":[{"accessKey":"STATIC","secretKey":"file"}],"actions":["Admin"]}],
		"serviceAccounts":[{"id":"sa:admin:1","parentUser":"admin","credential":{"accessKey":"STATICACCOUNT","secretKey":"file"}}]}`)
	check := func(step string) {
		t.Helper()
		for _, id := range []string{"STATIC", "STATICACCOUNT"} {
			owner, cred, found := iam.lookupByAccessKey(id)
			if assert.True(t, found, "%s: %s", step, id) {
				assert.Equal(t, "admin", owner.Name, "%s: %s", step, id)
				assert.Equal(t, "file", cred.SecretKey, "%s: %s", step, id)
			}
		}
	}
	stored := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{alice()},
		ServiceAccounts: []*iam_pb.ServiceAccount{
			{Id: "sa:alice:1", ParentUser: "alice", Credential: key("STATICACCOUNT")},
			{Id: "sa:alice:2", ParentUser: "alice", Credential: key("ACCOUNT")},
		},
	}

	require.NoError(t, iam.loadS3ApiConfigurationFromFile(path))
	check("file")
	require.NoError(t, iam.MergeS3ApiConfiguration(stored, false, true))
	check("store")
	for _, id := range []string{"ALICE", "ACCOUNT"} {
		owner, _, found := iam.lookupByAccessKey(id)
		require.True(t, found, id)
		assert.Equal(t, "alice", owner.Name)
	}
	require.NoError(t, iam.credentialManager.GetStore().CreateUser(ctx, alice()))
	require.NoError(t, iam.UpsertIdentity(alice()))
	check("user pushed")
	require.NoError(t, iam.loadS3ApiConfigurationFromFile(path))
	check("file again")
	iam.RemoveIdentity("alice")
	check("user removed")
	require.NoError(t, iam.MergeS3ApiConfiguration(stored, false, true))
	require.NoError(t, iam.MergeS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}, false, true))
	check("users gone from the store")

	cm := iam.credentialManager
	for _, id := range []string{"STATIC", "STATICACCOUNT"} {
		assert.ErrorIs(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob", Credentials: []*iam_pb.Credential{key(id)}}), credential.ErrAccessKeyInUse, id)
	}
}

// The file may get an access key id that a user of the store has already.
func TestAccessKeyIdThatMovesIntoTheConfigFile(t *testing.T) {
	stored := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "SHARED", SecretKey: "stored"}}},
	}}
	iam := newTestS3ApiServerWithMemoryIAM(t, nil).iam
	require.NoError(t, iam.loadS3ApiConfigurationFromFile(writeTempIamConfig(t, `{"identities":[{"name":"other"}]}`)))
	require.NoError(t, iam.MergeS3ApiConfiguration(stored, false, true))
	require.NoError(t, iam.loadS3ApiConfigurationFromFile(writeTempIamConfig(t, `{"identities":[{"name":"admin","credentials":[{"accessKey":"SHARED","secretKey":"file"}]}]}`)))
	for _, step := range []func() error{
		func() error { return nil },
		func() error { return iam.MergeS3ApiConfiguration(stored, false, true) },
		func() error { iam.RemoveIdentity("alice"); return nil },
	} {
		require.NoError(t, step())
		owner, cred, found := iam.lookupByAccessKey("SHARED")
		require.True(t, found)
		assert.Equal(t, "admin", owner.Name)
		assert.Equal(t, "file", cred.SecretKey)
	}
}
