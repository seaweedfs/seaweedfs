package filer_etc

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUsersAndGroupsAreReadOnlyFromTheirDirectory(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	const outside = "../../../buckets/b/k"
	// A filer resolves the ".." in a name that it looks up; this one is told the answer.
	record := []byte(`{"name":"eve","actions":["Admin"],"policy_names":["p"],"credentials":[{"access_key":"AK"},{"access_key":"AK2"}]}`)
	setEntry(server, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, outside+".json", record)
	setEntry(server, filer.IamConfigDirectory+"/"+IamGroupsDirectory, outside+".json", record)
	require.NoError(t, store.PutPolicy(ctx, "p", testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*")))
	require.NoError(t, store.PutPolicy(ctx, "q", testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*")))

	_, err := store.GetUser(ctx, outside)
	assert.ErrorIs(t, err, credential.ErrUserNotFound)
	_, err = store.ListAttachedUserPolicies(ctx, outside)
	assert.ErrorIs(t, err, credential.ErrUserNotFound)
	assert.ErrorIs(t, store.AttachUserPolicy(ctx, outside, "q"), credential.ErrUserNotFound)
	assert.ErrorIs(t, store.DetachUserPolicy(ctx, outside, "p"), credential.ErrUserNotFound)
	assert.ErrorIs(t, store.CreateAccessKey(ctx, outside, &iam_pb.Credential{AccessKey: "AK3"}), credential.ErrUserNotFound)
	assert.ErrorIs(t, store.DeleteUser(ctx, outside), credential.ErrUserNotFound)
	// Not found would read as "this key is gone" to the callers.
	assert.ErrorIs(t, store.DeleteAccessKey(ctx, outside, "AK"), credential.ErrInvalidName)
	assert.Nil(t, storedIdentity(t, server, "eve"))

	_, err = store.GetGroup(ctx, outside)
	assert.ErrorIs(t, err, credential.ErrGroupNotFound)
	assert.ErrorIs(t, store.DeleteGroup(ctx, outside), credential.ErrGroupNotFound)
}

func TestUsersAndGroupsAreWrittenOnlyToTheirDirectory(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"bob.json/x", "x/../bob", "./bob", ""} {
		store, server := newPolicyTestStoreWithServer(t)
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
		before := len(server.entries)

		assert.ErrorIs(t, store.CreateUser(ctx, &iam_pb.Identity{Name: name}), credential.ErrInvalidName, "%q", name)
		assert.ErrorIs(t, store.UpdateUser(ctx, "bob", &iam_pb.Identity{Name: name}), credential.ErrInvalidName, "%q", name)
		assert.Error(t, store.CreateGroup(ctx, &iam_pb.Group{Name: name}), "%q", name)
		assert.ErrorIs(t, store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: name}},
		}), credential.ErrInvalidName, "%q", name)
		assert.Error(t, store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{{Name: "alice"}},
			Groups:     []*iam_pb.Group{{Name: name}},
		}), "%q", name)

		assert.NotNil(t, storedIdentity(t, server, "bob"), "%q", name)
		assert.Len(t, server.entries, before, "%q", name)
	}
}

func TestMigrationLeavesOutNamesThatAreNotFileNames(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, []byte(
		`{"identities":[{"name":"alice"},{"name":"alice.json/x"},{"name":"bob"}],"groups":[{"name":"devs.json/x"},{"name":"devs"}]}`))

	_, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.NotNil(t, storedIdentity(t, server, "alice"))
	assert.NotNil(t, storedIdentity(t, server, "bob"))
	assert.Nil(t, storedIdentity(t, server, "alice.json/x"))
	assert.True(t, storedFile(server, filer.IamConfigDirectory+"/"+IamGroupsDirectory, "devs.json"))
	assert.False(t, storedFile(server, filer.IamConfigDirectory+"/"+IamGroupsDirectory, "devs.json/x.json"))
	assert.False(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))
	assert.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityOldFile))
}
