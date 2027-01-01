package filer

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestFindMountedRemoteMapping(t *testing.T) {
	mappings := &remote_pb.RemoteStorageMapping{
		Mappings: map[string]*remote_pb.RemoteStorageLocation{
			"/buckets/b":     {Name: "outer"},
			"/buckets/b/sub": {Name: "inner"},
			"/buckets/foo":   {Name: "foo"},
		},
	}

	tests := []struct {
		dir       string
		wantMount string
		wantName  string
		wantErr   bool
	}{
		{dir: "/buckets/b", wantMount: "/buckets/b", wantName: "outer"},
		{dir: "/buckets/b/other", wantMount: "/buckets/b", wantName: "outer"},
		{dir: "/buckets/b/sub", wantMount: "/buckets/b/sub", wantName: "inner"},
		{dir: "/buckets/b/sub/deep", wantMount: "/buckets/b/sub", wantName: "inner"},
		{dir: "/buckets/foo/x", wantMount: "/buckets/foo", wantName: "foo"},
		// a sibling sharing a name prefix is not under the mount
		{dir: "/buckets/foobar", wantErr: true},
		{dir: "/buckets/other", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.dir, func(t *testing.T) {
			mount, loc, err := FindMountedRemoteMapping(mappings, tt.dir)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantMount, mount)
			assert.Equal(t, tt.wantName, loc.Name)
		})
	}
}

// A folder mounted over itself, to change a setting, has the time of its first
// mount. Mounted to another place it is a new mount.
func TestMountingAgainKeepsTheTimeOfTheMount(t *testing.T) {
	client := newFakeFilerConfClient()
	for _, tc := range []struct {
		location *remote_pb.RemoteStorageLocation
		want     int64
	}{
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/", MountedAtNs: 5}, 5},
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/", MountedAtNs: 9, ListingCacheTtlSeconds: 60}, 5},
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/sub", MountedAtNs: 12}, 12},
	} {
		require.NoError(t, InsertMountMapping(fakeFilerClient{client}, "/buckets/b", tc.location))
		if got := storedMounts(t, client)["/buckets/b"]; got.MountedAtNs != tc.want || got.Path != tc.location.Path || got.ListingCacheTtlSeconds != tc.location.ListingCacheTtlSeconds {
			t.Errorf("mount table has %v, want mounted at %d", got, tc.want)
		}
	}
}

func storeMountTable(t *testing.T, client *fakeFilerConfClient, table *remote_pb.RemoteStorageMapping) {
	content, err := proto.Marshal(table)
	require.NoError(t, err)
	client.entries[client.key(DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)] = &filer_pb.Entry{Name: REMOTE_STORAGE_MOUNT_FILE, Content: content}
}

func storedMounts(t *testing.T, client *fakeFilerConfClient) map[string]*remote_pb.RemoteStorageLocation {
	mappings, err := UnmarshalRemoteStorageMappings(client.entries[client.key(DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)].GetContent())
	require.NoError(t, err)
	return mappings.Mappings
}

func TestAddMappingToATableWithoutMounts(t *testing.T) {
	client := newFakeFilerConfClient()
	storeMountTable(t, client, &remote_pb.RemoteStorageMapping{PrimaryBucketStorageName: "cloud"})
	require.NoError(t, InsertMountMapping(fakeFilerClient{client}, "/buckets/b", &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/"}))
	mappings, err := UnmarshalRemoteStorageMappings(client.entries[client.key(DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)].Content)
	require.NoError(t, err)
	assert.Equal(t, "cloud", mappings.PrimaryBucketStorageName)
	assert.Contains(t, mappings.Mappings, "/buckets/b")
}

// What somebody else saves in the mount table while a mount is added or removed
// stays: neither a mount they ended comes back, nor is one they made lost.
func TestMountTableKeepsOtherChanges(t *testing.T) {
	client := newFakeFilerConfClient()
	filerClient := fakeFilerClient{client}
	at := func(bucket string) *remote_pb.RemoteStorageLocation {
		return &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: bucket, Path: "/"}
	}
	remove := func(dir, bucket string) bool {
		unmounted, err := DeleteMountMapping(filerClient, dir, at(bucket))
		require.NoError(t, err)
		return unmounted
	}
	client.beforeWrite = func() { require.NoError(t, InsertMountMapping(filerClient, "/buckets/a", at("a"))) }
	require.NoError(t, InsertMountMapping(filerClient, "/buckets/b", at("b")))
	assert.Len(t, storedMounts(t, client), 2, "both create the table")

	client.beforeWrite = func() { assert.True(t, remove("/buckets/a", "a")) }
	require.NoError(t, InsertMountMapping(filerClient, "/buckets/c", at("c")))
	assert.NotContains(t, storedMounts(t, client), "/buckets/a", "it was unmounted meanwhile")
	assert.Contains(t, storedMounts(t, client), "/buckets/c")

	client.beforeWrite = func() { require.NoError(t, InsertMountMapping(filerClient, "/buckets/b", at("other"))) }
	assert.False(t, remove("/buckets/b", "b"), "it was mounted elsewhere meanwhile")
	assert.Equal(t, "other", storedMounts(t, client)["/buckets/b"].GetBucket())
	assert.False(t, remove("/buckets/a", "a"), "not mounted")

	assert.True(t, remove("/buckets/b", "other"))
	assert.True(t, remove("/buckets/c", "c"))
	assert.Empty(t, storedMounts(t, client), "the last one goes too")
}

func TestUnreadableMountTableIsNotReplaced(t *testing.T) {
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)
	client.entries[key] = &filer_pb.Entry{Name: REMOTE_STORAGE_MOUNT_FILE, Content: []byte("not a table")}
	require.Error(t, InsertMountMapping(fakeFilerClient{client}, "/buckets/b", &remote_pb.RemoteStorageLocation{Name: "cloud"}))
	assert.Equal(t, "not a table", string(client.entries[key].Content))
}
