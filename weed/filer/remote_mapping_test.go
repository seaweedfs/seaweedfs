package filer

import (
	"testing"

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
	var content []byte
	for _, tc := range []struct {
		location *remote_pb.RemoteStorageLocation
		want     int64
	}{
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/", MountedAtNs: 5}, 5},
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/", MountedAtNs: 9, ListingCacheTtlSeconds: 60}, 5},
		{&remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/sub", MountedAtNs: 12}, 12},
	} {
		var err error
		if content, err = addRemoteStorageMapping(content, "/buckets/b", tc.location); err != nil {
			t.Fatal(err)
		}
		mappings, err := UnmarshalRemoteStorageMappings(content)
		if err != nil {
			t.Fatal(err)
		}
		if got := mappings.Mappings["/buckets/b"]; got.MountedAtNs != tc.want || got.Path != tc.location.Path || got.ListingCacheTtlSeconds != tc.location.ListingCacheTtlSeconds {
			t.Errorf("mount table has %v, want mounted at %d", got, tc.want)
		}
	}
}

func TestAddMappingToATableWithoutMounts(t *testing.T) {
	table, err := proto.Marshal(&remote_pb.RemoteStorageMapping{PrimaryBucketStorageName: "cloud"})
	require.NoError(t, err)
	content, err := addRemoteStorageMapping(table, "/buckets/b", &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/"})
	require.NoError(t, err)
	mappings, err := UnmarshalRemoteStorageMappings(content)
	require.NoError(t, err)
	assert.Equal(t, "cloud", mappings.PrimaryBucketStorageName)
	assert.Contains(t, mappings.Mappings, "/buckets/b")
}
