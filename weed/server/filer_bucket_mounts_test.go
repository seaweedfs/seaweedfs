package weed_server

import (
	"context"
	"errors"
	"maps"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// newBucketMountServer is newRemoteMountTestServer with a mount below the bucket,
// one beside it, a file in it, and a port for the filer to call itself at.
func newBucketMountServer(t *testing.T) (fs *FilerServer, client *mountTestRemoteClient, mounts func() []string) {
	fs, store, client := newRemoteMountTestServer(t)
	fs.filer.DirBucketsPath = "/buckets"
	// a collection that others use stays, so no master is asked to delete it
	require.NoError(t, fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/other/", Collection: "test_b"}))
	table := store.entries[filer.DirectoryEtcRemote+"/"+filer.REMOTE_STORAGE_MOUNT_FILE]
	content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/b":     {Name: "r1", Bucket: "origin", Path: "/", MountedAtNs: 7},
		"/buckets/b/sub": {Name: "r1", Bucket: "sub", Path: "/"},
		"/buckets/bb":    {Name: "r1", Bucket: "beside", Path: "/"},
	}})
	require.NoError(t, err)
	table.Content = content
	require.NoError(t, fs.filer.RemoteStorage.LoadRemoteStorageConfigurationsAndMapping(fs.filer))
	for _, dir := range []string{"/buckets", "/buckets/b", "/buckets/b/dir"} {
		store.entries[dir] = newDirectoryEntry(dir, 2)
	}
	store.entries["/buckets/b/dir/f"] = remoteOnlyFileEntry("/buckets/b/dir/f")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	fs.option.Host = pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)
	fs.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	fs.filer.EndMountsUnder = fs.endMountsUnder
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fs)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	return fs, client, func() []string {
		entry, err := fs.filer.FindEntry(context.Background(), util.JoinPath(filer.DirectoryEtcRemote, filer.REMOTE_STORAGE_MOUNT_FILE))
		require.NoError(t, err)
		mappings, err := filer.UnmarshalRemoteStorageMappings(entry.Content)
		require.NoError(t, err)
		return slices.Sorted(maps.Keys(mappings.Mappings))
	}
}

var allMounts = []string{"/buckets/b", "/buckets/b/sub", "/buckets/bb"}

func deleteFolder(t *testing.T, fs *FilerServer, dir, name string, isRecursive bool) *filer_pb.DeleteEntryResponse {
	resp, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsRecursive: isRecursive, IsDeleteData: true})
	require.NoError(t, err)
	return resp
}

func TestDeletedBucketIsUnmounted(t *testing.T) {
	fs, client, mounts := newBucketMountServer(t)
	end := fs.filer.EndMountsUnder
	fs.filer.EndMountsUnder = func(ctx context.Context, bucket util.FullPath) (*remote_pb.RemoteStorageLocation, error) {
		_, err := fs.filer.FindEntry(ctx, "/buckets/b/dir/f")
		require.NoError(t, err, "unmounted before anything is deleted")
		return end(ctx, bucket)
	}
	resp := deleteFolder(t, fs, "/buckets", "b", true)
	require.Empty(t, resp.Error)
	require.Equal(t, []string{"/buckets/bb"}, mounts())
	require.Empty(t, client.deletedPaths(), "the remote keeps its objects")
	_, err := fs.filer.FindEntry(context.Background(), "/buckets/b")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
	require.False(t, fs.filer.IsUnderRemoteMount("/buckets/b"))

	deleted := resp.MetadataEvent.EventNotification.OldEntry
	require.True(t, filer.IsMetadataOnlyDelete(deleted))
	require.Equal(t, "origin", filer.EndedMount(deleted).GetBucket(), "told with the deletion")
	require.Equal(t, int64(7), filer.EndedMount(deleted).GetMountedAtNs())
}

// A deletion of what is empty only ends the mount when it goes through.
func TestBucketThatIsNotEmptyStaysMounted(t *testing.T) {
	fs, _, mounts := newBucketMountServer(t)
	require.NotEmpty(t, deleteFolder(t, fs, "/buckets", "b", false).Error)
	require.Equal(t, allMounts, mounts())

	require.Empty(t, deleteFolder(t, fs, "/buckets/b", "dir", true).Error)
	require.Equal(t, allMounts, mounts(), "a folder in the bucket is none")

	resp := deleteFolder(t, fs, "/buckets", "b", false)
	require.Empty(t, resp.Error)
	require.Equal(t, []string{"/buckets/bb"}, mounts())
	require.Equal(t, "origin", filer.EndedMount(resp.MetadataEvent.EventNotification.OldEntry).GetBucket())
}

func TestBucketsDeletedWithTheirFolderAreUnmounted(t *testing.T) {
	fs, client, mounts := newBucketMountServer(t)
	require.Empty(t, deleteFolder(t, fs, "/", "buckets", true).Error)
	require.Equal(t, []string{"/buckets/bb"}, mounts(), "there is no such bucket")
	require.Empty(t, client.deletedPaths())
}

// The table that this filer has can be older than the one without the mount.
func TestDeletedBucketIsUnmountedBeforeTheTableArrives(t *testing.T) {
	fs, _, _ := newBucketMountServer(t)
	fs.filer.EndMountsUnder = func(context.Context, util.FullPath) (*remote_pb.RemoteStorageLocation, error) {
		return &remote_pb.RemoteStorageLocation{Name: "r1", Bucket: "origin", Path: "/"}, nil
	}
	require.Empty(t, deleteFolder(t, fs, "/buckets", "b", true).Error)
	require.False(t, fs.filer.IsUnderRemoteMount("/buckets/b/dir/f"))
	require.False(t, fs.filer.IsUnderRemoteMount("/buckets/b/sub/f"))
	require.True(t, fs.filer.IsUnderRemoteMount("/buckets/bb/f"))
}

// Nobody is told of a deletion that the unmount stops.
func TestBucketStaysWhenItCannotBeUnmounted(t *testing.T) {
	for name, tc := range map[string]struct {
		dir, name            string
		isRecursive, isEmpty bool
	}{
		"with what is in it": {dir: "/buckets", name: "b", isRecursive: true},
		"empty":              {dir: "/buckets", name: "b", isEmpty: true},
		"with its folder":    {dir: "/", name: "buckets", isRecursive: true},
	} {
		t.Run(name, func(t *testing.T) {
			fs, client, mounts := newBucketMountServer(t)
			if tc.isEmpty {
				require.Empty(t, deleteFolder(t, fs, "/buckets/b", "dir", true).Error)
			}
			fs.filer.EndMountsUnder = func(context.Context, util.FullPath) (*remote_pb.RemoteStorageLocation, error) {
				return nil, errors.New("no leader")
			}
			deletedBefore := client.deletedPaths()
			ctx, events := filer.WithMetadataEventSink(context.Background())
			err := fs.filer.DeleteEntryMetaAndData(ctx, util.JoinPath(tc.dir, tc.name), tc.isRecursive, false, true, false, nil, time.Time{})
			require.ErrorContains(t, err, "no leader")
			require.Nil(t, events.Last())
			require.Equal(t, allMounts, mounts())
			require.Equal(t, deletedBefore, client.deletedPaths())
			_, err = fs.filer.FindEntry(context.Background(), "/buckets/b")
			require.NoError(t, err)
			require.True(t, fs.filer.IsUnderRemoteMount("/buckets/b"))
		})
	}
}
