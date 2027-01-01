package weed_server

import (
	"context"
	"errors"
	"maps"
	"net"
	"slices"
	"testing"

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
	require.Equal(t, "origin", filer.EndedMount(deleted).GetBucket())
	require.Equal(t, int64(7), filer.EndedMount(deleted).GetMountedAtNs())
}

// A deletion of what is empty only ends the mount when it goes through.
func TestBucketThatIsNotEmptyStaysMounted(t *testing.T) {
	fs, _, mounts := newBucketMountServer(t)
	require.NotEmpty(t, deleteFolder(t, fs, "/buckets", "b", false).Error)
	require.Equal(t, allMounts, mounts())

	require.Empty(t, deleteFolder(t, fs, "/buckets/b", "dir", true).Error)
	require.Equal(t, allMounts, mounts(), "a folder in the bucket is none")

	require.Empty(t, deleteFolder(t, fs, "/buckets", "b", false).Error)
	require.Equal(t, []string{"/buckets/bb"}, mounts())
}

func TestBucketStaysWhenItCannotBeUnmounted(t *testing.T) {
	fs, client, mounts := newBucketMountServer(t)
	fs.filer.EndMountsUnder = func(context.Context, util.FullPath) (*remote_pb.RemoteStorageLocation, error) {
		return nil, errors.New("no leader")
	}
	require.Contains(t, deleteFolder(t, fs, "/buckets", "b", true).Error, "no leader")
	require.Equal(t, allMounts, mounts())
	require.Empty(t, client.deletedPaths())
	_, err := fs.filer.FindEntry(context.Background(), "/buckets/b/dir/f")
	require.NoError(t, err)
}
