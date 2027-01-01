package weed_server

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// bucketNamesMaster keeps bucket names without raft.
type bucketNamesMaster struct {
	master_pb.UnimplementedSeaweedServer
	mu    sync.Mutex
	names topology.BucketNames
}

func (m *bucketNamesMaster) KeepConnected(stream grpc.BidiStreamingServer[master_pb.KeepConnectedRequest, master_pb.KeepConnectedResponse]) error {
	return (&reuseManifestMaster{}).KeepConnected(stream)
}

func (m *bucketNamesMaster) ListBucketNames(_ context.Context, req *master_pb.ListBucketNamesRequest) (*master_pb.ListBucketNamesResponse, error) {
	return &master_pb.ListBucketNamesResponse{Names: toBucketNamesPb(m.names.Get(req.Buckets...))}, nil
}

func (m *bucketNamesMaster) UpdateBucketNames(_ context.Context, req *master_pb.UpdateBucketNamesRequest) (*master_pb.UpdateBucketNamesResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change := &topology.BucketNamesChange{TableVersion: m.names.Version()}
	for _, release := range req.Releases {
		change.Releases = append(change.Releases, fromBucketNamePb(release))
	}
	resp := &master_pb.UpdateBucketNamesResponse{}
	for _, claim := range req.Claims {
		change.Claims = append(change.Claims, fromBucketNamePb(claim))
	}
	m.names.Apply(change)
	for _, claim := range req.Claims {
		resp.Names = append(resp.Names, toBucketNamesPb(m.names.Get(claim.Bucket))...)
	}
	return resp, nil
}

func TestNamesWithoutABucketAreReleased(t *testing.T) {
	ctx := context.Background()
	master := &bucketNamesMaster{}
	fs := newShardTestFiler(t, startFakeMasterServerForLeaderLookup(t, master))
	claim := func(bucket string) {
		require.NoError(t, fs.claimBucketName(ctx, bucket))
	}
	release := func(before time.Time) {
		require.NoError(t, fs.releaseUnusedBucketNames(ctx, before))
	}
	start := time.Now()

	claim("made")
	require.NoError(t, fs.filer.Store.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/made", Attr: filer.Attr{Mode: os.ModeDir | 0755}}))
	claim("failed")
	release(start)
	require.Len(t, master.names.Get(), 2, "the bucket may still be on its way")

	// another filer of the group makes it meanwhile
	claim("retried")
	_, err := master.UpdateBucketNames(ctx, &master_pb.UpdateBucketNamesRequest{Claims: []*master_pb.BucketName{{Bucket: "retried"}}})
	require.NoError(t, err)

	release(time.Now())
	require.Empty(t, master.names.Get("failed"))
	require.Len(t, master.names.Get("made"), 1)
	require.Len(t, master.names.Get("retried"), 1, "a later claim has the name")
	fs.claimedBucketNames.Range(func(bucket, _ any) bool {
		t.Errorf("%v is still looked after", bucket)
		return true
	})

	// a file is no bucket
	claim("file")
	require.NoError(t, fs.filer.Store.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/file", Attr: filer.Attr{Mode: 0644}}))
	release(time.Now())
	require.Empty(t, master.names.Get("file"))

	// a deletion that could not give the name back
	claim("deleted")
	deleted := fs.holdBucketName(ctx, "deleted")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	deleted(canceled)
	require.Len(t, master.names.Get("deleted"), 1)
	release(time.Now())
	require.Empty(t, master.names.Get("deleted"))

	// a deletion decides about the name itself
	claim("kept")
	fs.holdBucketName(ctx, "kept")
	release(time.Now())
	require.Len(t, master.names.Get("kept"), 1, "its collection may still be there")
}
