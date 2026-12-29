package operation

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type chunkAssignRecorder struct {
	master_pb.UnimplementedSeaweedServer
	request atomic.Pointer[master_pb.AssignRequest]
}

func (s *chunkAssignRecorder) Assign(_ context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	s.request.Store(req)
	// Stop before the upload needs a volume server.
	return nil, status.Error(codes.InvalidArgument, "recorded assignment")
}

func TestFilePartUploadKeepsChunkDataCenter(t *testing.T) {
	master := &chunkAssignRecorder{}
	addr := startFakeServer(t, master)
	part := FilePart{FileSize: (1 << 20) + 1, Pref: StoragePreference{DataCenter: "dc1"}}
	_, err := part.Upload(1, func(context.Context) pb.ServerAddress { return addr }, false, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
	req := master.request.Load()
	if req == nil || req.Count != 2 {
		t.Fatalf("expected one batch assignment for two chunks, got %v (upload error: %v)", req, err)
	}
	if req.DataCenter != part.Pref.DataCenter {
		t.Fatalf("chunk assignment data center = %q, want %q", req.DataCenter, part.Pref.DataCenter)
	}
}

func TestFilePartUploadSplitsIntoFullChunks(t *testing.T) {
	for _, tc := range []struct {
		size int64
		want uint64
	}{
		{1<<20 + 1, 2},
		{2 << 20, 2},
		{2<<20 + 1, 3},
	} {
		master := &chunkAssignRecorder{}
		addr := startFakeServer(t, master)
		part := FilePart{FileSize: tc.size, Pref: StoragePreference{DataCenter: "dc1"}}
		_, err := part.Upload(1, func(context.Context) pb.ServerAddress { return addr }, false, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if req := master.request.Load(); req == nil || req.Count != tc.want {
			t.Errorf("%d bytes in 1 MB chunks: got assignment %v, want %d chunks (upload error: %v)", tc.size, req, tc.want, err)
		}
	}
}
