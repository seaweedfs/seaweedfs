package ec

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type volumeStatusServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	volumes map[uint32][2]uint64 // files and deleted files
}

const (
	miscountedVolume = 7 // its counts miss the live file its index has
	stalledVolume    = 8 // its status never comes
)

func (s *volumeStatusServer) VolumeStatus(ctx context.Context, req *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	if req.VolumeId == stalledVolume {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	counts, found := s.volumes[req.VolumeId]
	if !found {
		return nil, fmt.Errorf("not found volume id %d", req.VolumeId)
	}
	return &volume_server_pb.VolumeStatusResponse{FileCount: counts[0], FileDeletedCount: counts[1]}, nil
}

func (s *volumeStatusServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	index := needle_map.ToBytes(1, types.ToOffset(8), 10)
	index = append(index, needle_map.ToBytes(2, types.ToOffset(64), 10)...)
	index = append(index, needle_map.ToBytes(1, types.ToOffset(128), types.TombstoneFileSize)...)
	if req.VolumeId != miscountedVolume {
		index = append(index, needle_map.ToBytes(2, types.ToOffset(192), types.TombstoneFileSize)...)
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: index})
}

func TestExcludeEmptyVolumes(t *testing.T) {
	defer func(d time.Duration) { emptyCheckTimeout = d }(emptyCheckTimeout)
	emptyCheckTimeout = 2 * time.Second

	var locations []wdclient.Location
	for i, volumes := range []map[uint32][2]uint64{
		{1: {3, 1}, 2: {0, 0}, 3: {5, 5}, 4: {0, 0}, 5: {0, 0}, 7: {2, 2}},
		{1: {3, 1}, 2: {0, 0}, 3: {5, 5}, 4: {1, 0}, 7: {2, 2}},
	} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		grpcServer := grpc.NewServer()
		volume_server_pb.RegisterVolumeServerServer(grpcServer, &volumeStatusServer{volumes: volumes})
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
		locations = append(locations, wdclient.Location{Url: fmt.Sprintf("127.0.0.1:808%d", i), GrpcPort: lis.Addr().(*net.TCPAddr).Port})
	}
	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		GetVolumeLocations: func(vid uint32) ([]wdclient.Location, bool) {
			if vid == 6 {
				return nil, false
			}
			return locations, true
		},
	}

	for _, maxParallelization := range []int{1, 10} {
		var out strings.Builder
		got := ExcludeEmptyVolumes(env, &out, []needle.VolumeId{8, 7, 6, 5, 4, 3, 2, 1}, maxParallelization)
		// 4 has a file on one replica, 5 a replica that does not answer, and 6 no location
		if want := []needle.VolumeId{8, 7, 6, 5, 4, 1}; !slices.Equal(got, want) {
			t.Errorf("maxParallelization %d: kept %v, want %v", maxParallelization, got, want)
		}
		if want := "skip volume 3: it has no files to encode\nskip volume 2: it has no files to encode\n"; out.String() != want {
			t.Errorf("maxParallelization %d: printed %q, want %q", maxParallelization, out.String(), want)
		}
	}
}
