package ec

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// shardsOnlyVolumeServer was started again after it made the shards of its
// volume. It has loaded those, and the volume is only on its disk.
type shardsOnlyVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mounted, writable bool
}

func (s *shardsOnlyVolumeServer) ReadVolumeFileStatus(_ context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	if !s.mounted {
		return nil, fmt.Errorf("not found volume id %d", req.VolumeId)
	}
	return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeId: req.VolumeId}, nil
}

func (s *shardsOnlyVolumeServer) VolumeMount(context.Context, *volume_server_pb.VolumeMountRequest) (*volume_server_pb.VolumeMountResponse, error) {
	s.mounted = true
	return &volume_server_pb.VolumeMountResponse{}, nil
}

func (s *shardsOnlyVolumeServer) VolumeMarkWritable(_ context.Context, req *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	if !s.mounted {
		return nil, fmt.Errorf("volume %d not found", req.VolumeId)
	}
	s.writable = true
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *shardsOnlyVolumeServer) VolumeEcShardsUnmount(context.Context, *volume_server_pb.VolumeEcShardsUnmountRequest) (*volume_server_pb.VolumeEcShardsUnmountResponse, error) {
	return &volume_server_pb.VolumeEcShardsUnmountResponse{}, nil
}

func (s *shardsOnlyVolumeServer) VolumeEcShardsDelete(context.Context, *volume_server_pb.VolumeEcShardsDeleteRequest) (*volume_server_pb.VolumeEcShardsDeleteResponse, error) {
	return &volume_server_pb.VolumeEcShardsDeleteResponse{FullTeardownDone: true}, nil
}

// The rollback deletes the shards. Without them nothing on the server serves the
// volume, although its files are there. If the master knows another replica, it
// serves the volume, and why this one is not listed is not for the rollback to say.
// Servers that the master knows for the shards only do not have the volume.
func TestFailedEcEncodeBringsBackAVolumeItsServerDidNotLoad(t *testing.T) {
	const url, otherUrl = "127.0.0.1:8080", "127.0.0.1:8081"
	for _, otherHas := range []string{"nothing", "shards", "replica"} {
		t.Run("other server has "+otherHas, func(t *testing.T) {
			replicated := otherHas == "replica"
			start := func(server *shardsOnlyVolumeServer) uint32 {
				lis, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				grpcServer := grpc.NewServer()
				volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
				go grpcServer.Serve(lis)
				t.Cleanup(grpcServer.Stop)
				return uint32(lis.Addr().(*net.TCPAddr).Port)
			}
			server, other := &shardsOnlyVolumeServer{}, &shardsOnlyVolumeServer{mounted: replicated}
			nodes := []*master_pb.DataNodeInfo{{Id: url, GrpcPort: start(server)}}
			before := []wdclient.Location{{Url: url, GrpcPort: int(nodes[0].GrpcPort)}}
			var now []wdclient.Location // what the master knows after the restart
			if otherHas != "nothing" {
				nodes = append(nodes, &master_pb.DataNodeInfo{Id: otherUrl, GrpcPort: start(other)})
				now = []wdclient.Location{{Url: otherUrl, GrpcPort: int(nodes[1].GrpcPort)}}
			}
			if replicated {
				nodes[1].DiskInfos = map[string]*master_pb.DiskInfo{"": {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1}}}}
				before = append(before, now...)
			}
			env := &Env{
				GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				FetchTopology: func(time.Duration) (*master_pb.TopologyInfo, uint64, error) {
					return &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: nodes}}}}}, 1024, nil
				},
				GetVolumeLocations: func(uint32) ([]wdclient.Location, bool) { return now, len(now) > 0 },
			}

			rollbackFailedEcEncode(env, io.Discard, []needle.VolumeId{1}, map[needle.VolumeId]string{1: ""}, map[needle.VolumeId][]wdclient.Location{1: before}, 1)

			if server.mounted == replicated || server.writable == replicated {
				t.Errorf("mounted = %v, writable = %v; want both %v", server.mounted, server.writable, !replicated)
			}
			if other.writable != replicated {
				t.Errorf("the other server: writable = %v, want %v", other.writable, replicated)
			}
		})
	}
}
