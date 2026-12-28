package ec

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// restartedVolumeServer is started again between the readonly mark of its volume
// and the encode: what is left of the mark then is what was persisted.
type restartedVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	readonly, readonlyAtEncode, encoded, deleted bool
	datSize                                      uint64
	statusErr                                    error
}

func (s *restartedVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{DatFileSize: s.datSize}, s.statusErr
}

func (s *restartedVolumeServer) VolumeDelete(context.Context, *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	s.deleted = true
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func (s *restartedVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.readonly = req.Persist
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *restartedVolumeServer) VolumeEcShardsGenerate(context.Context, *volume_server_pb.VolumeEcShardsGenerateRequest) (*volume_server_pb.VolumeEcShardsGenerateResponse, error) {
	s.encoded, s.readonlyAtEncode = true, s.readonly
	return &volume_server_pb.VolumeEcShardsGenerateResponse{}, nil
}

func (s *restartedVolumeServer) VolumeEcShardsMount(context.Context, *volume_server_pb.VolumeEcShardsMountRequest) (*volume_server_pb.VolumeEcShardsMountResponse, error) {
	return &volume_server_pb.VolumeEcShardsMountResponse{}, nil
}

func (s *restartedVolumeServer) VolumeEcShardsUnmount(context.Context, *volume_server_pb.VolumeEcShardsUnmountRequest) (*volume_server_pb.VolumeEcShardsUnmountResponse, error) {
	return &volume_server_pb.VolumeEcShardsUnmountResponse{}, nil
}

func (s *restartedVolumeServer) VolumeEcShardsDelete(context.Context, *volume_server_pb.VolumeEcShardsDeleteRequest) (*volume_server_pb.VolumeEcShardsDeleteResponse, error) {
	return &volume_server_pb.VolumeEcShardsDeleteResponse{FullTeardownDone: true}, nil
}

// A write the volume took after its server was started again would be in the
// original only, which is deleted at the end.
func TestEcEncodeKeepsTheVolumeReadonlyAcrossARestart(t *testing.T) {
	server := &restartedVolumeServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
	go grpcServer.Serve(lis)
	defer grpcServer.Stop()

	const url = "127.0.0.1:8080"
	grpcPort := uint32(lis.Addr().(*net.TCPAddr).Port)
	topology := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{{
		Id:       url,
		GrpcPort: grpcPort,
		DiskInfos: map[string]*master_pb.DiskInfo{"": {
			MaxVolumeCount: 10, VolumeCount: 1, FreeVolumeCount: 9,
			VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1}},
		}},
	}}}}}}}
	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		GetVolumeLocations: func(uint32) ([]wdclient.Location, bool) {
			return []wdclient.Location{{Url: url, GrpcPort: int(grpcPort)}}, true
		},
	}

	originals, volumeIds := &originalSizes{}, []needle.VolumeId{1}
	if _, err := doEcEncode(env, io.Discard, map[needle.VolumeId]string{1: ""}, volumeIds, 1, topology, originals); err != nil {
		t.Fatal(err)
	}
	if !server.encoded || !server.readonlyAtEncode {
		t.Errorf("encoded = %v, readonly then = %v; want a volume that takes no writes", server.encoded, server.readonlyAtEncode)
	}

	// whatever let a write in, the original that has it is not deleted
	locations, _ := volumeLocations(env, volumeIds)
	server.datSize += 8
	if err := doDeleteVolumesWithLocations(env, volumeIds, locations, originals, 1); err == nil || server.deleted {
		t.Errorf("error = %v, deleted = %v for an original that has grown; want an error and the volume kept", err, server.deleted)
	}
	server.datSize -= 8
	server.statusErr = status.Error(codes.Unavailable, "connection reset")
	if err := doDeleteVolumesWithLocations(env, volumeIds, locations, originals, 1); err == nil || server.deleted {
		t.Errorf("error = %v, deleted = %v for an original of unknown size; want an error and the volume kept", err, server.deleted)
	}
	server.statusErr = nil
	if err := doDeleteVolumesWithLocations(env, volumeIds, locations, originals, 1); err != nil || !server.deleted {
		t.Errorf("error = %v, deleted = %v for an unchanged original; want it deleted", err, server.deleted)
	}
}
