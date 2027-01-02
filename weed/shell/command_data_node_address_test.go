package shell

import (
	"context"
	"io"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

type statusVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (statusVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{FileCount: 3}, nil
}

func TestCommandsDialAVolumeServerStartedWithAnId(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(srv, statusVolumeServer{})
	go srv.Serve(lis)
	defer srv.Stop()
	pb.InvalidateGrpcConnection(lis.Addr().String())

	dn := nodeWithId("no-such-host.invalid", "127.0.0.1:8080")
	dn.GrpcPort = uint32(lis.Addr().(*net.TCPAddr).Port)
	dn.DiskInfos = map[string]*master_pb.DiskInfo{"": {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1, RemoteStorageName: "s3.default"}}}}
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{dn}}}}}}
	env := &CommandEnv{option: &ShellOptions{GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}}
	want := pb.NewServerAddressFromDataNode(dn)

	// volume.check.disk and cluster.status
	if files, _, err := (&volumeCheckDisk{commandEnv: env}).getVolumeStatusFileCount(1, dn); err != nil || files != 3 {
		t.Errorf("volume.check.disk counts %d files, %v", files, err)
	}
	status := &ClusterStatusPrinter{writer: io.Discard, topology: topo, maxParallelization: 1}
	if err := status.loadFileStats(env); err != nil {
		t.Errorf("cluster.status: %v", err)
	}

	uploads, _, _ := collectVolumeTierUploadLocations(topo, 1, "", io.Discard)
	if got := uploads[0].ServerAddress(); got != want || tierUploadSources(topo)[1] != uploads[0].Url {
		t.Errorf("volume.tier.upload dials %s and plans %s, want %s", got, tierUploadSources(topo)[1], want)
	}
	tiered, _ := collectVolumeTierCompactLocations(topo, 1, "")
	one, _, _ := findRemoteVolumeInTopology(topo, 1, "")
	all, _ := collectRemoteVolumesWithInfo(topo, "")
	if got := tiered[0].ServerAddress(); got != want || one.serverAddress != want || len(all) != 1 || all[0].serverAddress != want {
		t.Errorf("volume.tier.compact dials %s, %s and %v, want %s", got, one.serverAddress, all, want)
	}
}
