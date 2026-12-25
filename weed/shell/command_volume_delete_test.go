package shell

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"google.golang.org/grpc"
)

type volumeDeleteTestMaster struct {
	fakeDiscoveryServer
	nodes []*master_pb.DataNodeInfo
}

func (m *volumeDeleteTestMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: m.nodes}},
	}}}}, nil
}

type volumeDeleteTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu       sync.Mutex
	requests []*volume_server_pb.VolumeDeleteRequest
}

func (s *volumeDeleteTestVolumeServer) VolumeDelete(_ context.Context, req *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func TestVolumeDeleteKeepsARemoteObjectAnotherCopyUses(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	volumeServer := &volumeDeleteTestVolumeServer{}
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, volumeServer)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	port := lis.Addr().(*net.TCPAddr).Port
	nodeAddress := fmt.Sprintf("127.0.0.1:%d.%d", port, port)

	holding := func(id string, grpcPort int, key string) *master_pb.DataNodeInfo {
		volume := &master_pb.VolumeInformationMessage{Id: 7}
		if key != "" {
			volume.RemoteStorageName, volume.RemoteStorageKey = "s3.default", key
		}
		return &master_pb.DataNodeInfo{Id: id, GrpcPort: uint32(grpcPort), DiskInfos: map[string]*master_pb.DiskInfo{
			"": {VolumeInfos: []*master_pb.VolumeInformationMessage{volume}},
		}}
	}
	self := fmt.Sprintf("127.0.0.1:%d", port)

	for _, tt := range []struct {
		name           string
		nodes          []*master_pb.DataNodeInfo
		keepRemoteData bool
	}{
		{"only copy", []*master_pb.DataNodeInfo{holding(self, port, "a")}, false},
		{"shared object", []*master_pb.DataNodeInfo{holding(self, port, "a"), holding("127.0.0.2:8080", 18080, "a")}, true},
		{"own object", []*master_pb.DataNodeInfo{holding(self, port, "a"), holding("127.0.0.2:8080", 18080, "b")}, false},
		{"other copy is local", []*master_pb.DataNodeInfo{holding(self, port, "a"), holding("127.0.0.2:8080", 18080, "")}, false},
		{"node not listed", []*master_pb.DataNodeInfo{holding("127.0.0.2:8080", 18080, "a")}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			master := startFakeDiscoveryMaster(t, &volumeDeleteTestMaster{nodes: tt.nodes})
			commandEnv, cancel := discoveryEnv(master, 10*time.Second)
			defer cancel()
			commandEnv.noLock = true
			volumeServer.requests = nil

			err := (&commandVolumeDelete{}).Do([]string{"-node", nodeAddress, "-volumeId", "7"}, commandEnv, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if len(volumeServer.requests) != 1 || volumeServer.requests[0].KeepRemoteData != tt.keepRemoteData {
				t.Errorf("delete requests %v, want one with keepRemoteData=%v", volumeServer.requests, tt.keepRemoteData)
			}
		})
	}
}
