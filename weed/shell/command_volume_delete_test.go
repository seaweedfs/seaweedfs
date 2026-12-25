package shell

import (
	"context"
	"errors"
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
	stall bool
}

func (m *volumeDeleteTestMaster) VolumeList(ctx context.Context, _ *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	if m.stall {
		// bounded, so that stopping the server never waits on this call
		select {
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
		}
		return nil, errors.New("no listing")
	}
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

	// a listing names the remote backend of a copy, and never its key
	holding := func(id string, grpcPort int, backend string) *master_pb.DataNodeInfo {
		volume := &master_pb.VolumeInformationMessage{Id: 7, RemoteStorageName: backend}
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
		{"only copy", []*master_pb.DataNodeInfo{holding(self, port, "s3.default")}, false},
		{"same backend", []*master_pb.DataNodeInfo{holding(self, port, "s3.default"), holding("127.0.0.2:8080", 18080, "s3.default")}, true},
		{"other backend", []*master_pb.DataNodeInfo{holding(self, port, "s3.default"), holding("127.0.0.2:8080", 18080, "s3.other")}, false},
		{"other copy is local", []*master_pb.DataNodeInfo{holding(self, port, "s3.default"), holding("127.0.0.2:8080", 18080, "")}, false},
		{"node not listed", []*master_pb.DataNodeInfo{holding("127.0.0.2:8080", 18080, "s3.default")}, true},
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

func TestVolumeDeleteTimeoutCoversTheTopologyRequest(t *testing.T) {
	master := startFakeDiscoveryMaster(t, &volumeDeleteTestMaster{stall: true})
	commandEnv, cancel := discoveryEnv(master, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	done := make(chan error, 1)
	go func() {
		done <- (&commandVolumeDelete{}).Do([]string{"-node", "127.0.0.1:1", "-volumeId", "7", "-timeout", "1s"}, commandEnv, io.Discard)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Error("expected the timeout to fail the command")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("volume.delete outlived its -timeout")
	}
}
