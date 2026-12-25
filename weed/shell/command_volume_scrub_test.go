package shell

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"google.golang.org/grpc"
)

func TestVolumeServerAddressesUseRegisteredGrpcPort(t *testing.T) {
	dataNodes := []*master_pb.DataNodeInfo{
		{Id: "10.0.0.1:8080", Address: "10.0.0.1:8080", GrpcPort: 18080},
		{Id: "10.0.0.2:7000", Address: "10.0.0.2:7000", GrpcPort: 7500},
		{Id: "10.0.0.3:8081"},
	}
	tests := []struct {
		nodes    string
		wantGrpc []string
	}{
		{"", []string{"10.0.0.1:18080", "10.0.0.2:7500", "10.0.0.3:18081"}},
		{"10.0.0.2:7000", []string{"10.0.0.2:7500"}},
		{" 10.0.0.2:7000 ,,10.0.0.1:8080", []string{"10.0.0.2:7500", "10.0.0.1:18080"}},
		{"10.0.0.9:7000.7600", []string{"10.0.0.9:7600"}},
		{"10.0.0.2:7000.7600", []string{"10.0.0.2:7600"}},
	}
	for _, tt := range tests {
		var gotGrpc []string
		for _, addr := range volumeServerAddresses(dataNodes, tt.nodes) {
			gotGrpc = append(gotGrpc, addr.ToGrpcAddress())
		}
		if !reflect.DeepEqual(gotGrpc, tt.wantGrpc) {
			t.Errorf("volumeServerAddresses(%q) dials %v, want %v", tt.nodes, gotGrpc, tt.wantGrpc)
		}
	}
}

func TestEveryNodeNamesGrpcPort(t *testing.T) {
	tests := []struct {
		nodes string
		want  bool
	}{
		{"10.0.0.9:7000.7600", true},
		{" 10.0.0.9:7000.7600 ,,[::1]:8080.18080", true},
		{"10.0.0.9:7000.7600,10.0.0.2:7000", false},
		{"10.0.0.2:7000", false},
		{"volume.example.com", false},
		{"volume.example.com:8080", false},
	}
	for _, tt := range tests {
		if got := everyNodeNamesGrpcPort(tt.nodes); got != tt.want {
			t.Errorf("everyNodeNamesGrpcPort(%q) = %v, want %v", tt.nodes, got, tt.want)
		}
	}
}

type scrubTestMaster struct {
	fakeDiscoveryServer
	nodes []*master_pb.DataNodeInfo
}

func (m *scrubTestMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: m.nodes}},
	}}}}, nil
}

// scrubTestVolumeServer fails a scrub naming a volume it lacks, as a volume
// server does.
type scrubTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	vid uint32

	mu       sync.Mutex
	received [][]uint32
}

// takeReceived returns the ids of each request since the last call.
func (s *scrubTestVolumeServer) takeReceived() (received [][]uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	received, s.received = s.received, nil
	return
}

func (s *scrubTestVolumeServer) check(vids []uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.received = append(s.received, vids)
	if slices.ContainsFunc(vids, func(vid uint32) bool { return vid != s.vid }) {
		return fmt.Errorf("volume id not found in %v", vids)
	}
	return nil
}

func (s *scrubTestVolumeServer) ScrubVolume(_ context.Context, req *volume_server_pb.ScrubVolumeRequest) (*volume_server_pb.ScrubVolumeResponse, error) {
	return &volume_server_pb.ScrubVolumeResponse{TotalVolumes: 1}, s.check(req.VolumeIds)
}

func (s *scrubTestVolumeServer) ScrubEcVolume(_ context.Context, req *volume_server_pb.ScrubEcVolumeRequest) (*volume_server_pb.ScrubEcVolumeResponse, error) {
	return &volume_server_pb.ScrubEcVolumeResponse{TotalVolumes: 1}, s.check(req.VolumeIds)
}

func TestScrubAsksEachServerOnlyForTheVolumesItHolds(t *testing.T) {
	var nodes []*master_pb.DataNodeInfo
	var servers []*scrubTestVolumeServer
	for _, vid := range []uint32{1, 2} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		grpcServer := grpc.NewServer()
		servers = append(servers, &scrubTestVolumeServer{vid: vid})
		volume_server_pb.RegisterVolumeServerServer(grpcServer, servers[len(servers)-1])
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
		pb.InvalidateGrpcConnection(lis.Addr().String())
		port := lis.Addr().(*net.TCPAddr).Port
		nodes = append(nodes, &master_pb.DataNodeInfo{
			Id:       fmt.Sprintf("127.0.0.1:%d", port),
			GrpcPort: uint32(port),
			DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:  []*master_pb.VolumeInformationMessage{{Id: vid}},
				EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: vid}},
			}},
		})
	}
	master := startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes})
	commandEnv, cancel := discoveryEnv(master, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	for _, c := range []command{&commandVolumeScrub{}, &commandEcVolumeScrub{}} {
		for _, tc := range []struct {
			volumeIds string
			want      string
			received  []string
		}{
			{"1", "1 volumes on 1 nodes", []string{"[[1]]", "[]"}},
			{"1,2", "2 volumes on 2 nodes", []string{"[[1]]", "[[2]]"}},
		} {
			var output bytes.Buffer
			if err := c.Do([]string{"-volumeId", tc.volumeIds}, commandEnv, &output); err != nil {
				t.Errorf("%s -volumeId %s: %v", c.Name(), tc.volumeIds, err)
			} else if !strings.Contains(output.String(), tc.want) {
				t.Errorf("%s -volumeId %s printed %q, want %q", c.Name(), tc.volumeIds, output.String(), tc.want)
			}
			for i, server := range servers {
				if got := fmt.Sprint(server.takeReceived()); got != tc.received[i] {
					t.Errorf("%s -volumeId %s: server of volume %d received %s, want %s", c.Name(), tc.volumeIds, server.vid, got, tc.received[i])
				}
			}
		}
		err := c.Do([]string{"-volumeId", "1,9"}, commandEnv, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "not found on master: [9]") {
			t.Errorf("%s -volumeId 1,9: %v, want volume 9 reported as not found", c.Name(), err)
		}
		if err := c.Do([]string{"-volumeId", " , "}, commandEnv, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no volume ID") {
			t.Errorf("%s -volumeId ' , ': %v, want it refused", c.Name(), err)
		}
		for _, server := range servers {
			if got := server.takeReceived(); len(got) != 0 {
				t.Errorf("%s: a refused command scrubbed volume server %d: %v", c.Name(), server.vid, got)
			}
		}
	}
}
