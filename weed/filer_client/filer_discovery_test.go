package filer_client

import (
	"context"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type listingMaster struct {
	master_pb.UnimplementedSeaweedServer
	filers []string // changed only between calls
}

func (m *listingMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	for _, filer := range m.filers {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: filer})
	}
	return resp, nil
}

func TestFilerDiscoveryKeepsTheKnownFilersWhenNoneAreNamed(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	master := &listingMaster{filers: []string{"127.0.0.1:1"}}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, master)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	address := pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
	discovery := NewFilerDiscoveryService([]pb.ServerAddress{address}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	expect := func(when, want string) {
		t.Helper()
		discovery.refreshFilers()
		if got := discovery.GetFilers(); len(got) != 1 || string(got[0]) != want {
			t.Errorf("%s: got filers %v, want %s", when, got, want)
		}
	}
	expect("first", "127.0.0.1:1")
	master.filers = []string{"127.0.0.1:2"}
	expect("another filer", "127.0.0.1:2")
	master.filers = nil
	expect("a master that just restarted", "127.0.0.1:2")
	server.Stop()
	expect("no master", "127.0.0.1:2")
}
