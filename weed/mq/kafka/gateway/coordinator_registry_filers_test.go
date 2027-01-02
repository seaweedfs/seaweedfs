package gateway

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// replacedFilerMaster lists a filer that is gone to the first caller, and then the one that replaced it.
type replacedFilerMaster struct {
	master_pb.UnimplementedSeaweedServer
	gone, live string
	calls      atomic.Int32
}

func (m *replacedFilerMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	address := m.live
	if m.calls.Add(1) == 1 {
		address = m.gone
	}
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{Address: address}}}, nil
}

type grantingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (grantingFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner, Generation: 1}, nil
}

func (grantingFiler) DistributedUnlock(context.Context, *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	return &filer_pb.UnlockResponse{}, nil
}

func serveGrpc(t *testing.T, register func(*grpc.Server)) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	register(server)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
}

// The filer the lock client was made with is gone for good: a leader is still elected.
func TestCoordinatorLeaderIsElectedByTheFilersThatRun(t *testing.T) {
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gone.Close()
	filer := serveGrpc(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, grantingFiler{}) })
	master := serveGrpc(t, func(s *grpc.Server) {
		master_pb.RegisterSeaweedServer(s, &replacedFilerMaster{
			gone: string(pb.NewServerAddress("127.0.0.1", 2, gone.Addr().(*net.TCPAddr).Port)),
			live: string(filer),
		})
	})

	registry := NewCoordinatorRegistry("gateway:9092", []pb.ServerAddress{master}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err := registry.Start(); err != nil {
		t.Fatal(err)
	}
	defer registry.Stop()
	for deadline := time.Now().Add(15 * time.Second); !registry.IsLeader(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader while a filer runs")
		}
	}
}
