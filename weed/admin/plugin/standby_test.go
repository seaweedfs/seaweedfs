package plugin

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type helloStream struct {
	grpc.ServerStream
}

func (helloStream) Context() context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}})
}

func (helloStream) Send(*plugin_pb.AdminToWorkerMessage) error { return nil }
func (helloStream) Recv() (*plugin_pb.WorkerToAdminMessage, error) {
	return &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_Hello{Hello: &plugin_pb.WorkerHello{WorkerId: "worker-a"}}}, nil
}

func TestStandbyTurnsWorkersAway(t *testing.T) {
	r, err := New(Options{Scheduling: func() (bool, string) { return false, "admin server b" }})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Shutdown()
	err = r.WorkerStream(helloStream{})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "admin server b") {
		t.Fatalf("got %v", err)
	}
	if len(r.ListWorkers()) != 0 {
		t.Fatal("the worker was registered")
	}
}
