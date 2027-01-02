package integration

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
)

// nodesMaster leads, and lists one broker and the filers it holds.
type nodesMaster struct {
	master_pb.UnimplementedSeaweedServer
	address pb.ServerAddress
	broker  string
	filers  atomic.Pointer[[]string]
}

func (m *nodesMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation: &master_pb.VolumeLocation{Leader: string(m.address)},
	}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (m *nodesMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	addresses := []string{m.broker}
	if req.ClientType == cluster.FilerType {
		addresses = *m.filers.Load()
	}
	resp := &master_pb.ListClusterNodesResponse{}
	for _, address := range addresses {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address})
	}
	return resp, nil
}

func (b *topicBroker) FindBrokerLeader(context.Context, *mq_pb.FindBrokerLeaderRequest) (*mq_pb.FindBrokerLeaderResponse, error) {
	return &mq_pb.FindBrokerLeaderResponse{}, nil
}

// Filers that replaced the ones the gateway started with are used for the offsets and topics.
func TestGatewayFollowsTheFilers(t *testing.T) {
	interval := nodeRefreshInterval
	nodeRefreshInterval = 20 * time.Millisecond
	defer func() { nodeRefreshInterval = interval }()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	broker, _ := startTopicBroker(t, 1)
	master := &nodesMaster{address: pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", port, port)), broker: broker}
	list := func(filers ...string) { master.filers.Store(&filers) }
	list("127.0.0.1:1")
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, master)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	h, err := NewSeaweedMQBrokerHandler(string(master.address), "", "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	getFilers := h.GetFilerClientAccessor().GetFilers
	if got := getFilers(); len(got) != 1 || got[0] != "127.0.0.1:1" {
		t.Fatalf("got filers %v at the start", got)
	}

	list("127.0.0.1:2")
	deadline := time.Now().Add(5 * time.Second)
	for got := getFilers(); len(got) != 1 || got[0] != "127.0.0.1:2"; got = getFilers() {
		if time.Now().After(deadline) {
			t.Fatalf("got filers %v, want the one that replaced the first", got)
		}
		time.Sleep(10 * time.Millisecond)
	}

	list() // as masters do that just restarted
	time.Sleep(10 * nodeRefreshInterval)
	if got := getFilers(); len(got) != 1 || got[0] != "127.0.0.1:2" {
		t.Errorf("got filers %v when the masters list none, want the known one", got)
	}
}
