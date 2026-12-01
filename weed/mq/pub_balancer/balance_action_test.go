package pub_balancer

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type assignRecorder struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	name     string
	mu       *sync.Mutex
	requests *[]string
	epochs   map[string]int64
}

func (r *assignRecorder) AssignTopicPartitions(_ context.Context, req *mq_pb.AssignTopicPartitionsRequest) (*mq_pb.AssignTopicPartitionsResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kind := "lead"
	if req.IsDraining {
		kind = "drain"
	}
	*r.requests = append(*r.requests, kind+" "+r.name)
	r.epochs[kind+" "+r.name] = req.BrokerPartitionAssignments[0].Epoch
	return &mq_pb.AssignTopicPartitionsResponse{}, nil
}

func startAssignRecorder(t *testing.T, r *assignRecorder) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, r)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// The source drains before the target leads at the move's epoch, so the target's
// fence does not refuse the source's last flush.
func TestMoveDrainsTheSourceBeforeTheTargetLeads(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	epochs := map[string]int64{}
	source := startAssignRecorder(t, &assignRecorder{name: "source", mu: &mu, requests: &requests, epochs: epochs})
	target := startAssignRecorder(t, &assignRecorder{name: "target", mu: &mu, requests: &requests, epochs: epochs})

	balancer := NewPubBalancer()
	balancer.Brokers.Set(source, NewBrokerStats())
	balancer.Brokers.Set(target, NewBrokerStats())
	move := &BalanceActionMove{
		TopicPartition: topic.TopicPartition{Topic: topic.NewTopic("test", "t"), Partition: topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1}},
		SourceBroker:   source,
		TargetBroker:   target,
		Epoch:          4,
	}
	if err := balancer.ExecuteBalanceActionMove(move, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 2 || requests[0] != "drain source" || requests[1] != "lead target" {
		t.Errorf("requests %v, want the source drained before the target leads", requests)
	}
	if epochs["lead target"] != 4 {
		t.Errorf("target assigned at epoch %d, want 4", epochs["lead target"])
	}
}
