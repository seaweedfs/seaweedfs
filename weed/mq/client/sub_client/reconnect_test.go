package sub_client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// reconnectBroker assigns its partition on every coordinator stream.
type reconnectBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	address       string
	acks          chan *mq_pb.SubscriberToSubCoordinatorRequest
	dropStream    chan struct{}
	endPartition  chan struct{}
	subscriptions atomic.Int32
}

func (b *reconnectBroker) FindBrokerLeader(context.Context, *mq_pb.FindBrokerLeaderRequest) (*mq_pb.FindBrokerLeaderResponse, error) {
	return &mq_pb.FindBrokerLeaderResponse{Broker: b.address}, nil
}

func (b *reconnectBroker) SubscriberToSubCoordinator(stream mq_pb.SeaweedMessaging_SubscriberToSubCoordinatorServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&mq_pb.SubscriberToSubCoordinatorResponse{Message: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment_{
		Assignment: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment{PartitionAssignment: &mq_pb.BrokerPartitionAssignment{
			Partition: &schema_pb.Partition{RingSize: 1024, RangeStop: 1024}, LeaderBroker: b.address,
		}},
	}}); err != nil {
		return err
	}
	go func() {
		for {
			ack, err := stream.Recv()
			if err != nil {
				return
			}
			b.acks <- ack
		}
	}()
	select {
	case <-b.dropStream:
	case <-stream.Context().Done():
	}
	return nil
}

func (b *reconnectBroker) SubscribeMessage(stream mq_pb.SeaweedMessaging_SubscribeMessageServer) error {
	b.subscriptions.Add(1)
	select {
	case <-b.endPartition:
	case <-stream.Context().Done():
	}
	return nil
}

// A partition that is assigned again after a reconnect is still processed once, and
// is given back when that ends.
func TestReconnectKeepsTheProcessorOfAPartition(t *testing.T) {
	for _, maxPartitionCount := range []int32{1, 2} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		broker := &reconnectBroker{
			address:      listener.Addr().String(),
			acks:         make(chan *mq_pb.SubscriberToSubCoordinatorRequest, 10),
			dropStream:   make(chan struct{}),
			endPartition: make(chan struct{}),
		}
		server := grpc.NewServer()
		mq_pb.RegisterSeaweedMessagingServer(server, broker)
		go server.Serve(listener)
		t.Cleanup(server.Stop)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		sub := NewTopicSubscriber(ctx, []string{broker.address}, &SubscriberConfiguration{
			ConsumerGroup: "g", ConsumerGroupInstanceId: "1", MaxPartitionCount: maxPartitionCount, SlidingWindowSize: 1,
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		}, &ContentConfiguration{Topic: topic.NewTopic("test", "t")}, make(chan KeyedTimestamp))
		go sub.Subscribe()

		nextAck := func(what string) *mq_pb.SubscriberToSubCoordinatorRequest {
			t.Helper()
			select {
			case ack := <-broker.acks:
				return ack
			case <-time.After(10 * time.Second):
				t.Fatalf("max %d: no ack of %s", maxPartitionCount, what)
				return nil
			}
		}
		if ack := nextAck("the assignment"); ack.GetAckAssignment() == nil {
			t.Fatalf("unexpected ack %v", ack)
		}
		broker.dropStream <- struct{}{}
		if ack := nextAck("the assignment after the reconnect"); ack.GetAckAssignment() == nil {
			t.Fatalf("unexpected ack %v", ack)
		}
		close(broker.endPartition)
		if ack := nextAck("the end"); ack.GetAckUnAssignment() == nil {
			t.Fatalf("unexpected ack %v", ack)
		}
		if n := broker.subscriptions.Load(); n != 1 {
			t.Errorf("max %d: the partition was processed %d times", maxPartitionCount, n)
		}
	}
}
