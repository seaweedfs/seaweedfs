package sub_client

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type refusingBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
}

func (refusingBroker) SubscribeMessage(mq_pb.SeaweedMessaging_SubscribeMessageServer) error {
	return errors.New("read position of consumer group")
}

// An ack taken by a subscription that failed is lost to the one that follows it.
func TestFailedSubscriptionTakesNoAcks(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, refusingBroker{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	acks := make(chan KeyedTimestamp)
	sub := NewTopicSubscriber(t.Context(), nil, &SubscriberConfiguration{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, &ContentConfiguration{Topic: topic.NewTopic("test", "t")}, acks)
	assigned := &mq_pb.BrokerPartitionAssignment{
		Partition:    &schema_pb.Partition{RingSize: 2520, RangeStop: 2520},
		LeaderBroker: listener.Addr().String(),
	}
	if err := sub.onEachPartition(assigned, make(chan struct{}), nil); err == nil {
		t.Fatal("the subscription did not fail")
	}
	time.Sleep(100 * time.Millisecond) // for its ack sender to end
	select {
	case acks <- KeyedTimestamp{TsNs: 1}:
		t.Fatal("the failed subscription took an ack")
	case <-time.After(100 * time.Millisecond):
	}
}
