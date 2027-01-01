package sub_client

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const messagesPerPartition = 20

// ackingBroker sends each partition its messages and reports the acks it gets for them.
type ackingBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	acked chan string
}

func (b *ackingBroker) SubscribeMessage(stream mq_pb.SeaweedMessaging_SubscribeMessageServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	partition := req.GetInit().PartitionOffset.Partition.RangeStart
	for i := range messagesPerPartition {
		if err := stream.Send(&mq_pb.SubscribeMessageResponse{Message: &mq_pb.SubscribeMessageResponse_Data{
			Data: &mq_pb.DataMessage{Key: fmt.Appendf(nil, "%d/%d", partition, i), TsNs: int64(i + 1)},
		}}); err != nil {
			return err
		}
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		b.acked <- fmt.Sprintf("%s to %d", req.GetAck().GetKey(), partition)
	}
}

func startTestBroker(t *testing.T, broker mq_pb.SeaweedMessagingServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, broker)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// A broker ignores an ack for a message of another partition.
func TestMessagesAreAckedToTheirPartition(t *testing.T) {
	broker := &ackingBroker{acked: make(chan string, 2*messagesPerPartition)}
	address := startTestBroker(t, broker)
	sub := NewTopicSubscriber(t.Context(), nil, &SubscriberConfiguration{
		GrpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		MaxPartitionCount: 2,
		SlidingWindowSize: 4,
	}, &ContentConfiguration{Topic: topic.NewTopic("test", "t")}, make(chan KeyedTimestamp, 1024))
	want := map[string]bool{}
	for _, start := range []int32{0, 1260} {
		sub.brokerPartitionAssignmentChan <- &mq_pb.SubscriberToSubCoordinatorResponse{Message: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment_{
			Assignment: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment{PartitionAssignment: &mq_pb.BrokerPartitionAssignment{
				Partition:    &schema_pb.Partition{RingSize: 2520, RangeStart: start, RangeStop: start + 1260},
				LeaderBroker: address,
			}},
		}}
		for i := range messagesPerPartition {
			want[fmt.Sprintf("%d/%d to %d", start, i, start)] = true
		}
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		sub.startProcessors()
	}()
	t.Cleanup(func() {
		close(sub.brokerPartitionAssignmentChan)
		<-stopped
	})

	timeout := time.After(10 * time.Second)
	for len(want) > 0 {
		select {
		case ack := <-broker.acked:
			if !want[ack] {
				t.Fatalf("unexpected ack %s", ack)
			}
			delete(want, ack)
		case <-timeout:
			t.Fatalf("%d messages were not acked", len(want))
		}
	}
}
