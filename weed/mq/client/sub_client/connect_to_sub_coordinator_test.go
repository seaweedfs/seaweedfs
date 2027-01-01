package sub_client

import (
	"context"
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

// restartedCoordinator breaks the first stream of a subscriber and reports the acks of the later ones.
type restartedCoordinator struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	address string
	streams int
	joined  chan struct{}
	acked   chan *schema_pb.Partition
}

func (c *restartedCoordinator) FindBrokerLeader(context.Context, *mq_pb.FindBrokerLeaderRequest) (*mq_pb.FindBrokerLeaderResponse, error) {
	return &mq_pb.FindBrokerLeaderResponse{Broker: c.address}, nil
}

func (c *restartedCoordinator) SubscriberToSubCoordinator(stream mq_pb.SeaweedMessaging_SubscriberToSubCoordinatorServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if c.streams++; c.streams == 1 {
		return errors.New("restarting")
	}
	close(c.joined)
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		c.acked <- req.GetAckAssignment().GetPartition()
	}
}

// Without the ack, the coordinator gives the partition to another consumer too.
func TestAssignmentIsAckedAfterReconnect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &restartedCoordinator{address: listener.Addr().String(), joined: make(chan struct{}), acked: make(chan *schema_pb.Partition, 1)}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, c)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	sub := NewTopicSubscriber(t.Context(), []string{c.address}, &SubscriberConfiguration{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, &ContentConfiguration{Topic: topic.NewTopic("test", "t")}, nil)
	go sub.doKeepConnectedToSubCoordinator()

	select {
	case <-c.joined:
	case <-time.After(10 * time.Second):
		t.Fatal("the subscriber did not come back")
	}
	sub.brokerPartitionAssignmentAckChan <- &mq_pb.SubscriberToSubCoordinatorRequest{Message: &mq_pb.SubscriberToSubCoordinatorRequest_AckAssignment{
		AckAssignment: &mq_pb.SubscriberToSubCoordinatorRequest_AckAssignmentMessage{Partition: &schema_pb.Partition{RangeStop: 2520}},
	}}
	select {
	case partition := <-c.acked:
		if partition.GetRangeStop() != 2520 {
			t.Fatalf("got an ack for %v", partition)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the coordinator got no ack")
	}
}
