package broker

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/sub_coordinator"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/stretchr/testify/require"
)

// A consumer that lost its connection comes back with its id before the broker
// notices the end of the old stream.
func TestConsumerRejoinsBeforeItsOldStreamEnds(t *testing.T) {
	f, b := newFencingFiler(t)
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := b.fca.SaveTopicConfToFiler(context.Background(), fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777"},
	}}, nil); err != nil {
		t.Fatal(err)
	}
	electBalancer(t, b)
	b.SubCoordinator = sub_coordinator.NewSubCoordinator()
	b.SubCoordinator.FilerClientAccessor = b.fca

	join := func() (stream *subCoordinatorStream, leave func()) {
		ctx, cancel := context.WithCancel(context.Background())
		stream = &subCoordinatorStream{ctx: ctx, requests: make(chan *mq_pb.SubscriberToSubCoordinatorRequest, 1), assigned: make(chan *mq_pb.BrokerPartitionAssignment, 1)}
		stream.requests <- &mq_pb.SubscriberToSubCoordinatorRequest{Message: &mq_pb.SubscriberToSubCoordinatorRequest_Init{
			Init: &mq_pb.SubscriberToSubCoordinatorRequest_InitMessage{ConsumerGroup: "g", ConsumerGroupInstanceId: "1", Topic: fenceTestTopic.ToPbTopic(), MaxPartitionCount: 1},
		}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = b.SubscriberToSubCoordinator(stream)
		}()
		leave = func() { cancel(); <-done }
		t.Cleanup(leave)
		return stream, leave
	}
	awaitAssignment := func(stream *subCoordinatorStream) *mq_pb.BrokerPartitionAssignment {
		t.Helper()
		select {
		case assignment := <-stream.assigned:
			return assignment
		case <-time.After(3 * time.Second):
			t.Fatal("the consumer got no partition")
			return nil
		}
	}

	registered := func() *sub_coordinator.ConsumerGroupInstance {
		if groups := b.SubCoordinator.GetTopicConsumerGroups(fenceTestTopic.ToPbTopic(), false); groups != nil {
			if group, _ := groups.ConsumerGroups.Get("g"); group != nil {
				instance, _ := group.ConsumerGroupInstances.Get("1")
				return instance
			}
		}
		return nil
	}

	old, leaveOld := join()
	old.requests <- &mq_pb.SubscriberToSubCoordinatorRequest{Message: &mq_pb.SubscriberToSubCoordinatorRequest_AckAssignment{
		AckAssignment: &mq_pb.SubscriberToSubCoordinatorRequest_AckAssignmentMessage{Partition: awaitAssignment(old).Partition},
	}}
	replaced := registered()
	rejoined, _ := join()
	require.Eventually(t, func() bool { return registered() != replaced }, 3*time.Second, time.Millisecond)
	current := registered()
	leaveOld()
	require.Same(t, current, registered(), "the end of the old stream removed the consumer")
	awaitAssignment(rejoined)
}

type subCoordinatorStream struct {
	mq_pb.SeaweedMessaging_SubscriberToSubCoordinatorServer
	ctx      context.Context
	requests chan *mq_pb.SubscriberToSubCoordinatorRequest
	assigned chan *mq_pb.BrokerPartitionAssignment
}

func (s *subCoordinatorStream) Context() context.Context { return s.ctx }

func (s *subCoordinatorStream) Recv() (*mq_pb.SubscriberToSubCoordinatorRequest, error) {
	select {
	case req := <-s.requests:
		return req, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *subCoordinatorStream) Send(resp *mq_pb.SubscriberToSubCoordinatorResponse) error {
	s.assigned <- resp.GetAssignment().GetPartitionAssignment()
	return nil
}
