package broker

import (
	"bytes"
	"context"
	"fmt"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/sub_coordinator"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// newTestSubCoordinator coordinates the consumers of fenceTestTopic, which has one partition.
func newTestSubCoordinator(t *testing.T) *sub_coordinator.SubCoordinator {
	t.Helper()
	f, b := newFencingFiler(t)
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := b.fca.SaveTopicConfToFiler(context.Background(), fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777"},
	}}, nil); err != nil {
		t.Fatal(err)
	}
	c := sub_coordinator.NewSubCoordinator()
	c.FilerClientAccessor = b.fca
	return c
}

// Nothing of a consumer group keeps running after its last consumer left, also
// when its first consumers joined at the same time.
func TestConsumerGroupWithoutConsumersStops(t *testing.T) {
	c := newTestSubCoordinator(t)
	var inits []*mq_pb.SubscriberToSubCoordinatorRequest_InitMessage
	var consumers [8]*sub_coordinator.ConsumerGroupInstance
	var joins sync.WaitGroup
	for i := range consumers {
		init := &mq_pb.SubscriberToSubCoordinatorRequest_InitMessage{
			ConsumerGroup: "g", ConsumerGroupInstanceId: fmt.Sprint(i), Topic: fenceTestTopic.ToPbTopic(), MaxPartitionCount: 1,
		}
		inits = append(inits, init)
		joins.Go(func() {
			_, cgi, err := c.AddSubscriber(init)
			if err != nil {
				t.Error(err)
			}
			consumers[i] = cgi
		})
	}
	joins.Wait()
	for i, init := range inits {
		c.RemoveSubscriber(init, consumers[i])
	}

	running := 0
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var stacks bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
		if running = bytes.Count(stacks.Bytes(), []byte("created by github.com/seaweedfs/seaweedfs/weed/mq/sub_coordinator.")); running == 0 {
			return
		}
	}
	t.Fatalf("%d goroutines of the group are still running", running)
}

// Each consumer that is in a group is known to it, and a group that is left by
// one consumer while another one joins does not end.
func TestConsumersJoinWhileOthersLeave(t *testing.T) {
	c := newTestSubCoordinator(t)
	var consumers sync.WaitGroup
	for i := range 4 {
		consumers.Go(func() {
			init := &mq_pb.SubscriberToSubCoordinatorRequest_InitMessage{
				ConsumerGroup: "g", ConsumerGroupInstanceId: fmt.Sprint(i), Topic: fenceTestTopic.ToPbTopic(), MaxPartitionCount: 1,
			}
			for range 200 {
				cg, cgi, err := c.AddSubscriber(init)
				if err != nil {
					t.Error(err)
					return
				}
				current, _ := c.GetTopicConsumerGroups(init.Topic, true).ConsumerGroups.Get("g")
				if known, _ := cg.ConsumerGroupInstances.Get(init.ConsumerGroupInstanceId); known != cgi || current != cg {
					t.Error("a consumer has joined a group that has ended")
					return
				}
				c.RemoveSubscriber(init, cgi)
			}
		})
	}
	consumers.Wait()
}
