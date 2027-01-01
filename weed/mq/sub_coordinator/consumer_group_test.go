package sub_coordinator

import (
	"testing"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/stretchr/testify/assert"
)

// newDeliveringGroup returns a group whose topic needs no filer, and a channel that
// is closed when it stops delivering.
func newDeliveringGroup() (*ConsumerGroup, chan struct{}) {
	cg := &ConsumerGroup{
		ConsumerGroupInstances: cmap.New[*ConsumerGroupInstance](),
		Market:                 NewMarket(nil, time.Minute),
		stopCh:                 make(chan struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		cg.deliverAdjustments()
	}()
	return cg, done
}

func joinMessage(instanceId string) *mq_pb.SubscriberToSubCoordinatorRequest_InitMessage {
	return &mq_pb.SubscriberToSubCoordinatorRequest_InitMessage{
		ConsumerGroup:           "group",
		ConsumerGroupInstanceId: instanceId,
		Topic:                   &schema_pb.Topic{Namespace: "ns", Name: "topic"},
		MaxPartitionCount:       1,
	}
}

func unassign(cgi *ConsumerGroupInstance) *Adjustment {
	return &Adjustment{partition: partitions[0], consumer: cgi.InstanceId, instance: cgi}
}

func receives(cgi *ConsumerGroupInstance, wait time.Duration) bool {
	select {
	case <-cgi.ResponseChan:
		return true
	case <-time.After(wait):
		return false
	}
}

func TestConsumerThatLeftDoesNotHoldUpTheOthers(t *testing.T) {
	for _, leave := range []string{"leaves", "joins again"} {
		t.Run(leave, func(t *testing.T) {
			c := NewSubCoordinator()
			group, _ := newDeliveringGroup()
			_, stuck := c.joinConsumerGroup(joinMessage("stuck"), group)
			_, other := c.joinConsumerGroup(joinMessage("other"), nil)

			// the first fills the channel, the second waits for a reader
			group.Market.AdjustmentChan <- unassign(stuck)
			group.Market.AdjustmentChan <- unassign(stuck)
			group.Market.AdjustmentChan <- unassign(other)
			assert.False(t, receives(other, 100*time.Millisecond))

			if leave == "leaves" {
				c.RemoveSubscriber(joinMessage("stuck"), stuck)
			} else {
				c.joinConsumerGroup(joinMessage("stuck"), nil)
			}
			assert.True(t, receives(other, 5*time.Second), "the group delivers nothing any more")
		})
	}
}

func TestOfferToAnEarlierJoinIsNotForTheNext(t *testing.T) {
	c := NewSubCoordinator()
	group, _ := newDeliveringGroup()
	_, old := c.joinConsumerGroup(joinMessage("1"), group)
	offer := unassign(old)
	_, rejoined := c.joinConsumerGroup(joinMessage("1"), nil)

	group.Market.AdjustmentChan <- offer
	assert.False(t, receives(rejoined, 200*time.Millisecond), "the new join got what was meant for the old one")
	group.Market.AdjustmentChan <- unassign(rejoined)
	assert.True(t, receives(rejoined, 5*time.Second))
}

func TestShutdownEndsADeliveryThatWaits(t *testing.T) {
	group, done := newDeliveringGroup()
	cgi := NewConsumerGroupInstance("1", 1)
	group.Market.AdjustmentChan <- unassign(cgi)
	group.Market.AdjustmentChan <- unassign(cgi)
	assert.Eventually(t, func() bool { return len(group.Market.AdjustmentChan) == 0 }, 5*time.Second, time.Millisecond)

	group.Shutdown()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery still waits for the consumer")
	}
}
