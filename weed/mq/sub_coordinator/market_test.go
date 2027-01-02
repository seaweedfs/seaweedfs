package sub_coordinator

import (
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/stretchr/testify/assert"
)

var partitions = []topic.Partition{
	{
		RangeStart: 0,
		RangeStop:  1,
		RingSize:   3,
		UnixTimeNs: 0,
	},
	{
		RangeStart: 1,
		RangeStop:  2,
		RingSize:   3,
		UnixTimeNs: 0,
	},
	{
		RangeStart: 2,
		RangeStop:  3,
		RingSize:   3,
		UnixTimeNs: 0,
	},
}

func TestAddConsumerInstance(t *testing.T) {
	market := NewMarket(partitions, 10*time.Second)

	consumer := &ConsumerGroupInstance{
		InstanceId:        "first",
		MaxPartitionCount: 2,
	}
	err := market.AddConsumerInstance(consumer, consumer.MaxPartitionCount)

	assert.Nil(t, err)
	time.Sleep(1 * time.Second) // Allow time for background rebalancing
	market.ShutdownMarket()
	for adjustment := range market.AdjustmentChan {
		fmt.Printf("%+v\n", adjustment)
	}
}

func TestMultipleConsumerInstances(t *testing.T) {
	market := NewMarket(partitions, 10*time.Second)

	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "first"}, 2)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "second"}, 2)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "third"}, 2)

	time.Sleep(1 * time.Second) // Allow time for background rebalancing
	market.ShutdownMarket()
	for adjustment := range market.AdjustmentChan {
		fmt.Printf("%+v\n", adjustment)
	}
}

func TestConfirmAdjustment(t *testing.T) {
	market := NewMarket(partitions, 1*time.Second)

	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "first"}, 2)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "second"}, 2)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "third"}, 2)

	go func() {
		time.Sleep(5 * time.Second) // Allow time for background rebalancing
		market.ShutdownMarket()
	}()
	go func() {
		time.Sleep(2 * time.Second)
		market.RemoveConsumerInstance("third")
	}()

	for adjustment := range market.AdjustmentChan {
		fmt.Printf("%+v\n", adjustment)
		market.ConfirmAdjustment(adjustment)
	}

}

// A consumer that is back under its id has none of the partitions that it had before.
func TestConsumerThatRejoinsGetsItsPartitionAgain(t *testing.T) {
	market := NewMarket(partitions[:1], time.Minute)
	defer market.ShutdownMarket()
	offered := func() *Adjustment {
		select {
		case adjustment := <-market.AdjustmentChan:
			return adjustment
		case <-time.After(3 * time.Second):
			t.Fatal("the consumer got no partition")
			return nil
		}
	}
	ack := func(by *ConsumerGroupInstance, isAssign bool) {
		market.ConfirmAdjustment(&Adjustment{isAssign: isAssign, partition: partitions[0], consumer: by.InstanceId, instance: by})
	}
	assigned := func() *ConsumerGroupInstance {
		market.mu.Lock()
		defer market.mu.Unlock()
		return market.partitions[partitions[0]].AssignedTo
	}

	old, rejoined := NewConsumerGroupInstance("1", 1), NewConsumerGroupInstance("1", 1)
	market.AddConsumerInstance(old, 1)
	offered()
	ack(old, true)
	market.RemoveConsumerInstance("1")
	market.AddConsumerInstance(rejoined, 1)
	offered()

	ack(old, true)
	assert.Nil(t, assigned(), "a late ack of the old stream counted for the new one")
	ack(rejoined, true)
	ack(old, false)
	assert.Same(t, rejoined, assigned(), "a late ack of the old stream took the partition away")
}
