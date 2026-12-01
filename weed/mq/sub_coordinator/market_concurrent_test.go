package sub_coordinator

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
)

// TestMarketConcurrentConsumerChurn exercises the balance loop against consumer
// instances joining, leaving, and confirming adjustments at the same time, the
// way subscriber gRPC streams do. Run with -race.
func TestMarketConcurrentConsumerChurn(t *testing.T) {
	market := NewMarket(partitions, 10*time.Second)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Keep an instance alive across balance ticks (500ms period) so the
		// loop assigns partitions, while confirms and churn run concurrently.
		deadline := time.Now().Add(1500 * time.Millisecond)
		for i := 0; time.Now().Before(deadline); i++ {
			id := ConsumerGroupInstanceId(fmt.Sprintf("churn-%d", i))
			consumer := &ConsumerGroupInstance{
				InstanceId:        id,
				MaxPartitionCount: 4,
			}
			if err := market.AddConsumerInstance(consumer); err != nil {
				t.Errorf("add consumer %s: %v", id, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
			market.RemoveConsumerInstance(id)
		}
	}()

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for adjustment := range market.AdjustmentChan {
			market.ConfirmAdjustment(adjustment)
		}
	}()

	wg.Wait()
	market.ShutdownMarket()
	<-drained
}

// TestMarketConcurrentConfirms reproduces the balance loop reading consumer
// state that a subscriber ack wrote under m.mu, without the loop holding m.mu.
// Run with -race.
func TestMarketConcurrentConfirms(t *testing.T) {
	market := NewMarket(partitions, 10*time.Second)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "a", MaxPartitionCount: 4})
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "b", MaxPartitionCount: 4})

	// First balance pass assigns the partitions to a and b.
	time.Sleep(700 * time.Millisecond)

	// Request another pass before confirming, so the loop's next read is
	// ordered after this request but not after the confirms below.
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "c", MaxPartitionCount: 4})

	// Confirm the first pass: writes a/b state under m.mu and sends no
	// balance request, so the loop never synchronizes with these writes.
	for i := 0; i < len(partitions); i++ {
		select {
		case adjustment := <-market.AdjustmentChan:
			market.ConfirmAdjustment(adjustment)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for an adjustment")
		}
	}

	// The next tick reads the confirmed state with no intervening request.
	time.Sleep(700 * time.Millisecond)
	market.ShutdownMarket()
}

// TestMarketUnassignWithInflightAssigns reproduces an index-out-of-range panic
// in adjustBusyConsumers: a consumer's load counts inflight assigns that have
// not been confirmed yet, so the number of partitions it is asked to unassign
// can exceed the partitions it actually holds.
func TestMarketUnassignWithInflightAssigns(t *testing.T) {
	sixPartitions := make([]topic.Partition, 6)
	for i := range sixPartitions {
		sixPartitions[i] = topic.Partition{
			RangeStart: int32(i),
			RangeStop:  int32(i + 1),
			RingSize:   6,
		}
	}
	market := NewMarket(sixPartitions, 10*time.Second)

	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "big", MaxPartitionCount: 10})
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "small", MaxPartitionCount: 1})

	// Receive the first pass's six assigns without confirming them, so they
	// stay inflight: five to "big", one to "small", neither holds a confirmed
	// partition. Receiving them proves the pass ran and fixes the inflight
	// state, instead of guessing with a sleep.
	for i := 0; i < len(sixPartitions); i++ {
		select {
		case <-market.AdjustmentChan:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the first balance pass")
		}
	}

	// Stop the loop so the direct call below cannot race its TTL cleanup.
	market.ShutdownMarket()

	// "big"'s load counts five inflight assigns but it holds no confirmed
	// partition, so the unassign count must be capped at
	// len(AssignedPartitions)==0. Without the cap, adjustBusyConsumers indexes
	// the empty slice and panics.
	market.mu.Lock()
	averageLoad := market.findAverageLoad()
	adjustments := market.adjustBusyConsumers(averageLoad)
	market.mu.Unlock()
	if len(adjustments) != 0 {
		t.Fatalf("expected no unassignment from a consumer holding no confirmed partitions, got %d", len(adjustments))
	}
}

// TestMarketBalanceDoesNotHoldLockWhileSending guards the balance loop against
// holding m.mu across a blocking send to AdjustmentChan. With nobody draining
// the channel, a pass that produces more adjustments than the buffer (100)
// blocks the loop on send; Add/Remove/Confirm must still acquire m.mu and
// complete, and shutdown must interrupt the blocked send. Run with -race.
func TestMarketBalanceDoesNotHoldLockWhileSending(t *testing.T) {
	manyPartitions := make([]topic.Partition, 150)
	for i := range manyPartitions {
		manyPartitions[i] = topic.Partition{
			RangeStart: int32(i),
			RangeStop:  int32(i + 1),
			RingSize:   150,
		}
	}
	market := NewMarket(manyPartitions, 10*time.Second)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "c", MaxPartitionCount: 200})

	// Let the balance pass fill AdjustmentChan and block on the next send.
	time.Sleep(800 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		market.RemoveConsumerInstance("c")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RemoveConsumerInstance blocked while the balance loop sends")
	}

	market.ShutdownMarket()
}

// TestMarketConfirmedAdjustmentsDrained pins the root fix: once an adjustment
// is acknowledged its effect lives in AssignedPartitions, so it must leave
// inflightAdjustments. Otherwise the partition is counted twice in the load and
// a later pass unassigns healthy partitions.
func TestMarketConfirmedAdjustmentsDrained(t *testing.T) {
	market := NewMarket(partitions, 10*time.Second)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "a", MaxPartitionCount: 4})
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "b", MaxPartitionCount: 4})

	for i := 0; i < len(partitions); i++ {
		select {
		case adjustment := <-market.AdjustmentChan:
			market.ConfirmAdjustment(adjustment)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the first balance pass")
		}
	}
	market.ShutdownMarket()

	market.mu.Lock()
	remaining := len(market.inflightAdjustments)
	market.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("confirmed adjustments must leave inflight, got %d lingering", remaining)
	}
}

// TestMarketHealthySplitNotChurned guards against expiry-triggered passes
// disturbing a confirmed split that no other consumer can improve: with caps 3
// and 1 and a 3/1 split, adjustBusyConsumers must not unassign from the larger
// consumer when the smaller one is full, or the freed partition would bounce
// back and restart healthy subscribers on every expiry.
func TestMarketHealthySplitNotChurned(t *testing.T) {
	fourPartitions := make([]topic.Partition, 4)
	for i := range fourPartitions {
		fourPartitions[i] = topic.Partition{
			RangeStart: int32(i),
			RangeStop:  int32(i + 1),
			RingSize:   4,
		}
	}
	market := NewMarket(fourPartitions, 10*time.Second)
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "big", MaxPartitionCount: 3})
	market.AddConsumerInstance(&ConsumerGroupInstance{InstanceId: "small", MaxPartitionCount: 1})

	for i := 0; i < len(fourPartitions); i++ {
		select {
		case adjustment := <-market.AdjustmentChan:
			market.ConfirmAdjustment(adjustment)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the first balance pass")
		}
	}
	market.ShutdownMarket()

	market.mu.Lock()
	// Confirmed assigns are already drained from inflight on ack; clear any
	// remainder so only the confirmed 3/1 split counts as load, then exercise a
	// balance pass directly.
	market.inflightAdjustments = nil
	averageLoad := market.findAverageLoad()
	adjustments := market.adjustBusyConsumers(averageLoad)
	market.mu.Unlock()
	if len(adjustments) != 0 {
		t.Fatalf("expected a healthy 3/1 split with a full peer to stay put, got %d unassignments", len(adjustments))
	}
}
