package sub_coordinator

import (
	"errors"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
)

/*
Market is a data structure that keeps track of the state of the consumer group instances and the partitions.

When rebalancing, the market will try to balance the load of the partitions among the consumer group instances.
For each loop, the market will:
* If a consumer group instance has more partitions than the average, it will unassign some partitions.
* If a consumer group instance has less partitions than the average, it will assign some partitions.

Trigger rebalance when:
* A new consumer group instance is added
* Some partitions are unassigned from a consumer group instance.

If multiple rebalance requests are received, after a certain period, the market will only process the latest request.

However, if the number of unassigned partition is increased to exactly the total number of partitions,
and total partitions are less than or equal to the sum of the max partition count of all consumer group instances,
the market will process the request immediately.
This is to ensure a partition can be migrated to another consumer group instance as soon as possible.

Emit these adjustments to the subscriber coordinator:
* Assign a partition to a consumer group instance
* Unassign a partition from a consumer group instance

Because the adjustment is sent to the subscriber coordinator, the market will keep track of the inflight adjustments.
The subscriber coordinator will send back the response to the market when the adjustment is processed.
If the adjustment is older than a certain time(inflightAdjustmentTTL), it would be considered expired.
Otherwise, the adjustment is considered inflight, so it would be used when calculating the load.

Later features:
* A consumer group instance is not keeping up with the load.

Since a coordinator, and thus the market, may be restarted or moved to another node, the market should be able to recover the state from the subscriber coordinator.
The subscriber coordinator should be able to send the current state of the consumer group instances and the partitions to the market.

*/

type PartitionSlot struct {
	Partition  topic.Partition
	AssignedTo *ConsumerGroupInstance // Track the consumer assigned to this partition slot
}

type Adjustment struct {
	isAssign  bool
	partition topic.Partition
	consumer  ConsumerGroupInstanceId
	ts        time.Time
}

type Market struct {
	mu                    sync.Mutex
	partitions            map[topic.Partition]*PartitionSlot
	consumerInstances     map[ConsumerGroupInstanceId]*ConsumerGroupInstance
	AdjustmentChan        chan *Adjustment
	inflightAdjustments   []*Adjustment
	inflightAdjustmentTTL time.Duration
	lastBalancedTime      time.Time
	stopChan              chan struct{}
	loopDone              chan struct{}
	balanceRequestChan    chan struct{}
	hasBalanceRequest     bool
}

func NewMarket(partitions []topic.Partition, inflightAdjustmentTTL time.Duration) *Market {
	partitionMap := make(map[topic.Partition]*PartitionSlot)
	for _, partition := range partitions {
		partitionMap[partition] = &PartitionSlot{
			Partition: partition,
		}
	}
	m := &Market{
		partitions:            partitionMap,
		consumerInstances:     make(map[ConsumerGroupInstanceId]*ConsumerGroupInstance),
		AdjustmentChan:        make(chan *Adjustment, 100),
		inflightAdjustmentTTL: inflightAdjustmentTTL,
		stopChan:              make(chan struct{}),
		loopDone:              make(chan struct{}),
		balanceRequestChan:    make(chan struct{}, 1),
	}
	m.lastBalancedTime = time.Now()
	go m.loopBalanceLoad()

	return m
}

func (m *Market) ShutdownMarket() {
	close(m.stopChan)
	<-m.loopDone
	close(m.AdjustmentChan)
}

// requestBalance coalesces balance requests into one pending signal. The send
// must not block: callers hold m.mu, and the balance loop may need m.mu to
// finish its current pass before it can receive.
func (m *Market) requestBalance() {
	select {
	case m.balanceRequestChan <- struct{}{}:
	default:
	}
}

func (m *Market) AddConsumerInstance(consumer *ConsumerGroupInstance) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.consumerInstances[consumer.InstanceId]; exists {
		return errors.New("consumer instance already exists")
	}

	m.consumerInstances[consumer.InstanceId] = consumer
	m.requestBalance()

	return nil
}

// AddConsumerInstanceWithLimit registers consumer and applies maxPartitionCount
// in one operation under m.mu. If the id is already tracked, the tracked
// instance's limit is updated instead, so overlapping joins that reuse an
// instance id keep the latest requested limit on the instance the market uses.
func (m *Market) AddConsumerInstanceWithLimit(consumer *ConsumerGroupInstance, maxPartitionCount int32) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, exists := m.consumerInstances[consumer.InstanceId]; exists {
		existing.MaxPartitionCount = maxPartitionCount
		// A rejoin that only raises the limit must still trigger a rebalance:
		// the ticker acts on a pending request, and the previous one may have
		// already drained, leaving the extra capacity idle otherwise.
		m.requestBalance()
		return errors.New("consumer instance already exists")
	}

	consumer.MaxPartitionCount = maxPartitionCount
	m.consumerInstances[consumer.InstanceId] = consumer
	m.requestBalance()

	return nil
}

func (m *Market) RemoveConsumerInstance(consumerId ConsumerGroupInstanceId) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	consumer, exists := m.consumerInstances[consumerId]
	if !exists {
		return nil
	}
	delete(m.consumerInstances, consumerId)

	for _, partition := range consumer.AssignedPartitions {
		if partitionSlot, exists := m.partitions[partition]; exists {
			partitionSlot.AssignedTo = nil
		}
	}
	m.requestBalance()

	return nil
}

func (m *Market) assignPartitionToConsumer(partition *PartitionSlot) *Adjustment {
	var bestConsumer *ConsumerGroupInstance
	var minLoad = int(^uint(0) >> 1) // Max int value

	inflightConsumerAdjustments := make(map[ConsumerGroupInstanceId]int)
	for _, adjustment := range m.inflightAdjustments {
		if adjustment.isAssign {
			inflightConsumerAdjustments[adjustment.consumer]++
		} else {
			inflightConsumerAdjustments[adjustment.consumer]--
		}
	}
	for _, consumer := range m.consumerInstances {
		consumerLoad := len(consumer.AssignedPartitions)
		if inflightAdjustments, exists := inflightConsumerAdjustments[consumer.InstanceId]; exists {
			consumerLoad += inflightAdjustments
		}
		// fmt.Printf("Consumer %+v has load %d, max %d, min %d\n", consumer.InstanceId, consumerLoad, consumer.MaxPartitionCount, minLoad)
		if consumerLoad < int(consumer.MaxPartitionCount) {
			if consumerLoad < minLoad {
				bestConsumer = consumer
				minLoad = consumerLoad
				// fmt.Printf("picked: Consumer %+v has load %d, max %d, min %d\n", consumer.InstanceId, consumerLoad, consumer.MaxPartitionCount, minLoad)
			}
		}
	}

	if bestConsumer != nil {
		// change consumer assigned partitions later when the adjustment is confirmed
		adjustment := &Adjustment{
			isAssign:  true,
			partition: partition.Partition,
			consumer:  bestConsumer.InstanceId,
			ts:        time.Now(),
		}
		m.inflightAdjustments = append(m.inflightAdjustments, adjustment)
		m.lastBalancedTime = adjustment.ts
		return adjustment
	}
	return nil
}

func (m *Market) loopBalanceLoad() {
	defer close(m.loopDone)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.mu.Lock()
			// Confirmed adjustments are removed on ack, so anything still here is
			// a genuinely unconfirmed assign/unassign whose ack may have been
			// lost. When such an entry expires, ask for a pass to retry it.
			inflightAdjustments := make([]*Adjustment, 0, len(m.inflightAdjustments))
			expired := false
			for _, adjustment := range m.inflightAdjustments {
				if adjustment.ts.Add(m.inflightAdjustmentTTL).After(time.Now()) {
					inflightAdjustments = append(inflightAdjustments, adjustment)
				} else {
					expired = true
				}
			}
			m.inflightAdjustments = inflightAdjustments
			if expired {
				m.hasBalanceRequest = true
			}
			run := m.hasBalanceRequest
			m.hasBalanceRequest = false
			var adjustments []*Adjustment
			if run {
				adjustments = m.doBalanceLoad()
			}
			m.mu.Unlock()

			// Send after releasing m.mu: a blocking send must not hold the lock,
			// or a stalled subscriber would freeze Add/Remove/Confirm. stopChan
			// lets shutdown interrupt a send blocked on a full AdjustmentChan.
			for _, adjustment := range adjustments {
				// Stamp at publication, not creation: time spent blocked on
				// earlier sends must not age the unsent tail past the TTL, or
				// the next pass would expire it and reassign its partition.
				adjustment.ts = time.Now()
				select {
				case m.AdjustmentChan <- adjustment:
				case <-m.stopChan:
					return
				}
			}
			if run {
				m.Status()
			}
		case <-m.balanceRequestChan:
			m.hasBalanceRequest = true
		case <-m.stopChan:
			return
		}
	}
}

// doBalanceLoad will balance the load of the partitions among the consumer group instances.
// It will try to unassign partitions from the consumer group instances that have more partitions than the average.
// It will try to assign partitions to the consumer group instances that have less partitions than the average.
func (m *Market) doBalanceLoad() []*Adjustment {
	if len(m.consumerInstances) == 0 {
		return nil
	}

	// find the average load for all consumers
	averageLoad := m.findAverageLoad()

	// find the consumers with the higher load than average
	if adjustments := m.adjustBusyConsumers(averageLoad); len(adjustments) > 0 {
		return adjustments
	}

	// find partitions with no consumer assigned
	return m.adjustUnassignedPartitions()
}
func (m *Market) findAverageLoad() (averageLoad float32) {
	var totalLoad int
	for _, consumer := range m.consumerInstances {
		totalLoad += len(consumer.AssignedPartitions)
	}
	for _, adjustment := range m.inflightAdjustments {
		if adjustment.isAssign {
			totalLoad++
		} else {
			totalLoad--
		}
	}
	averageLoad = float32(totalLoad) / float32(len(m.consumerInstances))
	return
}

func (m *Market) adjustBusyConsumers(averageLoad float32) (adjustments []*Adjustment) {
	inflightConsumerAdjustments := make(map[ConsumerGroupInstanceId]int)
	for _, adjustment := range m.inflightAdjustments {
		if adjustment.isAssign {
			inflightConsumerAdjustments[adjustment.consumer]++
		} else {
			inflightConsumerAdjustments[adjustment.consumer]--
		}
	}
	loads := make(map[ConsumerGroupInstanceId]int)
	for _, consumer := range m.consumerInstances {
		load := len(consumer.AssignedPartitions)
		if inflightAdjustment, exists := inflightConsumerAdjustments[consumer.InstanceId]; exists {
			load += inflightAdjustment
		}
		loads[consumer.InstanceId] = load
	}
	for _, consumer := range m.consumerInstances {
		consumerLoad := loads[consumer.InstanceId]
		delta := int(float32(consumerLoad) - averageLoad)
		if delta <= 0 {
			continue
		}
		// Only rebalance away from this consumer when some other consumer has
		// room to accept the freed partition. Otherwise a confirmed split that
		// nobody can improve (e.g. 3/1 with caps 3 and 1) would be unassigned and
		// reassigned on every expiry-triggered pass, restarting healthy subscribers.
		otherHasRoom := false
		for _, other := range m.consumerInstances {
			if other.InstanceId != consumer.InstanceId && loads[other.InstanceId] < int(other.MaxPartitionCount) {
				otherHasRoom = true
				break
			}
		}
		if !otherHasRoom {
			continue
		}
		// consumerLoad includes inflight adjustments, so delta can exceed the
		// partitions actually assigned to this consumer.
		if delta > len(consumer.AssignedPartitions) {
			delta = len(consumer.AssignedPartitions)
		}
		adjustTime := time.Now()
		for i := 0; i < delta; i++ {
			adjustment := &Adjustment{
				isAssign:  false,
				partition: consumer.AssignedPartitions[i],
				consumer:  consumer.InstanceId,
				ts:        adjustTime,
			}
			m.inflightAdjustments = append(m.inflightAdjustments, adjustment)
			m.lastBalancedTime = adjustment.ts
			adjustments = append(adjustments, adjustment)
		}
	}
	return
}

func (m *Market) adjustUnassignedPartitions() (adjustments []*Adjustment) {
	inflightPartitionAdjustments := make(map[topic.Partition]bool)
	for _, adjustment := range m.inflightAdjustments {
		inflightPartitionAdjustments[adjustment.partition] = true
	}
	for _, partitionSlot := range m.partitions {
		if partitionSlot.AssignedTo == nil {
			if _, exists := inflightPartitionAdjustments[partitionSlot.Partition]; exists {
				continue
			}
			// fmt.Printf("Assigning partition %+v to consumer\n", partitionSlot.Partition)
			if adjustment := m.assignPartitionToConsumer(partitionSlot); adjustment != nil {
				adjustments = append(adjustments, adjustment)
			}
		}
	}
	return
}

func (m *Market) ConfirmAdjustment(adjustment *Adjustment) {
	m.mu.Lock()
	if adjustment.isAssign {
		m.confirmAssignPartition(adjustment.partition, adjustment.consumer)
	} else {
		m.unassignPartitionSlot(adjustment.partition, adjustment.consumer)
	}
	// The ack means this adjustment is no longer inflight: its effect is now in
	// AssignedPartitions, or it was rejected as stale. Drop it so load accounting
	// never counts a confirmed partition twice, which would make a later pass
	// unassign healthy partitions.
	m.removeInflightAdjustment(adjustment)
	m.mu.Unlock()
	glog.V(1).Infof("ConfirmAdjustment %+v", adjustment)
	m.Status()
}

// removeInflightAdjustment drops a confirmed adjustment by identity. Caller holds m.mu.
func (m *Market) removeInflightAdjustment(adjustment *Adjustment) {
	for i, a := range m.inflightAdjustments {
		if a == adjustment {
			m.inflightAdjustments = append(m.inflightAdjustments[:i], m.inflightAdjustments[i+1:]...)
			return
		}
	}
}

// unassignPartitionSlot releases a partition. Caller holds m.mu.
func (m *Market) unassignPartitionSlot(partition topic.Partition, consumerId ConsumerGroupInstanceId) {
	partitionSlot, exists := m.partitions[partition]
	if !exists {
		glog.V(0).Infof("partition %+v slot is not tracked", partition)
		return
	}

	if partitionSlot.AssignedTo == nil {
		glog.V(0).Infof("partition %+v slot is not assigned to any consumer", partition)
		return
	}

	// A late or duplicate unassign ack must not clear a different owner: the
	// partition may have been reassigned since this ack was issued. Only the
	// consumer the ack names may release it.
	if partitionSlot.AssignedTo.InstanceId != consumerId {
		glog.V(0).Infof("partition %+v unassign ack from %+v but owned by %+v", partition, consumerId, partitionSlot.AssignedTo.InstanceId)
		return
	}

	consumer := partitionSlot.AssignedTo
	for i, p := range consumer.AssignedPartitions {
		if p == partition {
			consumer.AssignedPartitions = append(consumer.AssignedPartitions[:i], consumer.AssignedPartitions[i+1:]...)
			partitionSlot.AssignedTo = nil
			m.requestBalance()
			return
		}
	}

	glog.V(0).Infof("partition %+v slot not found in assigned consumer", partition)

}

// confirmAssignPartition assigns a partition to a consumer. Caller holds m.mu.
func (m *Market) confirmAssignPartition(partition topic.Partition, consumerInstanceId ConsumerGroupInstanceId) {
	partitionSlot, exists := m.partitions[partition]
	if !exists {
		glog.V(0).Infof("partition %+v slot is not tracked", partition)
		return
	}

	if partitionSlot.AssignedTo != nil {
		glog.V(0).Infof("partition %+v slot is already assigned to %+v", partition, partitionSlot.AssignedTo.InstanceId)
		return
	}

	consumerInstance, exists := m.consumerInstances[consumerInstanceId]
	if !exists {
		glog.V(0).Infof("consumer %+v is not tracked", consumerInstanceId)
		return
	}

	partitionSlot.AssignedTo = consumerInstance
	consumerInstance.AssignedPartitions = append(consumerInstance.AssignedPartitions, partition)

}

func (m *Market) Status() {
	m.mu.Lock()
	defer m.mu.Unlock()

	glog.V(1).Infof("Market has %d partitions and %d consumer instances", len(m.partitions), len(m.consumerInstances))
	for partition, slot := range m.partitions {
		if slot.AssignedTo == nil {
			glog.V(1).Infof("Partition %+v is not assigned to any consumer", partition)
		} else {
			glog.V(1).Infof("Partition %+v is assigned to consumer %+v", partition, slot.AssignedTo.InstanceId)
		}
	}
	for _, consumer := range m.consumerInstances {
		glog.V(1).Infof("Consumer %+v has %d partitions", consumer.InstanceId, len(consumer.AssignedPartitions))
	}
}
