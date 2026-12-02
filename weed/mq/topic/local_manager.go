package topic

import (
	"context"
	"sync"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/shirou/gopsutil/v4/cpu"
)

// LocalTopicManager manages topics on local broker
type LocalTopicManager struct {
	topics       cmap.ConcurrentMap[string, *LocalTopic]
	cleanupDone  chan struct{} // Signal cleanup goroutine to stop
	cleanupTimer *time.Ticker

	// stopMu orders partition adds and cleanup passes against Shutdown
	stopMu  sync.RWMutex
	stopped bool
	// partitions shut down whose last flush is still pending
	retiringMu sync.Mutex
	retiring   map[*LocalPartition]*retirement
}

type retirement struct {
	topic   Topic
	flushed chan struct{}
	// holds keep it listed past its last flush
	holds int
	done  bool
}

// NewLocalTopicManager creates a new LocalTopicManager
func NewLocalTopicManager() *LocalTopicManager {
	return &LocalTopicManager{
		topics:      cmap.New[*LocalTopic](),
		cleanupDone: make(chan struct{}),
		retiring:    make(map[*LocalPartition]*retirement),
	}
}

// StartIdlePartitionCleanup starts a background goroutine that periodically
// cleans up idle partitions (partitions with no publishers and no subscribers)
func (manager *LocalTopicManager) StartIdlePartitionCleanup(ctx context.Context, checkInterval, idleTimeout time.Duration) {
	manager.cleanupTimer = time.NewTicker(checkInterval)

	go func() {
		defer close(manager.cleanupDone)
		defer manager.cleanupTimer.Stop()

		glog.V(1).Infof("Idle partition cleanup started: check every %v, cleanup after %v idle", checkInterval, idleTimeout)

		for {
			select {
			case <-ctx.Done():
				glog.V(1).Info("Idle partition cleanup stopped")
				return
			case <-manager.cleanupTimer.C:
				manager.cleanupIdlePartitions(idleTimeout)
			}
		}
	}()
}

// cleanupIdlePartitions removes idle partitions from memory
func (manager *LocalTopicManager) cleanupIdlePartitions(idleTimeout time.Duration) {
	manager.stopMu.RLock()
	defer manager.stopMu.RUnlock()
	if manager.stopped {
		return
	}
	cleanedCount := 0
	var emptyTopics []string

	// Iterate through all topics
	manager.topics.IterCb(func(topicKey string, localTopic *LocalTopic) {
		localTopic.partitionLock.Lock()
		defer localTopic.partitionLock.Unlock()

		// Check each partition
		for i := len(localTopic.Partitions) - 1; i >= 0; i-- {
			partition := localTopic.Partitions[i]

			if partition.ShouldCleanup(idleTimeout) {
				glog.V(1).Infof("Cleaning up idle partition %s (idle for %v, publishers=%d, subscribers=%d)",
					partition.Partition.String(),
					partition.GetIdleDuration(),
					partition.Publishers.Size(),
					partition.Subscribers.Size())

				manager.retire(localTopic.Topic, partition)

				// Remove from slice
				localTopic.Partitions = append(localTopic.Partitions[:i], localTopic.Partitions[i+1:]...)
				cleanedCount++
			}
		}

		if len(localTopic.Partitions) == 0 {
			emptyTopics = append(emptyTopics, topicKey)
		}
	})

	// Remove emptied topics only after the iteration: IterCb holds the shard's
	// read lock while running the callback, so calling Remove (which takes the
	// same shard's write lock) inside it self-deadlocks and permanently wedges
	// the shard — every later reader of that shard blocks behind the stuck
	// writer, hanging ListTopicsInMemory/TopicExistsInMemory forever.
	for _, topicKey := range emptyTopics {
		manager.topics.RemoveCb(topicKey, func(key string, localTopic *LocalTopic, exists bool) bool {
			if !exists || localTopic == nil {
				return false
			}
			// Re-check emptiness under the shard's write lock: a publisher or
			// subscriber may have added a partition since the scan above.
			localTopic.partitionLock.RLock()
			defer localTopic.partitionLock.RUnlock()
			if len(localTopic.Partitions) > 0 {
				return false
			}
			glog.V(1).Infof("Removing empty topic %s", key)
			return true
		})
	}

	if cleanedCount > 0 {
		glog.V(0).Infof("Cleaned up %d idle partition(s)", cleanedCount)
	}
}

// WaitForCleanupShutdown waits for the cleanup goroutine to finish
func (manager *LocalTopicManager) WaitForCleanupShutdown() {
	<-manager.cleanupDone
	glog.V(1).Info("Idle partition cleanup shutdown complete")
}

// retire shuts a partition down and makes Shutdown wait for its last flush.
func (manager *LocalTopicManager) retire(t Topic, p *LocalPartition) {
	manager.markRetiring(t, p, false)
	p.Shutdown()
}

// HoldRetired keeps p listed as retiring, past its last flush, until release is
// called, so its range is not loaded again meanwhile, as before it is sealed.
func (manager *LocalTopicManager) HoldRetired(t Topic, p *LocalPartition) (release func()) {
	r := manager.markRetiring(t, p, true)
	var once sync.Once
	return func() {
		once.Do(func() {
			manager.retiringMu.Lock()
			defer manager.retiringMu.Unlock()
			r.holds--
			manager.endRetirementLocked(p, r)
		})
	}
}

func (manager *LocalTopicManager) markRetiring(t Topic, p *LocalPartition, hold bool) *retirement {
	manager.retiringMu.Lock()
	defer manager.retiringMu.Unlock()
	r, ok := manager.retiring[p]
	if !ok {
		r = &retirement{topic: t, flushed: make(chan struct{})}
		manager.retiring[p] = r
		go func() {
			p.LogBuffer.WaitForShutdown()
			p.closeReplica()
			manager.retiringMu.Lock()
			defer manager.retiringMu.Unlock()
			r.done = true
			manager.endRetirementLocked(p, r)
		}()
	}
	if hold {
		r.holds++
	}
	return r
}

func (manager *LocalTopicManager) endRetirementLocked(p *LocalPartition, r *retirement) {
	if r.done && r.holds == 0 && manager.retiring[p] == r {
		delete(manager.retiring, p)
		close(r.flushed)
	}
}

// Shutdown closes every partition and waits until each has flushed what it holds.
// Partitions cannot be added once it starts.
func (manager *LocalTopicManager) Shutdown() {
	manager.stopMu.Lock()
	manager.stopped = true
	manager.stopMu.Unlock()

	var topics []*LocalTopic
	manager.topics.IterCb(func(_ string, localTopic *LocalTopic) {
		topics = append(topics, localTopic)
	})
	for _, localTopic := range topics {
		localTopic.partitionLock.RLock()
		held := append([]*LocalPartition(nil), localTopic.Partitions...)
		localTopic.partitionLock.RUnlock()
		for _, p := range held {
			manager.retire(localTopic.Topic, p)
		}
	}
	// Anything removed before the snapshot was retired before it, so it is here too.
	manager.retiringMu.Lock()
	var partitions []*LocalPartition
	for p := range manager.retiring {
		partitions = append(partitions, p)
	}
	manager.retiringMu.Unlock()
	for _, p := range partitions {
		p.LogBuffer.WaitForShutdown()
	}
}

// IsStopping reports whether Shutdown has started.
func (manager *LocalTopicManager) IsStopping() bool {
	manager.stopMu.RLock()
	defer manager.stopMu.RUnlock()
	return manager.stopped
}

// AddLocalPartition adds a partition, or reports false once Shutdown has started.
func (manager *LocalTopicManager) AddLocalPartition(topic Topic, localPartition *LocalPartition) bool {
	manager.stopMu.RLock()
	defer manager.stopMu.RUnlock()
	if manager.stopped {
		return false
	}
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok {
		localTopic = NewLocalTopic(topic)
	}
	if !manager.topics.SetIfAbsent(topic.String(), localTopic) {
		localTopic, _ = manager.topics.Get(topic.String())
	}
	localTopic.addPartition(localPartition)
	return true
}

// GetLocalPartition gets a topic from the local topic manager
func (manager *LocalTopicManager) GetLocalPartition(topic Topic, partition Partition) *LocalPartition {
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok {
		return nil
	}
	result := localTopic.findPartition(partition)
	return result
}

// RemoveTopic removes a topic from the local topic manager
func (manager *LocalTopicManager) RemoveTopic(topic Topic) {
	manager.topics.Remove(topic.String())
}

// RemoveLocalPartition retires p if it is still listed, leaving a copy that has
// replaced it. It reports false once Shutdown has started, which then retires p
// from its own snapshot.
func (manager *LocalTopicManager) RemoveLocalPartition(topic Topic, p *LocalPartition) (removed bool) {
	manager.stopMu.RLock()
	defer manager.stopMu.RUnlock()
	if manager.stopped || p == nil {
		return false
	}
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok || !localTopic.removePartition(p, func() { manager.markRetiring(topic, p, false) }) {
		return false
	}
	manager.retire(topic, p)
	return true
}

// RetiringPartition is a retired partition of this range whose last flush, or a
// hold on it, is still pending; a replacement must not read the stored offsets
// before it lands.
func (manager *LocalTopicManager) RetiringPartition(topic Topic, partition Partition) *LocalPartition {
	p, _ := manager.findRetiring(topic, partition)
	return p
}

func (manager *LocalTopicManager) findRetiring(topic Topic, partition Partition) (*LocalPartition, *retirement) {
	manager.retiringMu.Lock()
	defer manager.retiringMu.Unlock()
	for p, r := range manager.retiring {
		if r.topic.String() == topic.String() && p.Partition.LogicalEquals(partition) {
			return p, r
		}
	}
	return nil, nil
}

// WaitRetired returns once no retired partition of this range has a flush
// pending, or with ctx's error once ctx is done.
func (manager *LocalTopicManager) WaitRetired(ctx context.Context, topic Topic, partition Partition) error {
	for _, r := manager.findRetiring(topic, partition); r != nil; _, r = manager.findRetiring(topic, partition) {
		select {
		case <-r.flushed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (manager *LocalTopicManager) ClosePublishers(topic Topic, unixTsNs int64) (removed bool) {
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok {
		return false
	}
	return localTopic.closePartitionPublishers(unixTsNs)
}

func (manager *LocalTopicManager) CloseSubscribers(topic Topic, unixTsNs int64) (removed bool) {
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok {
		return false
	}
	return localTopic.closePartitionSubscribers(unixTsNs)
}

// ListTopicsInMemory returns all topics currently tracked in memory
func (manager *LocalTopicManager) ListTopicsInMemory() []Topic {
	var topics []Topic
	for item := range manager.topics.IterBuffered() {
		topics = append(topics, item.Val.Topic)
	}
	return topics
}

// TopicExistsInMemory checks if a topic exists in memory (not flushed data)
func (manager *LocalTopicManager) TopicExistsInMemory(topic Topic) bool {
	_, exists := manager.topics.Get(topic.String())
	return exists
}

func (manager *LocalTopicManager) CollectStats(duration time.Duration) *mq_pb.BrokerStats {
	stats := &mq_pb.BrokerStats{
		Stats: make(map[string]*mq_pb.TopicPartitionStats),
	}

	// collect current broker's cpu usage
	// this needs to be in front, so the following stats can be more accurate
	usages, err := cpu.Percent(duration, false)
	if err == nil && len(usages) > 0 {
		stats.CpuUsagePercent = int32(usages[0])
	}

	// collect current broker's topics and partitions
	manager.topics.IterCb(func(topic string, localTopic *LocalTopic) {
		for _, localPartition := range localTopic.Partitions {
			topicPartition := &TopicPartition{
				Topic:     Topic{Namespace: localTopic.Namespace, Name: localTopic.Name},
				Partition: localPartition.Partition,
			}
			stats.Stats[topicPartition.TopicPartitionId()] = &mq_pb.TopicPartitionStats{
				Topic: &schema_pb.Topic{
					Namespace: string(localTopic.Namespace),
					Name:      localTopic.Name,
				},
				Partition:       localPartition.Partition.ToPbPartition(),
				PublisherCount:  int32(localPartition.Publishers.Size()),
				SubscriberCount: int32(localPartition.Subscribers.Size()),
				Follower:        localPartition.Follower,
			}
			// fmt.Printf("collect topic %+v partition %+v\n", topicPartition, localPartition.Partition)
		}
	})

	return stats

}

func (manager *LocalTopicManager) WaitUntilNoPublishers(topic Topic) {
	localTopic, ok := manager.topics.Get(topic.String())
	if !ok {
		return
	}
	localTopic.WaitUntilNoPublishers()
}
