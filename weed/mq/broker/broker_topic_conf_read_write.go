package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// topicConfTimeout bounds the filer and broker calls made while holding topicConfLock.
var topicConfTimeout = 30 * time.Second

// topicConfMutex is a mutex whose wait ends with the waiter's context, so a
// holder stuck on the filer does not stall every caller queued behind it.
type topicConfMutex struct {
	once sync.Once
	held chan struct{}
}

func (m *topicConfMutex) lock(ctx context.Context) error {
	m.once.Do(func() { m.held = make(chan struct{}, 1) })
	// select picks at random when both are ready, so a caller already gone could still take it
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.held <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *topicConfMutex) unlock() {
	<-m.held
}

// lockTopicConf takes topicConfLock unless ctx ends first. The context it returns
// bounds the calls made while holding the lock; unlock cancels it.
func (b *MessageQueueBroker) lockTopicConf(ctx context.Context) (context.Context, func(), error) {
	if err := b.topicConfLock.lock(ctx); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	ctx, cancel := context.WithTimeout(ctx, topicConfTimeout)
	return ctx, func() {
		cancel()
		b.topicConfLock.unlock()
	}, nil
}

// topicConfSaveAttempts bounds how often a read-modify-write of topic.conf is
// redone after another writer changed topic.conf between its read and its save.
const topicConfSaveAttempts = 3

// retryTopicConfChange runs change, a read-modify-write of t's topic.conf, again
// while its save finds topic.conf changed since its read.
func retryTopicConfChange(t topic.Topic, change func() error) error {
	for range topicConfSaveAttempts {
		if err := change(); !errors.Is(err, topic.ErrConfChanged) {
			return err
		}
	}
	return status.Errorf(codes.Unavailable, "topic %s conf kept changing under this broker's update", t)
}

// errGenerationNotAssigned refuses a client naming a generation of a range other
// than the one the topic assigns, which the range's live partition does not hold.
var errGenerationNotAssigned = errors.New("partition generation is not the assigned one")

// GetOrGenerateLocalPartition matches a range alone, as clients that name no
// generation expect; one that names a generation gets only that generation.
func (b *MessageQueueBroker) GetOrGenerateLocalPartition(t topic.Topic, partition topic.Partition) (localTopicPartition *topic.LocalPartition, getOrGenError error) {
	// get or generate a local partition using cached topic config
	conf, err := b.getTopicConfFromCache(context.Background(), t)
	if err != nil {
		glog.Errorf("topic %v not found: %v", t, err)
		return nil, fmt.Errorf("topic %v not found: %w", t, err)
	}
	if partition.UnixTimeNs != 0 {
		for _, assignment := range conf.BrokerPartitionAssignments {
			if assigned := topic.FromPbPartition(assignment.Partition); assigned.LogicalEquals(partition) && !sameGeneration(t, assigned, partition) {
				return nil, fmt.Errorf("topic %v partition %v assigned as %v: %w", t, partition, assigned, errGenerationNotAssigned)
			}
		}
	}

	localTopicPartition, _, getOrGenError = b.doGetOrGenLocalPartition(t, partition, conf)
	if getOrGenError != nil {
		glog.Errorf("topic %v partition %v not setup: %v", t, partition, getOrGenError)
		return nil, fmt.Errorf("topic %v partition %v not setup: %w", t, partition, getOrGenError)
	}
	if localTopicPartition != nil && partition.UnixTimeNs != 0 && !sameGeneration(t, localTopicPartition.Partition, partition) {
		return nil, fmt.Errorf("topic %v partition %v loaded as %v: %w", t, partition, localTopicPartition.Partition, errGenerationNotAssigned)
	}
	if localTopicPartition != nil && partition.UnixTimeNs != 0 && !assignsGeneration(t, conf, partition) {
		// loaded but no longer assigned: its drain is pending and nothing has sealed it,
		// so it may still change; the cache may also predate the assignment that loaded it
		b.invalidateTopicCache(t)
		if conf, err = b.getTopicConfFromCache(context.Background(), t); err != nil || !assignsGeneration(t, conf, partition) {
			return nil, fmt.Errorf("topic %v partition %v is not assigned: %w", t, partition, errGenerationNotAssigned)
		}
	}
	return localTopicPartition, nil
}

func assignsGeneration(t topic.Topic, conf *mq_pb.ConfigureTopicResponse, partition topic.Partition) bool {
	return slices.ContainsFunc(conf.GetBrokerPartitionAssignments(), func(a *mq_pb.BrokerPartitionAssignment) bool {
		return sameGeneration(t, topic.FromPbPartition(a.Partition), partition)
	})
}

// invalidateTopicCache removes a topic from the unified cache
// Should be called when a topic is created, deleted, or config is updated
func (b *MessageQueueBroker) invalidateTopicCache(t topic.Topic) {
	topicKey := t.String()
	b.topicCacheMu.Lock()
	delete(b.topicCache, topicKey)
	b.topicCacheMu.Unlock()
	glog.V(4).Infof("Invalidated topic cache for %s", topicKey)
}

// getTopicConfFromCache reads topic configuration with caching
// Returns the config or error if not found. Uses unified cache to avoid expensive filer reads.
// On cache miss, validates broker assignments to ensure they're still active (14% CPU overhead).
// This is the public API for reading topic config - always use this instead of direct filer reads.
func (b *MessageQueueBroker) getTopicConfFromCache(ctx context.Context, t topic.Topic) (*mq_pb.ConfigureTopicResponse, error) {
	topicKey := t.String()

	// Check unified cache first
	b.topicCacheMu.RLock()
	if entry, found := b.topicCache[topicKey]; found {
		if time.Now().Before(entry.expiresAt) {
			conf := entry.conf
			b.topicCacheMu.RUnlock()

			// If conf is nil, topic was cached as non-existent
			if conf == nil {
				glog.V(4).Infof("Topic cache HIT for %s: topic doesn't exist", topicKey)
				return nil, fmt.Errorf("topic %v not found (cached)", t)
			}

			glog.V(4).Infof("Topic cache HIT for %s (skipping assignment validation)", topicKey)
			// Cache hit - return immediately without validating assignments
			// Assignments were validated when we first cached this config
			return conf, nil
		}
	}
	b.topicCacheMu.RUnlock()

	// Cache miss or expired - read from filer
	glog.V(4).Infof("Topic cache MISS for %s, reading from filer", topicKey)
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	var conf *mq_pb.ConfigureTopicResponse
	var readConfErr error
	var hasChanges bool
	var validatedAt time.Time
	var epochs []int64
	saveErr := retryTopicConfChange(t, func() error {
		var entry *filer_pb.Entry
		if conf, entry, readConfErr = b.fca.ReadTopicConfFromFilerWithMetadata(ctx, t); readConfErr != nil {
			return nil
		}
		// Validate broker assignments before caching (NOT holding cache lock)
		// This ensures cached configs always have valid broker assignments
		// Only done on cache miss (not on every lookup), saving 14% CPU
		glog.V(4).Infof("Validating broker assignments for %s", topicKey)
		validatedAt = time.Now()
		epochs = assignmentEpochs(conf)
		if hasChanges = b.ensureTopicActiveAssignmentsUnsafe(t, conf); !hasChanges {
			return nil
		}
		glog.V(0).Infof("topic %v partition assignments updated due to broker changes", t)
		// Save updated assignments to filer immediately to ensure persistence
		return b.fca.SaveTopicConfToFiler(ctx, t, conf, entry)
	})

	if readConfErr != nil {
		// Only negative-cache when the filer definitively reports topic.conf is
		// missing. Transient errors (timeouts, connection blips) must not poison
		// the cache, otherwise the topic appears to vanish for the full TTL even
		// though it still exists on disk.
		if errors.Is(readConfErr, filer_pb.ErrNotFound) {
			b.topicCacheMu.Lock()
			b.topicCache[topicKey] = &topicCacheEntry{
				conf:      nil,
				expiresAt: time.Now().Add(b.topicCacheTTL),
			}
			b.topicCacheMu.Unlock()
			glog.V(4).Infof("Topic cached as non-existent: %s", topicKey)
		}
		return nil, fmt.Errorf("topic %v not found: %w", t, readConfErr)
	}

	if hasChanges {
		if saveErr != nil {
			glog.Errorf("failed to save updated topic config for %s: %v", topicKey, saveErr)
			// Don't cache on error - let next request retry
			return conf, saveErr
		}
		b.assignNewGenerations(t, conf, epochs)
		// CRITICAL FIX: Invalidate cache while holding lock to prevent race condition
		// Before the fix, between checking the cache and invalidating it, another goroutine
		// could read stale data. Now we hold the lock throughout.
		b.topicCacheMu.Lock()
		delete(b.topicCache, topicKey)
		// Cache the updated config with validated assignments
		b.topicCache[topicKey] = &topicCacheEntry{
			conf:      conf,
			expiresAt: b.topicConfExpiry(validatedAt),
		}
		b.topicCacheMu.Unlock()
		glog.V(4).Infof("Updated cache for %s after assignment update", topicKey)
		return conf, nil
	}

	// Positive cache: topic exists with validated assignments
	b.topicCacheMu.Lock()
	b.topicCache[topicKey] = &topicCacheEntry{
		conf:      conf,
		expiresAt: b.topicConfExpiry(validatedAt),
	}
	b.topicCacheMu.Unlock()
	glog.V(4).Infof("Topic config cached for %s", topicKey)

	return conf, nil
}

func (b *MessageQueueBroker) doGetOrGenLocalPartition(t topic.Topic, partition topic.Partition, conf *mq_pb.ConfigureTopicResponse) (localPartition *topic.LocalPartition, isGenerated bool, err error) {
	for {
		b.accessLock.Lock()
		localPartition = b.localTopicManager.GetLocalPartition(t, partition)
		for b.retireStaleLeader(t, localPartition, b.assignedLeaderEpoch(partition, conf)) {
			localPartition = b.localTopicManager.GetLocalPartition(t, partition)
		}
		if localPartition != nil {
			b.accessLock.Unlock()
			return localPartition, false, nil
		}
		if b.localTopicManager.RetiringPartition(t, partition) != nil {
			// its flush takes accessLock, so wait without it
			b.accessLock.Unlock()
			b.localTopicManager.WaitRetired(context.Background(), t, partition)
			continue
		}
		localPartition, isGenerated, err = b.genLocalPartitionFromFiler(t, partition, conf)
		b.accessLock.Unlock()
		if err != nil {
			return nil, false, err
		}
		return localPartition, isGenerated, nil
	}
}

// assignedLeaderEpoch is the epoch of conf's assignment making this broker the
// partition's leader, or 0 if conf names another leader.
func (b *MessageQueueBroker) assignedLeaderEpoch(partition topic.Partition, conf *mq_pb.ConfigureTopicResponse) int64 {
	for _, assignment := range conf.BrokerPartitionAssignments {
		if pb.ServerAddress(assignment.LeaderBroker).Equals(b.option.BrokerAddress()) && partition.LogicalEquals(topic.FromPbPartition(assignment.Partition)) {
			return assignment.Epoch
		}
	}
	return 0
}

func (b *MessageQueueBroker) genLocalPartitionFromFiler(t topic.Topic, partition topic.Partition, conf *mq_pb.ConfigureTopicResponse) (localPartition *topic.LocalPartition, isGenerated bool, err error) {
	self := b.option.BrokerAddress()
	glog.V(4).Infof("genLocalPartitionFromFiler for %s %s, self=%s", t, partition, self)
	glog.V(4).Infof("conf.BrokerPartitionAssignments: %v", conf.BrokerPartitionAssignments)
	for _, assignment := range conf.BrokerPartitionAssignments {
		assignmentPartition := topic.FromPbPartition(assignment.Partition)
		glog.V(4).Infof("checking assignment: LeaderBroker=%s, Partition=%s", assignment.LeaderBroker, assignmentPartition)
		glog.V(4).Infof("comparing self=%s with LeaderBroker=%s: %v", self, assignment.LeaderBroker, pb.ServerAddress(assignment.LeaderBroker).Equals(self))
		glog.V(4).Infof("comparing partition=%s with assignmentPartition=%s: %v", partition.String(), assignmentPartition.String(), partition.Equals(assignmentPartition))
		glog.V(4).Infof("logical comparison (RangeStart, RangeStop only): %v", partition.LogicalEquals(assignmentPartition))
		glog.V(4).Infof("partition details: RangeStart=%d, RangeStop=%d, RingSize=%d, UnixTimeNs=%d", partition.RangeStart, partition.RangeStop, partition.RingSize, partition.UnixTimeNs)
		glog.V(4).Infof("assignmentPartition details: RangeStart=%d, RangeStop=%d, RingSize=%d, UnixTimeNs=%d", assignmentPartition.RangeStart, assignmentPartition.RangeStop, assignmentPartition.RingSize, assignmentPartition.UnixTimeNs)
		if pb.ServerAddress(assignment.LeaderBroker).Equals(self) && partition.LogicalEquals(assignmentPartition) {
			partition = assignmentPartition
			glog.V(4).Infof("Creating local partition for %s %s", t, partition)
			if localPartition, err = b.newLeaderPartition(t, partition, assignment); err != nil {
				return nil, false, err
			}

			if !b.localTopicManager.AddLocalPartition(t, localPartition) {
				localPartition.Shutdown()
				return nil, false, fmt.Errorf("broker is stopping")
			}
			go b.watchReplica(t, partition, localPartition, assignment.Epoch)
			go b.purgeLoadedPartition(t, localPartition)
			isGenerated = true
			glog.V(4).Infof("Successfully added local partition %s %s to localTopicManager", t, partition)
			break
		}
	}

	if !isGenerated {
		glog.V(4).Infof("No matching assignment found for %s %s", t, partition)
	}

	return localPartition, isGenerated, nil
}

// ensureTopicActiveAssignmentsUnsafe validates that partition assignments reference active brokers
// Returns true if assignments were changed. Caller must save config to filer if hasChanges=true.
// Note: Assumes caller holds topicCacheMu lock or is OK with concurrent access to conf
func (b *MessageQueueBroker) ensureTopicActiveAssignmentsUnsafe(t topic.Topic, conf *mq_pb.ConfigureTopicResponse) (hasChanges bool) {
	// Only the balancer knows which brokers are live, and only once they have reconnected to it.
	if !b.isLockOwner() || !b.balancerSettled() {
		return false
	}
	hasChanges = pub_balancer.EnsureAssignmentsToActiveBrokers(b.PubBalancer.Brokers, 1, conf.BrokerPartitionAssignments)
	return hasChanges
}

// ensureTopicActiveAssignments repairs conf, read from topic.conf as entry, and
// saves the repair while topic.conf is still entry.
func (b *MessageQueueBroker) ensureTopicActiveAssignments(ctx context.Context, t topic.Topic, conf *mq_pb.ConfigureTopicResponse, entry *filer_pb.Entry) (err error) {
	// Validate and save if needed
	epochs := assignmentEpochs(conf)
	hasChanges := b.ensureTopicActiveAssignmentsUnsafe(t, conf)
	if hasChanges {
		glog.V(0).Infof("topic %v partition updated assignments: %v", t, conf.BrokerPartitionAssignments)
		if err = b.fca.SaveTopicConfToFiler(ctx, t, conf, entry); err != nil {
			return err
		}
		b.invalidateTopicCache(t)
		b.assignNewGenerations(t, conf, epochs)
	}

	return err
}

func assignmentEpochs(conf *mq_pb.ConfigureTopicResponse) []int64 {
	epochs := make([]int64, len(conf.BrokerPartitionAssignments))
	for i, assignment := range conf.BrokerPartitionAssignments {
		epochs[i] = assignment.Epoch
	}
	return epochs
}

// assignNewGenerations hands each assignment a saved repair moved past its epoch in
// epochs to the leader, so a loaded copy retires and reloads with the new follower
// instead of serving the old generation until the leader's cached topic.conf expires.
func (b *MessageQueueBroker) assignNewGenerations(t topic.Topic, conf *mq_pb.ConfigureTopicResponse, epochs []int64) {
	for i, assignment := range conf.BrokerPartitionAssignments {
		if i < len(epochs) && assignment.Epoch != epochs[i] && assignment.LeaderBroker != "" {
			b.pendingGenerations.add(t, proto.Clone(assignment).(*mq_pb.BrokerPartitionAssignment))
		}
	}
	// the repair loop sends them, as the leader may wait out its old copy's last flush
	select {
	case b.generationsPending <- struct{}{}:
	default:
	}
}

// initializePartitionOffsetFromExistingData continues the partition's offsets above
// what is already stored, starts its log at the earliest stored offset, names its
// windows no earlier than the newest stored log file, and stamps new messages after
// the newest time the stored files record, which a leader with a slower clock would
// otherwise stamp earlier. A partition whose stored offsets cannot be read is not served.
func (b *MessageQueueBroker) initializePartitionOffsetFromExistingData(localPartition *topic.LocalPartition, t topic.Topic, partition topic.Partition) error {
	var earliestOffset int64
	err := localPartition.LogBuffer.InitializeOffsetFromExistingData(func() (int64, error) {
		r, err := b.getOffsetRangeFromChunkMetadata(context.Background(), t, partition)
		localPartition.Fence.NoteLogFileTime(r.NewestLogFileTime())
		localPartition.LogBuffer.LastTsNs.Store(r.NewestTsNs())
		var highWaterMark int64
		earliestOffset, highWaterMark = r.Bounds()
		if err == nil {
			earliestOffset, highWaterMark, err = b.tieredOffsetBounds(context.Background(), t, partition, earliestOffset, highWaterMark)
		}
		return highWaterMark - 1, err
	})
	if err != nil {
		return fmt.Errorf("topic %s partition %s: %w", t, partition, err)
	}
	localPartition.LogBuffer.SetLogStartOffset(earliestOffset)
	return nil
}

// tieredOffsetBounds widens the bounds of a partition's own files by what its
// topic's table holds: its first offset is the table's lowest, and its next
// offset is never below the table's high-water mark.
func (b *MessageQueueBroker) tieredOffsetBounds(ctx context.Context, t topic.Topic, partition topic.Partition, logStart, highWaterMark int64) (int64, int64, error) {
	view, err := b.topicTableView(ctx, t, topictable.ViewRefresh)
	if err != nil || view == nil {
		return logStart, highWaterMark, err
	}
	name := topictable.PartitionName(t, partition)
	return view.LogStart(name, logStart), max(highWaterMark, view.Mark(name)), nil
}

// getOffsetRangeFromChunkMetadata reads the offset range recorded on the partition's files.
func (b *MessageQueueBroker) getOffsetRangeFromChunkMetadata(ctx context.Context, t topic.Topic, partition topic.Partition) (r mq.OffsetRange, err error) {
	if b.fca == nil {
		return r, fmt.Errorf("filer client accessor not available")
	}
	err = b.fca.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var scanErr error
		r, scanErr = mq.ReadOffsetRange(ctx, client, topic.PartitionDir(t, partition))
		return scanErr
	})
	return
}
