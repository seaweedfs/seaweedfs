package broker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// retiredReaderTTL bounds how long a retired range's reader is reused, so a
// retention purge by another broker shows within it.
const retiredReaderTTL = 30 * time.Second

// partitionLog is what a fetch reads: a live partition's log buffer, or the
// stored files of a retired range.
type partitionLog interface {
	ReadMessagesAtOffset(startOffset int64, maxMessages, maxBytes int) ([]*filer_pb.LogEntry, int64, int64, bool, error)
	GetLogStartOffset() int64
}

// retiredReader reads a retired range from its files alone; it holds no
// write buffer, only the chunks it has read.
type retiredReader struct {
	readFromDisk                  log_buffer.LogReadFromDiskFuncType
	chunks                        *log_buffer.DiskChunkCache
	logStartOffset, highWaterMark int64
	created                       time.Time
}

func (r *retiredReader) ReadMessagesAtOffset(startOffset int64, maxMessages, maxBytes int) ([]*filer_pb.LogEntry, int64, int64, bool, error) {
	messages, nextOffset, endOfPartition, err := log_buffer.ReadFlushedMessagesAtOffset(r.readFromDisk, r.chunks, r.logStartOffset, r.highWaterMark, startOffset, maxMessages, maxBytes)
	return messages, nextOffset, r.highWaterMark, endOfPartition, err
}

func (r *retiredReader) GetLogStartOffset() int64 { return r.logStartOffset }

// sameGeneration reports whether a and b are the same range of the same
// generation, as their directory names it.
func sameGeneration(t topic.Topic, a, b topic.Partition) bool {
	return topic.PartitionDir(t, a) == topic.PartitionDir(t, b)
}

// retiredPartitionReader returns a read-only reader of the files of partition
// when it names a generation the topic no longer assigns and whose fence is
// sealed, so it takes no more writes; nil means the partition is not one, and
// is served as before. Any broker answers, holding the range or not.
func (b *MessageQueueBroker) retiredPartitionReader(ctx context.Context, t topic.Topic, partition topic.Partition) (*retiredReader, error) {
	if partition.UnixTimeNs == 0 || b.localTopicManager == nil {
		return nil, nil
	}
	if p := b.localTopicManager.GetLocalPartition(t, partition); p != nil && sameGeneration(t, p.Partition, partition) {
		return nil, nil
	}
	conf, err := b.getTopicConfFromCache(ctx, t)
	if err != nil || conf == nil {
		return nil, nil
	}
	for _, assignment := range conf.BrokerPartitionAssignments {
		if sameGeneration(t, topic.FromPbPartition(assignment.Partition), partition) {
			return nil, nil
		}
	}

	dir := topic.PartitionDir(t, partition)
	if r := b.cachedRetiredReader(dir); r != nil {
		return r, nil
	}
	fence, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(topic.PartitionFencePath(t, partition)))
	if errors.Is(err, filer_pb.ErrNotFound) || (err == nil && (fence == nil || !fenceSealed(fence))) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	stored, err := b.getOffsetRangeFromChunkMetadata(ctx, t, partition)
	if err != nil {
		return nil, fmt.Errorf("%s offsets: %w", dir, err)
	}
	r := &retiredReader{
		readFromDisk: logstore.GenMergedReadFunc(b, t, partition),
		chunks:       log_buffer.NewDiskChunkCache(),
		created:      time.Now(),
	}
	r.logStartOffset, r.highWaterMark = stored.Bounds()

	b.retiredReadersMu.Lock()
	defer b.retiredReadersMu.Unlock()
	if b.retiredReaders == nil {
		b.retiredReaders = map[string]*retiredReader{}
	}
	b.retiredReaders[dir] = r
	return r, nil
}

// cachedRetiredReader returns the reader of dir while it is fresh, dropping
// every reader past retiredReaderTTL on the way.
func (b *MessageQueueBroker) cachedRetiredReader(dir string) *retiredReader {
	b.retiredReadersMu.Lock()
	defer b.retiredReadersMu.Unlock()
	for key, r := range b.retiredReaders {
		if time.Since(r.created) >= retiredReaderTTL {
			delete(b.retiredReaders, key)
		}
	}
	return b.retiredReaders[dir]
}

// sealOrphanedPartitions finishes the drains a repartition did not get to: a
// balancer that stopped between saving the new topic.conf and draining left
// the old ranges unsealed, and nothing else looks at a range topic.conf no
// longer names, nor reads one that is not sealed.
func (b *MessageQueueBroker) sealOrphanedPartitions(ctx context.Context) {
	topics, err := b.listStoredTopics(ctx)
	if err != nil {
		glog.Warningf("list topics to finish their drains: %v", err)
	}
	for _, t := range topics {
		// a filer or holder that stops answering must not hold up the other topics or the next pass
		passCtx, cancel := context.WithTimeout(ctx, generationPassTimeout)
		orphans, err := b.orphanedPartitions(passCtx, t)
		if err != nil {
			glog.Warningf("find the unfinished drains of %s: %v", t, err)
		}
		for _, orphan := range orphans {
			if err := b.drainOrphanedPartition(passCtx, t, orphan.partition, orphan.fence); err != nil {
				glog.Warningf("finish the drain of %s %s: %v", t, orphan.partition, err)
			}
		}
		cancel()
	}
}

type orphanedPartition struct {
	partition topic.Partition
	fence     *filer_pb.Entry
}

// orphanedPartitions lists t's ranges that topic.conf does not name and whose
// fence is unsealed. It decides under topicConfLock from topic.conf as stored,
// not as cached, so a repartition saving meanwhile, or a cache a new balancer
// has not refreshed yet, cannot make a current range look orphaned.
func (b *MessageQueueBroker) orphanedPartitions(ctx context.Context, t topic.Topic) ([]orphanedPartition, error) {
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	conf, err := b.fca.ReadTopicConfFromFiler(ctx, t)
	if err != nil {
		return nil, fmt.Errorf("read topic.conf: %w", err)
	}
	stored, err := b.storedPartitions(ctx, t)
	if err != nil {
		return nil, fmt.Errorf("list partitions: %w", err)
	}
	var orphans []orphanedPartition
	for _, p := range stored {
		if slices.ContainsFunc(conf.GetBrokerPartitionAssignments(), func(a *mq_pb.BrokerPartitionAssignment) bool {
			return sameGeneration(t, topic.FromPbPartition(a.Partition), p)
		}) {
			continue
		}
		fence, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(topic.PartitionFencePath(t, p)))
		if err != nil || fence == nil || fenceSealed(fence) {
			continue
		}
		orphans = append(orphans, orphanedPartition{partition: p, fence: fence})
	}
	return orphans, nil
}

// drainOrphanedPartition asks the broker holding the range's fence to drain
// it, which flushes what it still holds and seals the fence. A holder that
// does not answer within half the time left is drained here, which seals the
// fence only once nobody has renewed it for fenceSealWait.
func (b *MessageQueueBroker) drainOrphanedPartition(ctx context.Context, t topic.Topic, p topic.Partition, fence *filer_pb.Entry) error {
	epoch, _ := fenceEpoch(fence)
	assignment := &mq_pb.BrokerPartitionAssignment{Partition: p.ToPbPartition(), LeaderBroker: string(fence.Extended[mq.ExtendedAttrFenceWriter]), Epoch: epoch}
	if holder := pb.ServerAddress(assignment.LeaderBroker); holder != "" && !holder.Equals(b.option.BrokerAddress()) {
		// the fallback below needs time of its own
		holderCtx, cancel := context.WithCancel(ctx)
		if deadline, ok := ctx.Deadline(); ok {
			holderCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		}
		err := b.assignTopicPartitionsToBrokers(holderCtx, t.ToPbTopic(), []*mq_pb.BrokerPartitionAssignment{assignment}, false)
		cancel()
		if err == nil {
			return nil
		}
		glog.V(0).Infof("holder of %s %s did not drain it: %v", t, p, err)
	}
	_, err := b.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: t.ToPbTopic(), BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment}, IsDraining: true,
	})
	return err
}

// listRetiredPartitions lists the sealed ranges of t's earlier generations that
// the topic no longer assigns and that still hold data.
func (b *MessageQueueBroker) listRetiredPartitions(ctx context.Context, t topic.Topic, conf *mq_pb.ConfigureTopicResponse) ([]*mq_pb.RetiredPartition, error) {
	stored, err := b.storedPartitions(ctx, t)
	if err != nil {
		return nil, err
	}
	var retired []*mq_pb.RetiredPartition
	for _, p := range stored {
		if slices.ContainsFunc(conf.GetBrokerPartitionAssignments(), func(a *mq_pb.BrokerPartitionAssignment) bool {
			return sameGeneration(t, topic.FromPbPartition(a.Partition), p)
		}) {
			continue
		}
		fence, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(topic.PartitionFencePath(t, p)))
		if errors.Is(err, filer_pb.ErrNotFound) || (err == nil && (fence == nil || !fenceSealed(fence))) {
			continue
		}
		if err != nil {
			return nil, err
		}
		r, err := b.getOffsetRangeFromChunkMetadata(ctx, t, p)
		if err != nil {
			return nil, err
		}
		if earliest, highWaterMark := r.Bounds(); highWaterMark > earliest {
			retired = append(retired, &mq_pb.RetiredPartition{Partition: p.ToPbPartition(), LogStartOffset: earliest, HighWaterMark: highWaterMark})
		}
	}
	return retired, nil
}

// storedPartitions lists the ranges of every generation of t found in the filer.
func (b *MessageQueueBroker) storedPartitions(ctx context.Context, t topic.Topic) (partitions []topic.Partition, err error) {
	err = b.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		partitions = nil
		var versions []string
		if err := filer_pb.SeaweedList(ctx, client, t.Dir(), "", func(entry *filer_pb.Entry, isLast bool) error {
			if _, parseErr := topic.ParseTopicVersion(entry.Name); entry.IsDirectory && parseErr == nil {
				versions = append(versions, entry.Name)
			}
			return nil
		}, "", false, math.MaxInt32); err != nil {
			return err
		}
		for _, version := range versions {
			versionTime, _ := topic.ParseTopicVersion(version)
			if err := filer_pb.SeaweedList(ctx, client, t.Dir()+"/"+version, "", func(entry *filer_pb.Entry, isLast bool) error {
				if start, stop := topic.ParsePartitionBoundary(entry.Name); entry.IsDirectory && start != stop {
					partitions = append(partitions, topic.Partition{RingSize: pub_balancer.MaxPartitionCount, RangeStart: start, RangeStop: stop, UnixTimeNs: versionTime.UnixNano()})
				}
				return nil
			}, "", false, math.MaxInt32); err != nil {
				return err
			}
		}
		return nil
	})
	return partitions, err
}
