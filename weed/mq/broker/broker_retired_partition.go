package broker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// retiredReaderTTL bounds how long a retired range's reader is reused, so a
// retention purge by another broker shows within it.
const retiredReaderTTL = 30 * time.Second

type retiredReader struct {
	buffer  *log_buffer.LogBuffer
	created time.Time
}

// sameGeneration reports whether a and b are the same range of the same
// generation, as their directory names it.
func sameGeneration(t topic.Topic, a, b topic.Partition) bool {
	return topic.PartitionDir(t, a) == topic.PartitionDir(t, b)
}

// retiredPartitionReader returns a read-only log buffer over the files of
// partition when it names a generation the topic no longer assigns and whose
// fence is sealed, so it takes no more writes; nil means the partition is not
// one, and is served as before. Any broker answers, holding the range or not.
func (b *MessageQueueBroker) retiredPartitionReader(ctx context.Context, t topic.Topic, partition topic.Partition) (*log_buffer.LogBuffer, error) {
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
	b.retiredReadersMu.Lock()
	if r := b.retiredReaders[dir]; r != nil && time.Since(r.created) < retiredReaderTTL {
		b.retiredReadersMu.Unlock()
		return r.buffer, nil
	}
	b.retiredReadersMu.Unlock()

	fence, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(topic.PartitionFencePath(t, partition)))
	if errors.Is(err, filer_pb.ErrNotFound) || (err == nil && (fence == nil || !fenceSealed(fence))) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r, err := b.getOffsetRangeFromChunkMetadata(ctx, t, partition)
	if err != nil {
		return nil, fmt.Errorf("%s offsets: %w", dir, err)
	}
	earliest, highWaterMark := r.Bounds()
	buffer := log_buffer.NewLogBuffer("retired-"+dir, time.Hour, nil, logstore.GenMergedReadFunc(b, t, partition), nil)
	// nothing is written to it, so it is stopped at once and serves reads from the files
	buffer.ShutdownLogBuffer()
	buffer.WaitForShutdown()
	if err := buffer.InitializeOffsetFromExistingData(func() (int64, error) { return highWaterMark - 1, nil }); err != nil {
		return nil, err
	}
	buffer.SetLogStartOffset(earliest)

	b.retiredReadersMu.Lock()
	defer b.retiredReadersMu.Unlock()
	if b.retiredReaders == nil {
		b.retiredReaders = map[string]*retiredReader{}
	}
	for key, stale := range b.retiredReaders {
		if time.Since(stale.created) >= retiredReaderTTL {
			delete(b.retiredReaders, key)
		}
	}
	b.retiredReaders[dir] = &retiredReader{buffer: buffer, created: time.Now()}
	return buffer, nil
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
