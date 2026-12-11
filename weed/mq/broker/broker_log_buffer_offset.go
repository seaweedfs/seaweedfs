package broker

import (
	"context"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
)

// GetPartitionOffsetInfoInternal reports offsets from the loaded partition's buffer, which
// assigns them and tracks the earliest one retained, or from the ranges stored on disk
// when this broker has not loaded it.
func (b *MessageQueueBroker) GetPartitionOffsetInfoInternal(t topic.Topic, p topic.Partition) (*PartitionOffsetInfo, error) {
	var earliestOffset, highWaterMark, activeSubscriptions int64
	if localPartition := b.localTopicManager.GetLocalPartition(t, p); localPartition != nil {
		earliestOffset = localPartition.LogBuffer.GetLogStartOffset()
		highWaterMark = localPartition.LogBuffer.GetOffset()
		activeSubscriptions = int64(localPartition.Subscribers.Size())
	} else {
		r, err := b.getOffsetRangeFromChunkMetadata(context.Background(), t, p)
		if err != nil {
			return nil, err
		}
		earliestOffset, highWaterMark = r.Bounds()
	}
	return &PartitionOffsetInfo{
		Topic:               t,
		Partition:           p,
		EarliestOffset:      earliestOffset,
		LatestOffset:        highWaterMark - 1,
		HighWaterMark:       highWaterMark,
		RecordCount:         highWaterMark - earliestOffset,
		ActiveSubscriptions: activeSubscriptions,
	}, nil
}

// PartitionOffsetInfo provides offset information for a partition (broker-specific)
type PartitionOffsetInfo struct {
	Topic               topic.Topic
	Partition           topic.Partition
	EarliestOffset      int64
	LatestOffset        int64
	HighWaterMark       int64
	RecordCount         int64
	ActiveSubscriptions int64
}
