package topic

import (
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// PublishWithOffset appends the message and returns the offset the buffer gave it.
// On a replicated partition the entry is queued for the follower in offset order.
func (p *LocalPartition) PublishWithOffset(message *mq_pb.DataMessage) (int64, error) {
	p.publishMu.Lock()
	if p.Replica != nil && p.Replica.Err() != nil {
		// a broken pair stores nothing new; the publisher resends to the next pair
		p.publishMu.Unlock()
		return 0, p.Replica.Err()
	}
	entry, err := p.addToBuffer(message)
	if err == nil && p.Replica != nil {
		err = p.Replica.Send(entry)
	}
	p.publishMu.Unlock()
	if err != nil {
		return 0, err
	}
	p.UpdateActivity()
	return entry.Offset, nil
}

// addToBuffer has the buffer assign the offset under its own lock, so offsets
// stay in append order across publishers.
func (p *LocalPartition) addToBuffer(message *mq_pb.DataMessage) (*filer_pb.LogEntry, error) {
	processingTsNs := message.TsNs
	if processingTsNs == 0 {
		processingTsNs = time.Now().UnixNano()
	}
	logEntry := &filer_pb.LogEntry{
		TsNs:             processingTsNs,
		PartitionKeyHash: util.HashToInt32(message.Key),
		Data:             message.Value,
		Key:              message.Key,
		Offset:           -1,
	}
	if err := p.LogBuffer.AddLogEntryToBuffer(logEntry); err != nil {
		return nil, fmt.Errorf("failed to add log entry to buffer: %w", err)
	}
	return logEntry, nil
}

// GetOffsetInfo returns offset information for this partition
// Used for debugging and monitoring partition offset state
func (p *LocalPartition) GetOffsetInfo() map[string]interface{} {
	return map[string]interface{}{
		"partition_ring_size":   p.RingSize,
		"partition_range_start": p.RangeStart,
		"partition_range_stop":  p.RangeStop,
		"partition_unix_time":   p.UnixTimeNs,
		"buffer_name":           p.LogBuffer.GetName(),
		"buffer_offset":         p.LogBuffer.GetOffset(),
	}
}
