package topic

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// PublishWithOffset appends the message and returns the offset the buffer gave it.
func (p *LocalPartition) PublishWithOffset(message *mq_pb.DataMessage) (int64, error) {
	offset, err := p.addToBuffer(message)
	if err != nil {
		return 0, fmt.Errorf("failed to add message to buffer: %w", err)
	}

	// Track publish activity for idle cleanup (consistent with Publish method)
	p.UpdateActivity()

	// Send to follower if needed (same logic as original Publish)
	if p.publishFolloweMeStream != nil {
		if followErr := p.publishFolloweMeStream.Send(&mq_pb.PublishFollowMeRequest{
			Message: &mq_pb.PublishFollowMeRequest_Data{
				Data: message,
			},
		}); followErr != nil {
			return 0, fmt.Errorf("send to follower %s: %v", p.Follower, followErr)
		}
	} else {
		atomic.StoreInt64(&p.AckTsNs, message.TsNs)
	}

	return offset, nil
}

// addToBuffer has the buffer assign the offset under its own lock, so offsets
// stay in append order across publishers.
func (p *LocalPartition) addToBuffer(message *mq_pb.DataMessage) (int64, error) {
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
		return 0, fmt.Errorf("failed to add log entry to buffer: %w", err)
	}
	return logEntry.Offset, nil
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
