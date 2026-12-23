package integration

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// FetchMessagesStateless fetches messages using the Kafka-style stateless FetchMessage RPC
// This is the long-term solution that eliminates all Subscribe loop complexity
//
// Benefits over SubscribeMessage:
// 1. No broker-side session state
// 2. No shared Subscribe loops
// 3. No stream corruption from concurrent seeks
// 4. Simple request/response pattern
// 5. Natural support for concurrent reads
//
// This is how Kafka works - completely stateless per-fetch
func (bc *BrokerClient) FetchMessagesStateless(ctx context.Context, topic string, partition int32, startOffset int64, maxRecords int, consumerGroup string, consumerID string) ([]*SeaweedRecord, error) {
	glog.V(4).Infof("[FETCH-STATELESS] Fetching from %s-%d at offset %d, maxRecords=%d",
		topic, partition, startOffset, maxRecords)

	// Get actual partition assignment from broker
	actualPartition, leader, err := bc.getActualPartitionAssignment(ctx, topic, partition)
	if err != nil {
		return nil, leaderLost(ctx, fmt.Errorf("failed to get partition assignment: %w", err))
	}

	// Create FetchMessage request
	req := &mq_pb.FetchMessageRequest{
		Topic: &schema_pb.Topic{
			Namespace: "kafka", // Kafka gateway always uses "kafka" namespace
			Name:      topic,
		},
		Partition:     actualPartition,
		StartOffset:   startOffset,
		MaxMessages:   int32(maxRecords),
		MaxBytes:      4 * 1024 * 1024, // 4MB default
		MaxWaitMs:     100,             // 100ms wait for data (long poll)
		MinBytes:      0,               // Return immediately if any data available
		ConsumerGroup: consumerGroup,
		ConsumerId:    consumerID,
	}

	// Get timeout from context (set by Kafka fetch request)
	// This respects the client's MaxWaitTime
	// Note: We use a default of 100ms above, but if context has shorter timeout, use that

	// Call FetchMessage RPC (simple request/response)
	resp, err := bc.fetchMessage(ctx, leader, req)
	if err != nil {
		return nil, leaderLost(ctx, fmt.Errorf("FetchMessage RPC failed: %w", err))
	}

	// The caller retries at startOffset, or resets the consumer when the offset is out of range.
	if resp.Error != "" {
		switch MapBrokerErrorToKafka(resp.ErrorCode) {
		case kafkaErrorCodeKafkaStorageError:
			return nil, fmt.Errorf("%w: broker error: %s (code=%d)", ErrKafkaStorageError, resp.Error, resp.ErrorCode)
		case kafkaErrorCodeOffsetOutOfRange:
			return nil, fmt.Errorf("%w: broker error: %s (code=%d, log start %d)", ErrOffsetOutOfRange, resp.Error, resp.ErrorCode, resp.LogStartOffset)
		}
		if resp.ErrorCode == partitionNotOnBroker {
			return nil, fmt.Errorf("%w: broker error: %s (code=%d)", ErrNotLeaderOrFollower, resp.Error, resp.ErrorCode)
		}
		return nil, fmt.Errorf("broker error: %s (code=%d)", resp.Error, resp.ErrorCode)
	}

	// CRITICAL: If broker returns 0 messages but hwm > startOffset, something is wrong
	if len(resp.Messages) == 0 && resp.HighWaterMark > startOffset {
		glog.Errorf("[FETCH-STATELESS-CLIENT] CRITICAL BUG: Broker returned 0 messages for %s[%d] offset %d, but HWM=%d (should have %d messages available)",
			topic, partition, startOffset, resp.HighWaterMark, resp.HighWaterMark-startOffset)
		glog.Errorf("[FETCH-STATELESS-CLIENT] This suggests broker's FetchMessage RPC is not returning data that exists!")
		glog.Errorf("[FETCH-STATELESS-CLIENT] Broker metadata: logStart=%d, nextOffset=%d, endOfPartition=%v",
			resp.LogStartOffset, resp.NextOffset, resp.EndOfPartition)
	}

	// Convert protobuf messages to SeaweedRecord
	records := make([]*SeaweedRecord, 0, len(resp.Messages))
	for i, msg := range resp.Messages {
		// brokers that predate DataMessage.Offset leave it unset
		offset := startOffset + int64(i)
		if msg.Offset != nil {
			offset = *msg.Offset
		}
		if offset < 0 {
			// the log could not place this entry, so it has no offset to be fetched at
			continue
		}
		record := &SeaweedRecord{
			Key:       msg.Key,
			Value:     msg.Value,
			Timestamp: msg.TsNs,
			Offset:    offset,
		}
		records = append(records, record)

		// Log each message for debugging
		glog.V(4).Infof("[FETCH-STATELESS-CLIENT] Message %d: offset=%d, keyLen=%d, valueLen=%d",
			i, record.Offset, len(msg.Key), len(msg.Value))
	}

	if len(records) > 0 {
		glog.V(3).Infof("[FETCH-STATELESS-CLIENT] Converted to %d SeaweedRecords, first offset=%d, last offset=%d",
			len(records), records[0].Offset, records[len(records)-1].Offset)
	} else {
		glog.V(3).Infof("[FETCH-STATELESS-CLIENT] Converted to 0 SeaweedRecords")
	}

	glog.V(4).Infof("[FETCH-STATELESS] Fetched %d records, nextOffset=%d, highWaterMark=%d, endOfPartition=%v",
		len(records), resp.NextOffset, resp.HighWaterMark, resp.EndOfPartition)

	return records, nil
}

// GetPartitionHighWaterMark returns the highest offset available in a partition
// This is useful for Kafka clients to track consumer lag
func (bc *BrokerClient) GetPartitionHighWaterMark(ctx context.Context, topic string, partition int32) (int64, error) {
	// Use FetchMessage with 0 maxRecords to just get metadata
	actualPartition, leader, err := bc.getActualPartitionAssignment(ctx, topic, partition)
	if err != nil {
		return 0, fmt.Errorf("failed to get partition assignment: %v", err)
	}

	req := &mq_pb.FetchMessageRequest{
		Topic: &schema_pb.Topic{
			Namespace: "kafka",
			Name:      topic,
		},
		Partition:     actualPartition,
		StartOffset:   0,
		MaxMessages:   0, // Just get metadata
		MaxBytes:      0,
		MaxWaitMs:     0, // Return immediately
		ConsumerGroup: "kafka-metadata",
		ConsumerId:    "hwm-check",
	}

	resp, err := bc.fetchMessage(ctx, leader, req)
	if err != nil {
		return 0, fmt.Errorf("FetchMessage RPC failed: %v", err)
	}

	if resp.Error != "" {
		return 0, fmt.Errorf("broker error: %s", resp.Error)
	}

	return resp.HighWaterMark, nil
}

// GetPartitionLogStartOffset returns the earliest offset available in a partition
// This is useful for Kafka clients to know the valid offset range
func (bc *BrokerClient) GetPartitionLogStartOffset(ctx context.Context, topic string, partition int32) (int64, error) {
	actualPartition, leader, err := bc.getActualPartitionAssignment(ctx, topic, partition)
	if err != nil {
		return 0, fmt.Errorf("failed to get partition assignment: %v", err)
	}

	req := &mq_pb.FetchMessageRequest{
		Topic: &schema_pb.Topic{
			Namespace: "kafka",
			Name:      topic,
		},
		Partition:     actualPartition,
		StartOffset:   0,
		MaxMessages:   0,
		MaxBytes:      0,
		MaxWaitMs:     0,
		ConsumerGroup: "kafka-metadata",
		ConsumerId:    "lso-check",
	}

	resp, err := bc.fetchMessage(ctx, leader, req)
	if err != nil {
		return 0, fmt.Errorf("FetchMessage RPC failed: %v", err)
	}

	if resp.Error != "" {
		return 0, fmt.Errorf("broker error: %s", resp.Error)
	}

	return resp.LogStartOffset, nil
}

// fetchMessage reads from the partition's leader, which holds its unflushed messages.
// A leader that is gone or no longer has the partition drops the cached assignment.
func (bc *BrokerClient) fetchMessage(ctx context.Context, leader string, req *mq_pb.FetchMessageRequest) (resp *mq_pb.FetchMessageResponse, err error) {
	err = bc.withLeaderClient(leader, func(client mq_pb.SeaweedMessagingClient) error {
		resp, err = client.FetchMessage(ctx, req)
		return err
	})
	if ctx.Err() == nil && (err != nil || resp.ErrorCode == partitionNotOnBroker) {
		bc.invalidatePartitionAssignment(req.Topic.GetName())
	}
	return resp, err
}

// partitionNotOnBroker is the FetchMessage error code of a broker that does not hold the partition.
const partitionNotOnBroker = 1

// leaderLost marks a fetch or publish whose leader could not be found or reached, so the client looks
// the partition up again and backs off. A call that only ran out of time is left as it is.
func leaderLost(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("%w: %w", ErrNotLeaderOrFollower, err)
}
