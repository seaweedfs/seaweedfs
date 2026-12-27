package integration

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// PublishRecords publishes the records of a batch in order and returns the offset of the first.
// It does not wait for the ack of one record before it sends the next. A call that fails or is
// cancelled drops the session, so a late ack never answers the next call.
func (bc *BrokerClient) PublishRecords(ctx context.Context, topic string, partition int32, records []*mq_pb.DataMessage) (int64, error) {
	if len(records) == 0 {
		return 0, fmt.Errorf("no records to publish")
	}
	key := fmt.Sprintf("%s-%d", topic, partition)
	bc.publishersLock.Lock()
	if bc.publishGates == nil {
		bc.publishGates = make(map[string]chan struct{})
	}
	gate := bc.publishGates[key]
	if gate == nil {
		gate = make(chan struct{}, 1)
		bc.publishGates[key] = gate
	}
	bc.publishersLock.Unlock()
	// Serialize both setup and Send/Recv. A caller waiting behind a stalled
	// publish must be able to leave without cancelling the other caller.
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-bc.ctx.Done():
		return 0, bc.ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	session, err := bc.getOrCreatePublisher(ctx, key, topic, partition)
	if err != nil {
		return 0, err
	}

	// gRPC stream calls ignore ctx, so wait for them here and drop the stream on cancel
	type result struct {
		resp *mq_pb.PublishMessageResponse
		err  error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := sendRecords(session, records)
		done <- result{resp: resp, err: err}
	}()

	select {
	case r := <-done:
		if r.err != nil {
			bc.dropPublisher(session)
			bc.invalidatePartitionAssignment(topic)
			return 0, fmt.Errorf("%w: %v", ErrNotLeaderOrFollower, r.err)
		}
		if kafkaErrorCode, errorMsg, _ := HandleBrokerResponse(r.resp); kafkaErrorCode != 0 {
			// the broker ends the stream after an error response
			bc.dropPublisher(session)
			return 0, bc.brokerResponseError(topic, kafkaErrorCode, errorMsg)
		}
		return r.resp.AssignedOffset, nil
	case <-ctx.Done():
		bc.dropPublisher(session)
		return 0, fmt.Errorf("context cancelled while publishing: %w", ctx.Err())
	}
}

// sendRecords returns the ack of the first record, or the broker's first error response.
func sendRecords(session *BrokerPublisherSession, records []*mq_pb.DataMessage) (*mq_pb.PublishMessageResponse, error) {
	// the acks are read meanwhile: enough unread ones would stop the broker, and then the sends
	sent := make(chan error, 1)
	go func() {
		for _, record := range records {
			if err := session.Stream.Send(&mq_pb.PublishMessageRequest{
				Message: &mq_pb.PublishMessageRequest_Data{Data: record},
			}); err != nil {
				sent <- err
				return
			}
		}
		sent <- nil
	}()

	var first *mq_pb.PublishMessageResponse
	for range records {
		resp, err := session.Stream.Recv()
		if err != nil {
			if sendErr := <-sent; sendErr != nil && sendErr != io.EOF {
				return nil, fmt.Errorf("failed to send data: %w", sendErr)
			}
			return nil, fmt.Errorf("failed to receive ack: %w", err)
		}
		if kafkaErrorCode, _, _ := HandleBrokerResponse(resp); kafkaErrorCode != 0 {
			return resp, nil
		}
		if first == nil {
			first = resp
		}
	}
	return first, <-sent
}

// brokerResponseError wraps ErrNotLeaderOrFollower when the code says the leader moved or is unreachable.
func (bc *BrokerClient) brokerResponseError(topic string, kafkaErrorCode int16, errorMsg string) error {
	if leaderUnavailable(kafkaErrorCode) {
		bc.invalidatePartitionAssignment(topic)
		return fmt.Errorf("%w: broker error (Kafka code %d): %s", ErrNotLeaderOrFollower, kafkaErrorCode, errorMsg)
	}
	return fmt.Errorf("broker error (Kafka code %d): %s", kafkaErrorCode, errorMsg)
}

// dropPublisher retires a session so the next publish to its partition opens a fresh stream.
func (bc *BrokerClient) dropPublisher(session *BrokerPublisherSession) {
	if session.cancel != nil {
		session.cancel()
	}
	key := fmt.Sprintf("%s-%d", session.Topic, session.Partition)
	bc.publishersLock.Lock()
	if bc.publishers[key] == session {
		delete(bc.publishers, key)
	}
	bc.publishersLock.Unlock()
}

// getOrCreatePublisher gets or creates a publisher stream for a topic-partition
// ctx bounds only opening the stream; the session outlives the call.
func (bc *BrokerClient) getOrCreatePublisher(ctx context.Context, key, topic string, partition int32) (*BrokerPublisherSession, error) {
	// The caller holds the publish gate for this partition.
	bc.publishersLock.RLock()
	if session, exists := bc.publishers[key]; exists {
		bc.publishersLock.RUnlock()
		return session, nil
	}
	bc.publishersLock.RUnlock()

	// Create the stream
	streamCtx, cancel := context.WithCancel(bc.ctx)
	stopSetupCancel := context.AfterFunc(ctx, cancel)
	fail := func(err error) error {
		stopSetupCancel()
		cancel()
		if ctx.Err() != nil {
			return fmt.Errorf("context cancelled while opening publish stream: %w", ctx.Err())
		}
		bc.invalidatePartitionAssignment(topic)
		return err
	}
	actualPartition, leader, err := bc.getActualPartitionAssignment(streamCtx, topic, partition)
	if err != nil {
		return nil, fail(leaderLost(ctx, fmt.Errorf("failed to get actual partition assignment: %w", err)))
	}
	var stream mq_pb.SeaweedMessaging_PublishMessageClient
	err = bc.withLeaderClient(leader, func(client mq_pb.SeaweedMessagingClient) error {
		var streamErr error
		stream, streamErr = client.PublishMessage(streamCtx)
		return streamErr
	})
	if err != nil {
		return nil, fail(fmt.Errorf("%w: failed to create publish stream to %s: %v", ErrNotLeaderOrFollower, leader, err))
	}

	// Send init message
	if err := stream.Send(&mq_pb.PublishMessageRequest{
		Message: &mq_pb.PublishMessageRequest_Init{
			Init: &mq_pb.PublishMessageRequest_InitMessage{
				Topic: &schema_pb.Topic{
					Namespace: "kafka",
					Name:      topic,
				},
				Partition:     actualPartition,
				AckInterval:   1,
				PublisherName: "kafka-gateway",
			},
		},
	}); err != nil {
		return nil, fail(fmt.Errorf("%w: failed to send init message: %v", ErrNotLeaderOrFollower, err))
	}

	// Consume the "hello" message sent by broker after init
	helloResp, err := stream.Recv()
	if err != nil {
		return nil, fail(fmt.Errorf("%w: failed to receive hello message: %v", ErrNotLeaderOrFollower, err))
	}
	if kafkaErrorCode, errorMsg, _ := HandleBrokerResponse(helloResp); kafkaErrorCode != 0 {
		stopSetupCancel()
		cancel()
		return nil, fmt.Errorf("broker init: %w", bc.brokerResponseError(topic, kafkaErrorCode, errorMsg))
	}
	if !stopSetupCancel() {
		return nil, fmt.Errorf("context cancelled while opening publish stream: %w", ctx.Err())
	}

	session := &BrokerPublisherSession{
		Topic:     topic,
		Partition: partition,
		Stream:    stream,
		cancel:    cancel,
	}

	// Store in the map under the publishersLock
	bc.publishersLock.Lock()
	if err := bc.ctx.Err(); err != nil {
		bc.publishersLock.Unlock()
		cancel()
		return nil, err
	}
	bc.publishers[key] = session
	bc.publishersLock.Unlock()

	return session, nil
}

// withLeaderClient runs fn against the partition's leader, or any live broker when the leader is unknown.
func (bc *BrokerClient) withLeaderClient(leader string, fn func(mq_pb.SeaweedMessagingClient) error) error {
	if leader == "" {
		return fn(bc.client)
	}
	return pb.WithBrokerGrpcClient(false, leader, bc.grpcDialOption, fn)
}

// ClosePublisher closes a specific publisher session
func (bc *BrokerClient) ClosePublisher(topic string, partition int32) error {
	key := fmt.Sprintf("%s-%d", topic, partition)

	bc.publishersLock.Lock()
	defer bc.publishersLock.Unlock()

	session, exists := bc.publishers[key]
	if !exists {
		return nil // Already closed or never existed
	}

	if session.cancel != nil {
		session.cancel()
	}
	delete(bc.publishers, key)
	return nil
}

// getActualPartitionAssignment looks up the actual partition assignment and its leader broker
// Uses cache to avoid expensive LookupTopicBrokers calls on every fetch (13.5% CPU overhead!)
func (bc *BrokerClient) getActualPartitionAssignment(ctx context.Context, topic string, kafkaPartition int32) (*schema_pb.Partition, string, error) {
	// Check cache first
	bc.partitionAssignmentCacheMu.RLock()
	if entry, found := bc.partitionAssignmentCache[topic]; found {
		if time.Now().Before(entry.expiresAt) {
			assignments := entry.assignments
			bc.partitionAssignmentCacheMu.RUnlock()
			glog.V(4).Infof("Partition assignment cache HIT for topic %s", topic)
			// Use cached assignments to find partition
			return bc.findPartitionInAssignments(topic, kafkaPartition, assignments)
		}
	}
	bc.partitionAssignmentCacheMu.RUnlock()

	// Cache miss or expired - lookup from broker
	glog.V(4).Infof("Partition assignment cache MISS for topic %s, calling LookupTopicBrokers", topic)
	lookupResp, err := bc.client.LookupTopicBrokers(ctx, &mq_pb.LookupTopicBrokersRequest{
		Topic: &schema_pb.Topic{
			Namespace: "kafka",
			Name:      topic,
		},
	})
	if err != nil {
		return nil, "", fmt.Errorf("failed to lookup topic brokers: %w", err)
	}

	if len(lookupResp.BrokerPartitionAssignments) == 0 {
		return nil, "", fmt.Errorf("no partition assignments found for topic %s", topic)
	}

	// Cache the assignments
	bc.partitionAssignmentCacheMu.Lock()
	bc.partitionAssignmentCache[topic] = &partitionAssignmentCacheEntry{
		assignments: lookupResp.BrokerPartitionAssignments,
		expiresAt:   time.Now().Add(bc.partitionAssignmentCacheTTL),
	}
	bc.partitionAssignmentCacheMu.Unlock()
	glog.V(4).Infof("Cached partition assignments for topic %s", topic)

	// Use freshly fetched assignments to find partition
	return bc.findPartitionInAssignments(topic, kafkaPartition, lookupResp.BrokerPartitionAssignments)
}

func (bc *BrokerClient) invalidatePartitionAssignment(topic string) {
	bc.partitionAssignmentCacheMu.Lock()
	delete(bc.partitionAssignmentCache, topic)
	bc.partitionAssignmentCacheMu.Unlock()
}

// findPartitionInAssignments finds the SeaweedFS partition and its leader for a given Kafka partition ID
func (bc *BrokerClient) findPartitionInAssignments(topic string, kafkaPartition int32, assignments []*mq_pb.BrokerPartitionAssignment) (*schema_pb.Partition, string, error) {
	totalPartitions := int32(len(assignments))
	if kafkaPartition >= totalPartitions {
		return nil, "", fmt.Errorf("kafka partition %d out of range, topic %s has %d partitions",
			kafkaPartition, topic, totalPartitions)
	}

	// Calculate expected range for this Kafka partition based on actual partition count
	// Ring is divided equally among partitions, with last partition getting any remainder
	rangeSize := int32(pub_balancer.MaxPartitionCount) / totalPartitions
	expectedRangeStart := kafkaPartition * rangeSize
	var expectedRangeStop int32

	if kafkaPartition == totalPartitions-1 {
		// Last partition gets the remainder to fill the entire ring
		expectedRangeStop = int32(pub_balancer.MaxPartitionCount)
	} else {
		expectedRangeStop = (kafkaPartition + 1) * rangeSize
	}

	glog.V(2).Infof("Looking for Kafka partition %d in topic %s: expected range [%d, %d] out of %d partitions",
		kafkaPartition, topic, expectedRangeStart, expectedRangeStop, totalPartitions)

	// Find the broker assignment that matches this range
	for _, assignment := range assignments {
		if assignment.Partition == nil {
			continue
		}

		// Check if this assignment's range matches our expected range
		if assignment.Partition.RangeStart == expectedRangeStart && assignment.Partition.RangeStop == expectedRangeStop {
			glog.V(1).Infof("found matching partition assignment for %s[%d]: {RingSize: %d, RangeStart: %d, RangeStop: %d, UnixTimeNs: %d}",
				topic, kafkaPartition, assignment.Partition.RingSize, assignment.Partition.RangeStart,
				assignment.Partition.RangeStop, assignment.Partition.UnixTimeNs)
			return assignment.Partition, assignment.LeaderBroker, nil
		}
	}

	// If no exact match found, log all available assignments for debugging
	glog.Warningf("no partition assignment found for Kafka partition %d in topic %s with expected range [%d, %d]",
		kafkaPartition, topic, expectedRangeStart, expectedRangeStop)
	glog.Warningf("Available assignments:")
	for i, assignment := range assignments {
		if assignment.Partition != nil {
			glog.Warningf("  Assignment[%d]: {RangeStart: %d, RangeStop: %d, RingSize: %d}",
				i, assignment.Partition.RangeStart, assignment.Partition.RangeStop, assignment.Partition.RingSize)
		}
	}

	return nil, "", fmt.Errorf("no broker assignment found for Kafka partition %d with expected range [%d, %d]",
		kafkaPartition, expectedRangeStart, expectedRangeStop)
}
