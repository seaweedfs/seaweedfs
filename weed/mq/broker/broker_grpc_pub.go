package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

// PUB
// 1. gRPC API to configure a topic
//    1.1 create a topic with existing partition count
//    1.2 assign partitions to brokers
// 2. gRPC API to lookup topic partitions
// 3. gRPC API to publish by topic partitions

// SUB
// 1. gRPC API to lookup a topic partitions

// Re-balance topic partitions for publishing
//   1. collect stats from all the brokers
//   2. Rebalance and configure new generation of partitions on brokers
//   3. Tell brokers to close current generation of publishing.
// Publishers needs to lookup again and publish to the new generation of partitions.

// Re-balance topic partitions for subscribing
//   1. collect stats from all the brokers
// Subscribers needs to listen for new partitions and connect to the brokers.
// Each subscription may not get data. It can act as a backup.

func (b *MessageQueueBroker) PublishMessage(stream mq_pb.SeaweedMessaging_PublishMessageServer) error {

	req, err := stream.Recv()
	if err != nil {
		return err
	}
	response := &mq_pb.PublishMessageResponse{}

	initMessage := req.GetInit()
	if initMessage == nil {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorInvalidRecord, "missing init message")
		glog.Errorf("missing init message")
		return stream.Send(response)
	}

	// Check whether current broker should be the leader for the topic partition
	leaderBroker, err := b.findBrokerForTopicPartition(initMessage.Topic, initMessage.Partition)
	if err != nil {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorTopicNotFound, fmt.Sprintf("failed to find leader for topic partition: %v", err))
		glog.Errorf("failed to find leader for topic partition: %v", err)
		return stream.Send(response)
	}

	if !pb.ServerAddress(leaderBroker).Equals(b.option.BrokerAddress()) {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorNotLeaderOrFollower, fmt.Sprintf("not the leader for this partition, leader is: %s", leaderBroker))
		glog.V(1).Infof("rejecting publish request: not the leader for partition, leader is: %s", leaderBroker)
		return stream.Send(response)
	}

	// get or generate a local partition
	t, p := topic.FromPbTopic(initMessage.Topic), topic.FromPbPartition(initMessage.Partition)
	localTopicPartition, getOrGenErr := b.GetOrGenerateLocalPartition(t, p)
	if localTopicPartition == nil && (getOrGenErr == nil || errors.Is(getOrGenErr, errFenceLost) || errors.Is(getOrGenErr, errGenerationNotAssigned)) {
		// the balancer named this broker, or this generation, from a newer topic.conf than the cached one
		b.invalidateTopicCache(t)
		localTopicPartition, getOrGenErr = b.GetOrGenerateLocalPartition(t, p)
	}
	if errors.Is(getOrGenErr, errFenceLost) {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorNotLeaderOrFollower, getOrGenErr.Error())
		return stream.Send(response)
	}
	if errors.Is(getOrGenErr, errGenerationEnded) {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorGenerationEnded, getOrGenErr.Error())
		return stream.Send(response)
	}
	if getOrGenErr != nil {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorTopicNotFound, fmt.Sprintf("topic %v not found: %v", t, getOrGenErr))
		glog.Errorf("topic %v not found: %v", t, getOrGenErr)
		return stream.Send(response)
	}
	if localTopicPartition == nil {
		// topic.conf does not name this broker, though the balancer just did
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorNotLeaderOrFollower, fmt.Sprintf("topic %v partition %v is not assigned to this broker", t, p))
		return stream.Send(response)
	}
	if localTopicPartition.IsFenced() {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorNotLeaderOrFollower, fmt.Sprintf("topic %v partition %v is fenced by another broker", t, p))
		return stream.Send(response)
	}
	if replica := localTopicPartition.Replica; replica != nil && replica.Err() != nil {
		response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorGenerationEnded, fmt.Sprintf("topic %v partition %v: %v", t, p, replica.Err()))
		return stream.Send(response)
	}

	// process each published messages
	clientName := fmt.Sprintf("%v-%4d", findClientAddress(stream.Context()), rand.IntN(10000))
	publisher := topic.NewLocalPublisher()
	localTopicPartition.Publishers.AddPublisher(clientName, publisher)

	// send a hello message
	stream.Send(&mq_pb.PublishMessageResponse{})

	// The acks follow the messages in order, and no message waits for the ack of the one before:
	// with a follower that would be a round trip each. The messages are received apart from here,
	// so that a follower that fails ends the stream while no message comes in.
	acks := make(chan publishAck, maxPendingAcks)
	var publishing sync.Mutex
	received := make(chan struct{})
	var last *mq_pb.PublishMessageResponse
	var receiveErr error
	go func() {
		last, receiveErr = b.receiveMessages(stream, initMessage, localTopicPartition, acks, &publishing)
		close(received)
		close(acks)
	}()
	defer func() {
		removePublisher := func() {
			// remove the publisher
			localTopicPartition.Publishers.RemovePublisher(clientName)
			// Use topic-aware shutdown logic to prevent aggressive removal of system topics
			if localTopicPartition.MaybeShutdownLocalPartitionForTopic(t.Name) {
				b.localTopicManager.RemoveLocalPartition(t, localTopicPartition)
				glog.V(0).Infof("Removed local topic %v partition %v", initMessage.Topic, initMessage.Partition)
			}
		}
		select {
		case <-received:
			removePublisher()
		default:
			// returning ends the stream, and with it receiveMessages
			go func() {
				<-received
				removePublisher()
			}()
		}
	}()

	if err := sendPublishAcks(stream, acks, &publishing, localTopicPartition.Replica, publisher); err != nil {
		if replica := localTopicPartition.Replica; replica != nil && replica.Err() != nil {
			response.ErrorCode, response.Error = CreateBrokerError(BrokerErrorGenerationEnded, fmt.Sprintf("topic %v partition %v: %v", t, p, err))
			return stream.Send(response)
		}
		return err
	}
	if last != nil {
		return stream.Send(last)
	}
	if receiveErr != nil {
		return receiveErr
	}

	glog.V(0).Infof("topic %v partition %v publish stream from %s closed.", initMessage.Topic, initMessage.Partition, initMessage.PublisherName)

	return nil
}

// receiveMessages stores the messages of a publish stream and queues their acks, until the stream
// ends or a message is refused. It returns the response to send after the acks, or the error to
// end the stream with, if any.
func (b *MessageQueueBroker) receiveMessages(stream mq_pb.SeaweedMessaging_PublishMessageServer, initMessage *mq_pb.PublishMessageRequest_InitMessage, localTopicPartition *topic.LocalPartition, acks chan<- publishAck, publishing *sync.Mutex) (last *mq_pb.PublishMessageResponse, err error) {
	t, p := topic.FromPbTopic(initMessage.Topic), topic.FromPbPartition(initMessage.Partition)
	last = &mq_pb.PublishMessageResponse{}

	// process each published messages
	for {
		// receive a message
		req, err := stream.Recv()
		if err != nil {
			if err != io.EOF {
				glog.V(0).Infof("topic %v partition %v publish stream from %s error: %v", initMessage.Topic, initMessage.Partition, initMessage.PublisherName, err)
			}
			return nil, nil
		}

		// Process the received message
		dataMessage := req.GetData()
		if dataMessage == nil {
			continue
		}

		// Validate RecordValue structure only for schema-based messages
		// Note: Only messages sent via ProduceRecordValue should be in RecordValue format
		// Regular Kafka messages and offset management messages are stored as raw bytes
		if dataMessage.Value != nil {
			record := &schema_pb.RecordValue{}
			if err := proto.Unmarshal(dataMessage.Value, record); err == nil {
				// Successfully unmarshaled as RecordValue - validate structure
				if err := b.validateRecordValue(record, initMessage.Topic); err != nil {
					glog.V(1).Infof("RecordValue validation failed on topic %v partition %v: %v", initMessage.Topic, initMessage.Partition, err)
				}
			}
			// Note: We don't log errors for non-RecordValue messages since most Kafka messages
			// are raw bytes and should not be expected to be in RecordValue format
		}

		if localTopicPartition.IsFenced() {
			last.ErrorCode, last.Error = CreateBrokerError(BrokerErrorNotLeaderOrFollower, fmt.Sprintf("topic %v partition %v is fenced by another broker", t, p))
			return last, nil
		}

		ack := publishAck{response: &mq_pb.PublishMessageResponse{AckTsNs: dataMessage.TsNs}, offset: -1}
		// a bare close marker is acked, not logged
		stored := dataMessage.Ctrl == nil || len(dataMessage.Key) > 0 || len(dataMessage.Value) > 0
		if stored {
			// held until the ack is queued, so the sender does not end the stream between the two
			publishing.Lock()
			assignedOffset, err := localTopicPartition.PublishWithOffset(dataMessage)
			if err != nil {
				publishing.Unlock()
				if replica := localTopicPartition.Replica; replica != nil && replica.Err() != nil {
					last.ErrorCode, last.Error = CreateBrokerError(BrokerErrorGenerationEnded, fmt.Sprintf("topic %v partition %v: %v", t, p, replica.Err()))
					return last, nil
				}
				return nil, fmt.Errorf("topic %v partition %v publish error: %w", initMessage.Topic, initMessage.Partition, err)
			}

			// No ForceFlush - subscribers use per-subscriber notification channels for instant wake-up
			// Data is served from in-memory LogBuffer with <1ms latency
			glog.V(2).Infof("Published offset %d to %s", assignedOffset, initMessage.Topic.Name)

			// Per-message ack WITH offset
			// This is critical for Gateway to return correct offsets to Kafka clients
			ack.offset, ack.response.AssignedOffset = assignedOffset, assignedOffset
		}
		select {
		case acks <- ack:
		case <-stream.Context().Done():
			if stored {
				publishing.Unlock()
			}
			return nil, nil
		}
		if stored {
			publishing.Unlock()
		}
	}
}

// maxPendingAcks is how many messages of a publisher the broker takes before their acks are sent.
const maxPendingAcks = 1024

// publishAck answers the message stored at offset, or a close marker, which has none, at -1.
type publishAck struct {
	response *mq_pb.PublishMessageResponse
	offset   int64
}

// sendPublishAcks sends the acks in order, each once the follower, if there is one, holds the message too.
func sendPublishAcks(stream mq_pb.SeaweedMessaging_PublishMessageServer, acks <-chan publishAck, publishing *sync.Mutex, replica *topic.Replicator, publisher *topic.LocalPublisher) error {
	var broken <-chan struct{}
	if replica != nil {
		broken = replica.Broken()
	}
	for {
		var ack publishAck
		var more bool
		select {
		case ack, more = <-acks:
		case <-broken:
			// what waits here may be messages the follower holds
			select {
			case ack, more = <-acks:
			default:
				// a message stored before the break has its ack queued once publishing is free
				publishing.Lock()
				select {
				case ack, more = <-acks:
				default:
					publishing.Unlock()
					return replica.Err()
				}
				publishing.Unlock()
			}
		}
		if !more {
			return nil
		}
		if replica != nil {
			if err := replica.WaitAcked(ack.offset); err != nil {
				return err
			}
		}
		if err := stream.Send(ack.response); err != nil {
			glog.Errorf("Error sending immediate ack %v: %v", ack.response, err)
			return fmt.Errorf("failed to send ack: %v", err)
		}
		if ack.offset >= 0 {
			// Update published offset and last seen time for this publisher
			publisher.UpdatePublishedOffset(ack.offset)
		}
	}
}

// validateRecordValue validates the structure and content of a RecordValue message
// Since RecordValue messages are created from successful protobuf unmarshaling,
// their structure is already guaranteed to be valid by the protobuf library.
// Schema validation (if applicable) already happened during Kafka gateway decoding.
func (b *MessageQueueBroker) validateRecordValue(record *schema_pb.RecordValue, topic *schema_pb.Topic) error {
	// Check for nil RecordValue
	if record == nil {
		return fmt.Errorf("RecordValue is nil")
	}

	// Check for nil Fields map
	if record.Fields == nil {
		return fmt.Errorf("RecordValue.Fields is nil")
	}

	// Check for empty Fields map
	if len(record.Fields) == 0 {
		return fmt.Errorf("RecordValue has no fields")
	}

	// If protobuf unmarshaling succeeded, the RecordValue is structurally valid
	return nil
}

// duplicated from master_grpc_server.go
func findClientAddress(ctx context.Context) string {
	// fmt.Printf("FromContext %+v\n", ctx)
	pr, ok := peer.FromContext(ctx)
	if !ok {
		glog.Error("failed to get peer from ctx")
		return ""
	}
	if pr.Addr == net.Addr(nil) {
		glog.Error("failed to get peer address")
		return ""
	}
	return pr.Addr.String()
}

// GetPartitionRangeInfo returns comprehensive range information for a partition (offsets, timestamps, etc.)
func (b *MessageQueueBroker) GetPartitionRangeInfo(ctx context.Context, req *mq_pb.GetPartitionRangeInfoRequest) (*mq_pb.GetPartitionRangeInfoResponse, error) {
	if req.Topic == nil || req.Partition == nil {
		return &mq_pb.GetPartitionRangeInfoResponse{
			Error: "topic and partition are required",
		}, nil
	}

	t := topic.FromPbTopic(req.Topic)
	p := topic.FromPbPartition(req.Partition)

	// A broker that no longer leads the partition would answer with its stale range.
	localPartition, err := b.GetOrGenerateLocalPartition(t, p)
	if err != nil {
		return &mq_pb.GetPartitionRangeInfoResponse{
			Error: fmt.Sprintf("partition not found: %v", err),
		}, nil
	}
	if localPartition == nil {
		return &mq_pb.GetPartitionRangeInfoResponse{
			Error: "partition not found",
		}, nil
	}

	// Get offset information from the broker's internal method
	info, err := b.GetPartitionOffsetInfoInternal(t, p)
	if err != nil {
		return &mq_pb.GetPartitionRangeInfoResponse{
			Error: fmt.Sprintf("failed to get partition range info: %v", err),
		}, nil
	}

	// TODO: Get timestamp range information from chunk metadata or log buffer
	// For now, we'll return zero values for timestamps - this can be enhanced later
	// to read from Extended attributes (ts_min, ts_max) from filer metadata
	timestampRange := &mq_pb.TimestampRangeInfo{
		EarliestTimestampNs: 0, // TODO: Read from chunk metadata ts_min
		LatestTimestampNs:   0, // TODO: Read from chunk metadata ts_max
	}

	return &mq_pb.GetPartitionRangeInfoResponse{
		OffsetRange: &mq_pb.OffsetRangeInfo{
			EarliestOffset: info.EarliestOffset,
			LatestOffset:   info.LatestOffset,
			HighWaterMark:  info.HighWaterMark,
		},
		TimestampRange:      timestampRange,
		RecordCount:         info.RecordCount,
		ActiveSubscriptions: info.ActiveSubscriptions,
	}, nil
}
