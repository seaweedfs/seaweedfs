package broker

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ConfigureTopic Runs on any broker, but proxied to the balancer if not the balancer
// It generates an assignments based on existing allocations,
// and then assign the partitions to the brokers.
func (b *MessageQueueBroker) ConfigureTopic(ctx context.Context, request *mq_pb.ConfigureTopicRequest) (resp *mq_pb.ConfigureTopicResponse, err error) {
	if !b.isLockOwner() {
		proxyErr := b.withBalancerClient(func(client mq_pb.SeaweedMessagingClient) error {
			resp, err = client.ConfigureTopic(ctx, request)
			return nil
		})
		if proxyErr != nil {
			return nil, proxyErr
		}
		return resp, err
	}

	// Validate flat schema format
	if request.MessageRecordType != nil && len(request.KeyColumns) > 0 {
		if err := schema.ValidateKeyColumns(request.MessageRecordType, request.KeyColumns); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid key columns: %v", err)
		}
	}

	t := topic.FromPbTopic(request.Topic)
	// taken before topicConfLock, as the table writer never takes that one
	tableLocked := b.topicTableChangeNeedsLock(ctx, t, request)
	if tableLocked {
		unlockTable, err := b.lockTopicTable(ctx, t)
		if err != nil {
			return nil, err
		}
		defer unlockTable()
	}
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err = retryTopicConfChange(t, func() (err error) {
		resp, err = b.configureTopic(ctx, t, request, tableLocked)
		return err
	}); err != nil {
		return nil, err
	}
	return resp, nil
}

// configureTopic makes one read-modify-write of t's topic.conf for request.
// It moves t off a table only when tableLocked says the caller holds
// lockTopicTable.
func (b *MessageQueueBroker) configureTopic(ctx context.Context, t topic.Topic, request *mq_pb.ConfigureTopicRequest, tableLocked bool) (resp *mq_pb.ConfigureTopicResponse, err error) {
	var readErr error
	// entry stays nil unless read, so a save then requires topic.conf still absent
	var entry *filer_pb.Entry
	resp, entry, readErr = b.fca.ReadTopicConfFromFilerWithMetadata(ctx, t)
	if readErr != nil {
		glog.V(0).Infof("read topic %s conf: %v", request.Topic, readErr)
	}

	if readErr == nil && len(resp.BrokerPartitionAssignments) == int(request.PartitionCount) {
		// the repair and the requested change go out in one save against the entry as read
		repaired := b.ensureTopicActiveAssignmentsUnsafe(t, resp)

		// Check if schema needs to be updated
		schemaChanged := false

		if request.MessageRecordType != nil && resp.MessageRecordType != nil {
			if !proto.Equal(request.MessageRecordType, resp.MessageRecordType) {
				schemaChanged = true
			}
		} else if request.MessageRecordType != nil || resp.MessageRecordType != nil {
			schemaChanged = true
		}

		// Check if retention needs to be updated. Callers that do not want to
		// touch retention send Retention=nil; we only consider it a change
		// when the request supplies a non-nil Retention that differs from
		// the stored value.
		retentionChanged := request.Retention != nil && !proto.Equal(request.Retention, resp.Retention)

		table := requestedTopicTable(request.Table, resp.Table)
		tableChanged := !topictable.SameTable(table, resp.Table)

		if !repaired && !schemaChanged && !retentionChanged && !tableChanged {
			glog.V(0).Infof("existing topic partitions %d: %+v", len(resp.BrokerPartitionAssignments), resp.BrokerPartitionAssignments)
			return resp, nil
		}
		if tableChanged && resp.Table != nil {
			if !tableLocked {
				return nil, errTopicTableChangedUnlocked(t)
			}
			if err := b.releaseTopicTable(ctx, t, resp.Table); err != nil {
				return nil, err
			}
		}
		if table != nil && (tableChanged || schemaChanged) {
			recordType := resp.MessageRecordType
			if schemaChanged {
				recordType = request.MessageRecordType
			}
			tableUUID, err := b.ensureTopicTable(ctx, t, table, recordType)
			if err != nil {
				return nil, err
			}
			table = withTableUUID(table, tableUUID)
		}

		if schemaChanged {
			resp.MessageRecordType = request.MessageRecordType
			resp.KeyColumns = request.KeyColumns
			resp.SchemaFormat = request.SchemaFormat
		}
		if retentionChanged {
			resp.Retention = request.Retention
		}
		resp.Table = table

		if err := b.fca.SaveTopicConfToFiler(ctx, t, resp, entry); err != nil {
			return nil, fmt.Errorf("update topic conf: %w", err)
		}

		// Invalidate topic cache since we just updated the topic
		b.invalidateTopicCache(t)

		glog.V(0).Infof("updated topic %s (assignments=%v schema=%v retention=%v table=%v)", request.Topic, repaired, schemaChanged, retentionChanged, tableChanged)
		return resp, nil
	}

	// Capture the prior retention before we overwrite resp so partition-count
	// changes (or first-time creates that hit this path after a partial
	// readErr) don't accidentally clear an existing retention configuration
	// when the request omits Retention.
	var prevRetention *mq_pb.TopicRetention
	var prevTable *mq_pb.TopicTable
	if resp != nil {
		prevRetention = resp.Retention
		prevTable = resp.Table
	}
	table := requestedTopicTable(request.Table, prevTable)
	if prevTable != nil && !topictable.SameTable(table, prevTable) {
		if !tableLocked {
			return nil, errTopicTableChangedUnlocked(t)
		}
		if err := b.releaseTopicTable(ctx, t, prevTable); err != nil {
			return nil, err
		}
	}
	if table != nil {
		tableUUID, err := b.ensureTopicTable(ctx, t, table, request.MessageRecordType)
		if err != nil {
			return nil, err
		}
		table = withTableUUID(table, tableUUID)
	}

	if resp != nil && len(resp.BrokerPartitionAssignments) > 0 {
		if cancelErr := b.assignTopicPartitionsToBrokers(ctx, request.Topic, resp.BrokerPartitionAssignments, false); cancelErr != nil {
			glog.V(1).Infof("cancel old topic %s partitions assignments %v : %v", request.Topic, resp.BrokerPartitionAssignments, cancelErr)
		}
	}
	resp = &mq_pb.ConfigureTopicResponse{}
	if b.PubBalancer.Brokers.IsEmpty() {
		return nil, status.Errorf(codes.Unavailable, "no broker available: %v", pub_balancer.ErrNoBroker)
	}
	resp.BrokerPartitionAssignments = pub_balancer.AllocateTopicPartitions(b.PubBalancer.Brokers, request.PartitionCount)
	// Set flat schema format
	resp.MessageRecordType = request.MessageRecordType
	resp.KeyColumns = request.KeyColumns
	resp.SchemaFormat = request.SchemaFormat
	if request.Retention != nil {
		resp.Retention = request.Retention
	} else {
		resp.Retention = prevRetention
	}
	resp.Table = table

	// save the topic configuration on filer
	if err := b.fca.SaveTopicConfToFiler(ctx, t, resp, entry); err != nil {
		return nil, fmt.Errorf("configure topic: %w", err)
	}

	// Invalidate topic cache since we just created/updated the topic
	b.invalidateTopicCache(t)

	b.PubBalancer.OnPartitionChange(request.Topic, resp.BrokerPartitionAssignments)

	// Actually assign the new partitions to brokers and add to localTopicManager
	if assignErr := b.assignTopicPartitionsToBrokers(ctx, request.Topic, resp.BrokerPartitionAssignments, true); assignErr != nil {
		// the topic is saved, and a broker that missed its assignment loads it on first use
		glog.Errorf("assign topic %s partitions to brokers: %v", request.Topic, assignErr)
	}

	glog.V(0).Infof("ConfigureTopic: topic %s partition assignments: %v", request.Topic, resp.BrokerPartitionAssignments)

	return resp, nil
}
