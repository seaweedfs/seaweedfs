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
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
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
	var tableHeld func() bool
	unlockTable := func() {}
	if b.topicTableChangeNeedsLock(ctx, t, request) {
		if tableHeld, unlockTable, err = b.lockTopicTable(ctx, t); err != nil {
			return nil, err
		}
	}
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		unlockTable()
		return nil, err
	}
	var replaced []*mq_pb.BrokerPartitionAssignment
	err = retryTopicConfChange(t, func() (err error) {
		resp, replaced, err = b.configureTopic(ctx, t, request, tableHeld)
		return err
	})
	unlock()
	unlockTable()
	// topic.conf no longer names them, so their drain needs neither the lock nor its deadline
	if len(replaced) > 0 {
		b.drainReplacedPartitions(request.Topic, replaced)
	}
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// replacedDrainTimeout covers a replaced range's last flush and its seal, which
// may wait out fenceSealWait for a holder still renewing the fence.
var replacedDrainTimeout = 2 * fenceSealWait

// drainReplacedPartitions drains and seals the ranges a repartition replaced. One
// it does not get to stays unsealed until the balancer's pass over orphaned
// ranges finishes it.
func (b *MessageQueueBroker) drainReplacedPartitions(t *schema_pb.Topic, replaced []*mq_pb.BrokerPartitionAssignment) {
	parent := context.Background()
	if b.ctx != nil {
		parent = b.ctx
	}
	ctx, cancel := context.WithTimeout(parent, replacedDrainTimeout)
	defer cancel()
	if err := b.assignTopicPartitionsToBrokers(ctx, t, replaced, false); err != nil {
		glog.Warningf("drain replaced topic %s partitions %v: %v", t, replaced, err)
	}
}

// configureTopic makes one read-modify-write of t's topic.conf for request.
// It moves t off a table only when tableHeld, set while the caller holds
// lockTopicTable, still reports it held when topic.conf is saved.
func (b *MessageQueueBroker) configureTopic(ctx context.Context, t topic.Topic, request *mq_pb.ConfigureTopicRequest, tableHeld func() bool) (resp *mq_pb.ConfigureTopicResponse, replaced []*mq_pb.BrokerPartitionAssignment, err error) {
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

		// naming its table again takes off a mark left on it, whatever else changes; ensureTopicTable reads it on a schema change
		var takenMark string
		if request.Table != nil && table != nil && !tableChanged && !schemaChanged {
			var markErr error
			if takenMark, markErr = b.topicTableMark(ctx, table); markErr != nil {
				return nil, nil, status.Errorf(codes.Unavailable, "topic %s: read table %s.%s's record for a left mark to take off, try again: %v", t, table.Namespace, table.Name, markErr)
			}
			// marked since the check before topicConfLock, which marks are written under; the retry takes the table writer's lock
			if takenMark != "" && tableHeld == nil {
				return nil, nil, status.Errorf(codes.Unavailable, "topic %s: table %s.%s was marked as left after this configure's check, try again", t, table.Namespace, table.Name)
			}
		}
		if !repaired && !schemaChanged && !retentionChanged && !tableChanged {
			glog.V(0).Infof("existing topic partitions %d: %+v", len(resp.BrokerPartitionAssignments), resp.BrokerPartitionAssignments)
			return resp, replaced, b.takeTopicTableMark(ctx, t, table, takenMark)
		}
		if tableChanged && resp.Table != nil {
			if tableHeld == nil {
				return nil, nil, errTopicTableChangedUnlocked(t)
			}
			left := resp.Table
			var mark string
			if mark, err = b.releaseTopicTable(ctx, t, left); mark != "" {
				defer func() {
					if err != nil {
						b.keepTopicTableIfNamed(ctx, t, left, mark)
					}
				}()
			}
			if err != nil {
				return nil, nil, err
			}
		}
		if table != nil && (tableChanged || schemaChanged) {
			recordType := resp.MessageRecordType
			if schemaChanged {
				recordType = request.MessageRecordType
			}
			var tableUUID string
			if tableUUID, takenMark, err = b.ensureTopicTable(ctx, t, table, recordType); err != nil {
				return nil, nil, err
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

		if err := topicTableStillHeld(t, tableHeld); err != nil {
			return nil, nil, err
		}
		if err := b.fca.SaveTopicConfToFiler(ctx, t, resp, entry); err != nil {
			return nil, nil, fmt.Errorf("update topic conf: %w", err)
		}

		// Invalidate topic cache since we just updated the topic
		b.invalidateTopicCache(t)
		if err := b.takeTopicTableMark(ctx, t, table, takenMark); err != nil {
			return nil, nil, err
		}

		glog.V(0).Infof("updated topic %s (assignments=%v schema=%v retention=%v table=%v)", request.Topic, repaired, schemaChanged, retentionChanged, tableChanged)
		return resp, replaced, nil
	}

	// Each partition takes a range of the ring, so the ring bounds the count.
	// Only a new layout is checked: an update keeping a stored count still saves.
	if request.PartitionCount < 1 || request.PartitionCount > pub_balancer.MaxPartitionCount {
		return nil, nil, status.Errorf(codes.InvalidArgument, "partition count %d is not between 1 and %d", request.PartitionCount, pub_balancer.MaxPartitionCount)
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
		if tableHeld == nil {
			return nil, nil, errTopicTableChangedUnlocked(t)
		}
		var mark string
		if mark, err = b.releaseTopicTable(ctx, t, prevTable); mark != "" {
			defer func() {
				if err != nil {
					b.keepTopicTableIfNamed(ctx, t, prevTable, mark)
				}
			}()
		}
		if err != nil {
			return nil, nil, err
		}
	}
	var takenMark string
	if table != nil {
		var tableUUID string
		if tableUUID, takenMark, err = b.ensureTopicTable(ctx, t, table, request.MessageRecordType); err != nil {
			return nil, nil, err
		}
		table = withTableUUID(table, tableUUID)
	}

	if resp != nil {
		replaced = resp.BrokerPartitionAssignments
	}
	resp = &mq_pb.ConfigureTopicResponse{}
	if b.PubBalancer.Brokers.IsEmpty() {
		return nil, nil, status.Errorf(codes.Unavailable, "no broker available: %v", pub_balancer.ErrNoBroker)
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
	if err := topicTableStillHeld(t, tableHeld); err != nil {
		return nil, nil, err
	}
	if err := b.fca.SaveTopicConfToFiler(ctx, t, resp, entry); err != nil {
		return nil, nil, fmt.Errorf("configure topic: %w", err)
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

	// the saved ranges replaced the old ones whether or not the mark comes off
	return resp, replaced, b.takeTopicTableMark(ctx, t, table, takenMark)
}
