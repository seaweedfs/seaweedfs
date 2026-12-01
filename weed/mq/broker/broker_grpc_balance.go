package broker

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (b *MessageQueueBroker) BalanceTopics(ctx context.Context, request *mq_pb.BalanceTopicsRequest) (resp *mq_pb.BalanceTopicsResponse, err error) {
	if !b.isLockOwner() {
		proxyErr := b.withBalancerClient(func(client mq_pb.SeaweedMessagingClient) error {
			resp, err = client.BalanceTopics(ctx, request)
			return nil
		})
		if proxyErr != nil {
			return nil, proxyErr
		}
		return resp, err
	}

	for _, action := range b.PubBalancer.BalancePublishers() {
		if move, ok := action.(*pub_balancer.BalanceActionMove); ok {
			if err := b.movePartition(ctx, move); err != nil {
				return nil, err
			}
		}
	}
	return &mq_pb.BalanceTopicsResponse{}, nil
}

// movePartition saves the move's target as the partition's leader at the next
// epoch, so lookups follow it, then tells the source, which persists what it
// holds and seals its fence, and the target, which takes the fence at the new epoch.
func (b *MessageQueueBroker) movePartition(ctx context.Context, move *pub_balancer.BalanceActionMove) error {
	for _, broker := range []string{move.SourceBroker, move.TargetBroker} {
		if _, found := b.PubBalancer.Brokers.Get(broker); !found {
			return status.Errorf(codes.FailedPrecondition, "broker %s not found", broker)
		}
	}
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return err
	}
	defer unlock()

	t, partition := move.TopicPartition.Topic, move.TopicPartition.ToPbPartition()
	var moved *mq_pb.BrokerPartitionAssignment
	if err := retryTopicConfChange(t, func() error {
		conf, entry, err := b.fca.ReadTopicConfFromFilerWithMetadata(ctx, t)
		if err != nil {
			return fmt.Errorf("read topic %s: %w", t, err)
		}
		for _, assignment := range conf.BrokerPartitionAssignments {
			if !b.partitionsMatch(assignment.Partition, partition) {
				continue
			}
			if !pb.ServerAddress(assignment.LeaderBroker).Equals(pb.ServerAddress(move.SourceBroker)) {
				return status.Errorf(codes.FailedPrecondition, "topic %s partition %v is led by %s, not %s", t, move.TopicPartition.Partition, assignment.LeaderBroker, move.SourceBroker)
			}
			pub_balancer.MovePartition(assignment, move.TargetBroker)
			moved = assignment
			return b.fca.SaveTopicConfToFiler(ctx, t, conf, entry)
		}
		return status.Errorf(codes.NotFound, "topic %s has no partition %v", t, move.TopicPartition.Partition)
	}); err != nil {
		return err
	}
	b.invalidateTopicCache(t)
	glog.V(0).Infof("move topic %s partition %v from %s to %s at epoch %d", t, move.TopicPartition.Partition, move.SourceBroker, move.TargetBroker, moved.Epoch)

	// an older epoch makes the source retire its copy, so its last flush lands
	// before the target reads the files
	if err := b.withBrokerClient(false, pb.ServerAddress(move.SourceBroker), func(client mq_pb.SeaweedMessagingClient) error {
		_, err := client.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      t.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{moved},
			IsLeader:                   true,
		})
		return err
	}); err != nil {
		// the target then takes the fence once the source's goes stale
		glog.Warningf("retire topic %s partition %v on %s: %v", t, move.TopicPartition.Partition, move.SourceBroker, err)
	}
	if sourceStats, found := b.PubBalancer.Brokers.Get(move.SourceBroker); found {
		sourceStats.RegisterAssignment(t.ToPbTopic(), partition, false)
	}
	return b.assignTopicPartitionsToBrokers(ctx, t.ToPbTopic(), []*mq_pb.BrokerPartitionAssignment{moved}, true)
}
