package broker

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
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

	ret := &mq_pb.BalanceTopicsResponse{}

	actions := b.PubBalancer.BalancePublishers()
	for _, action := range actions {
		if move, ok := action.(*pub_balancer.BalanceActionMove); ok {
			if err = b.saveLeaderMove(move); err != nil {
				return ret, err
			}
		}
	}
	err = b.PubBalancer.ExecuteBalanceAction(actions, b.grpcDialOption)

	return ret, err
}

// saveLeaderMove records the move's target as the partition's leader at the next
// epoch, as a failover does, so publishers look up the target and its fence take
// is not refused by the source's.
func (b *MessageQueueBroker) saveLeaderMove(move *pub_balancer.BalanceActionMove) error {
	t, partition := move.TopicPartition.Topic, move.TopicPartition.Partition
	conf, err := b.fca.ReadTopicConfFromFiler(t)
	if err != nil {
		return fmt.Errorf("read topic %s conf: %w", t, err)
	}
	for _, assignment := range conf.BrokerPartitionAssignments {
		if !partition.LogicalEquals(topic.FromPbPartition(assignment.Partition)) {
			continue
		}
		if !pb.ServerAddress(assignment.LeaderBroker).Equals(pb.ServerAddress(move.SourceBroker)) {
			return fmt.Errorf("topic %s partition %s is led by %s, not %s", t, partition, assignment.LeaderBroker, move.SourceBroker)
		}
		if pb.ServerAddress(assignment.FollowerBroker).Equals(pb.ServerAddress(move.TargetBroker)) {
			assignment.FollowerBroker = move.SourceBroker
		}
		assignment.LeaderBroker = move.TargetBroker
		assignment.Epoch++
		if err := b.fca.SaveTopicConfToFiler(t, conf); err != nil {
			return fmt.Errorf("save topic %s conf: %w", t, err)
		}
		b.invalidateTopicCache(t)
		move.Epoch = assignment.Epoch
		return nil
	}
	return fmt.Errorf("topic %s partition %s has no assignment", t, partition)
}
