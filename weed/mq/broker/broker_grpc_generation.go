package broker

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EndPartitionGeneration gives a partition whose leader/follower pair broke a new
// pair. A report for an epoch that already moved on is ignored, so both halves of
// a broken pair can report it.
func (b *MessageQueueBroker) EndPartitionGeneration(ctx context.Context, req *mq_pb.EndPartitionGenerationRequest) (resp *mq_pb.EndPartitionGenerationResponse, err error) {
	if !b.isLockOwner() {
		err = b.withBalancerClient(func(client mq_pb.SeaweedMessagingClient) error {
			resp, err = client.EndPartitionGeneration(ctx, req)
			return err
		})
		return resp, err
	}

	b.generationLock.Lock()
	defer b.generationLock.Unlock()
	t := topic.FromPbTopic(req.Topic)
	conf, err := b.fca.ReadTopicConfFromFiler(t)
	if err != nil {
		return nil, fmt.Errorf("read topic %s: %w", t, err)
	}
	for _, assignment := range conf.BrokerPartitionAssignments {
		if !b.partitionsMatch(assignment.Partition, req.Partition) {
			continue
		}
		if assignment.Epoch != req.Epoch {
			return &mq_pb.EndPartitionGenerationResponse{}, nil
		}
		previousLeader, previousFollower := assignment.LeaderBroker, assignment.FollowerBroker
		pub_balancer.ReassignPartition(b.PubBalancer.Brokers, assignment)
		if err := b.fca.SaveTopicConfToFiler(t, conf); err != nil {
			return nil, fmt.Errorf("save topic %s: %w", t, err)
		}
		b.invalidateTopicCache(t)
		glog.V(0).Infof("topic %s partition %v epoch %d ended (reported by %s): %s/%s -> %s/%s at epoch %d", t, topic.FromPbPartition(req.Partition), req.Epoch, req.Broker,
			previousLeader, previousFollower, assignment.LeaderBroker, assignment.FollowerBroker, assignment.Epoch)
		return &mq_pb.EndPartitionGenerationResponse{}, nil
	}
	return nil, status.Errorf(codes.NotFound, "topic %s has no partition %v", t, topic.FromPbPartition(req.Partition))
}
