package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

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

	if !b.balancerSettled() {
		// a new pair is picked from the brokers it has heard from, so wait until all have reconnected
		return nil, status.Error(codes.Unavailable, "broker balancer is still settling")
	}
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	t := topic.FromPbTopic(req.Topic)
	conf, err := b.fca.ReadTopicConfFromFiler(ctx, t)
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
		if err := b.fca.SaveTopicConfToFiler(ctx, t, conf); err != nil {
			return nil, fmt.Errorf("save topic %s: %w", t, err)
		}
		b.invalidateTopicCache(t)
		glog.V(0).Infof("topic %s partition %v epoch %d ended (reported by %s): %s/%s -> %s/%s at epoch %d", t, topic.FromPbPartition(req.Partition), req.Epoch, req.Broker,
			previousLeader, previousFollower, assignment.LeaderBroker, assignment.FollowerBroker, assignment.Epoch)
		return &mq_pb.EndPartitionGenerationResponse{}, nil
	}
	return nil, status.Errorf(codes.NotFound, "topic %s has no partition %v", t, topic.FromPbPartition(req.Partition))
}

// watchReplica ends this leader's generation when its follower is lost. It starts
// once lp is registered, so the generation never ends under an unlisted partition.
func (b *MessageQueueBroker) watchReplica(t topic.Topic, p topic.Partition, lp *topic.LocalPartition, epoch int64) {
	if lp.Replica == nil {
		return
	}
	<-lp.Replica.Broken()
	if err := lp.Replica.Err(); errors.Is(err, topic.ErrReplicaClosed) || errors.Is(err, topic.ErrReplicaAbandoned) {
		return
	}
	glog.Warningf("topic %s partition %v epoch %d lost follower %s: %v", t, p, epoch, lp.Follower, lp.Replica.Err())
	b.endLeaderGeneration(t, lp, epoch)
}

// endLeaderGeneration stores what this leader holds, seals its fence and reports
// the generation ended. The fence is kept renewed meanwhile, so a new leader waits.
func (b *MessageQueueBroker) endLeaderGeneration(t topic.Topic, lp *topic.LocalPartition, epoch int64) {
	ctx := context.Background()
	p, fence := lp.Partition, lp.Fence
	stopRenewing := b.keepFenceRenewed(fence)
	b.localTopicManager.RemoveLocalPartition(t, lp)
	b.localTopicManager.WaitRetired(ctx, t, p)
	stopRenewing()
	b.sealAndReportGeneration(ctx, t, p, fence, epoch)
}

func (b *MessageQueueBroker) sealAndReportGeneration(ctx context.Context, t topic.Topic, p topic.Partition, fence *topic.PartitionFence, epoch int64) {
	if fence != nil && !fence.IsLost() {
		if err := b.renewPartitionFence(ctx, fence, true); err != nil {
			glog.Warningf("seal topic %s partition %v epoch %d: %v", t, p, epoch, err)
		}
	}
	go b.reportGenerationEnded(t, p, epoch)
}

const generationReportTimeout = 30 * time.Second

// reportGenerationEnded retries until a balancer takes the report: the lost broker
// may have been the balancer, and the partition stays unserved until one does.
func (b *MessageQueueBroker) reportGenerationEnded(t topic.Topic, p topic.Partition, epoch int64) {
	req := &mq_pb.EndPartitionGenerationRequest{
		Topic:     t.ToPbTopic(),
		Partition: p.ToPbPartition(),
		Epoch:     epoch,
		Broker:    string(b.option.BrokerAddress()),
	}
	parent := context.Background()
	if b.ctx != nil {
		parent = b.ctx
	}
	for wait := time.Second; ; wait = min(2*wait, 10*time.Second) {
		// a balancer that stops answering must not hold the retries; a repeat after a
		// save that landed finds the epoch moved on and returns without writing
		ctx, cancel := context.WithTimeout(parent, generationReportTimeout)
		_, err := b.EndPartitionGeneration(ctx, req)
		cancel()
		if err == nil {
			return
		}
		glog.Warningf("report topic %s partition %v epoch %d ended: %v", t, p, epoch, err)
		select {
		case <-parent.Done():
			return
		case <-time.After(wait):
		}
	}
}
