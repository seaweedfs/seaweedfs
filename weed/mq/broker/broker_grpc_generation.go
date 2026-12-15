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
	if err = retryTopicConfChange(t, func() error {
		return b.endPartitionGeneration(ctx, t, req)
	}); err != nil {
		return nil, err
	}
	return &mq_pb.EndPartitionGenerationResponse{}, nil
}

// endPartitionGeneration makes one read-modify-write of t's topic.conf for req;
// a redo after a refused save finds the epoch moved on if another balancer ended it.
func (b *MessageQueueBroker) endPartitionGeneration(ctx context.Context, t topic.Topic, req *mq_pb.EndPartitionGenerationRequest) error {
	conf, entry, err := b.fca.ReadTopicConfFromFilerWithMetadata(ctx, t)
	if err != nil {
		return fmt.Errorf("read topic %s: %w", t, err)
	}
	for _, assignment := range conf.BrokerPartitionAssignments {
		if !b.partitionsMatch(assignment.Partition, req.Partition) {
			continue
		}
		if assignment.Epoch != req.Epoch {
			return nil
		}
		previousLeader, previousFollower := assignment.LeaderBroker, assignment.FollowerBroker
		pub_balancer.ReassignPartition(b.PubBalancer.Brokers, assignment)
		if err := b.fca.SaveTopicConfToFiler(ctx, t, conf, entry); err != nil {
			return fmt.Errorf("save topic %s: %w", t, err)
		}
		b.invalidateTopicCache(t)
		glog.V(0).Infof("topic %s partition %v epoch %d ended (reported by %s): %s/%s -> %s/%s at epoch %d", t, topic.FromPbPartition(req.Partition), req.Epoch, req.Broker,
			previousLeader, previousFollower, assignment.LeaderBroker, assignment.FollowerBroker, assignment.Epoch)
		return nil
	}
	return status.Errorf(codes.NotFound, "topic %s has no partition %v", t, topic.FromPbPartition(req.Partition))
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
	b.reportGenerationEndedOnce(t, p, epoch)
}

type generationReportKey struct {
	topic     topic.Topic
	partition topic.Partition
	epoch     int64
}

// reportGenerationEndedOnce reports in the background unless a report of the
// same generation is still being retried.
func (b *MessageQueueBroker) reportGenerationEndedOnce(t topic.Topic, p topic.Partition, epoch int64) {
	key := generationReportKey{t, p, epoch}
	if _, retrying := b.generationReports.LoadOrStore(key, struct{}{}); retrying {
		return
	}
	go func() {
		defer b.generationReports.Delete(key)
		b.reportGenerationEnded(t, p, epoch)
	}()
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
