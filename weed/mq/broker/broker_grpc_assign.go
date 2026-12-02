package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AssignTopicPartitions Runs on the assigned broker, to execute the topic partition assignment
func (b *MessageQueueBroker) AssignTopicPartitions(c context.Context, request *mq_pb.AssignTopicPartitionsRequest) (*mq_pb.AssignTopicPartitionsResponse, error) {
	ret := &mq_pb.AssignTopicPartitionsResponse{}

	// drain existing topic partition subscriptions
	for _, assignment := range request.BrokerPartitionAssignments {
		t := topic.FromPbTopic(request.Topic)
		partition := topic.FromPbPartition(assignment.Partition)
		b.accessLock.Lock()
		localPartition := b.localTopicManager.GetLocalPartition(t, partition)
		// a drain waits too, so it seals only after the pending flush lands
		for localPartition == nil && b.localTopicManager.RetiringPartition(t, partition) != nil {
			// its flush takes accessLock, so wait without it
			b.accessLock.Unlock()
			if err := b.localTopicManager.WaitRetired(c, t, partition); err != nil {
				return nil, status.FromContextError(err).Err()
			}
			b.accessLock.Lock()
			localPartition = b.localTopicManager.GetLocalPartition(t, partition)
		}
		if request.IsDraining {
			// a drain names a generation; one loaded on the same boundaries may be another
			if localPartition != nil && partition.UnixTimeNs != 0 && !sameGeneration(t, localPartition.Partition, partition) {
				localPartition = nil
			}
			// TODO drain existing topic partition subscriptions
			release := func() {}
			if localPartition != nil {
				// a loader with an older topic.conf would otherwise take the fence between the last flush and the seal
				release = b.localTopicManager.HoldRetired(t, localPartition)
			}
			removed := b.localTopicManager.RemoveLocalPartition(t, localPartition)
			b.accessLock.Unlock()
			err := b.sealDrainedPartition(c, t, partition, localPartition, removed)
			// a failed seal leaves the range unsealed and unassigned, for the orphan pass
			release()
			if err != nil {
				return nil, status.Errorf(codes.Unavailable, "seal drained %s %s: %v", t, partition, err)
			}
			continue
		} else {
			for b.retireStaleLeader(t, localPartition, assignment.Epoch) {
				localPartition = b.localTopicManager.GetLocalPartition(t, partition)
			}
			// checked after the reload, which can wait out a Shutdown that starts meanwhile
			if b.localTopicManager.IsStopping() {
				b.accessLock.Unlock()
				return nil, status.Errorf(codes.Unavailable, "broker %s is stopping", b.option.BrokerAddress())
			}
			// a follower learns of its partition from the leader's follow stream
			isLeader := assignment.LeaderBroker == "" || pb.ServerAddress(assignment.LeaderBroker).Equals(b.option.BrokerAddress())
			if isLeader && localPartition == nil {
				localPartition, genErr := b.newLeaderPartition(t, partition, assignment)
				if genErr != nil {
					b.accessLock.Unlock()
					return nil, status.Errorf(codes.Unavailable, "%v", genErr)
				}
				if !b.localTopicManager.AddLocalPartition(t, localPartition) {
					localPartition.Shutdown()
					b.accessLock.Unlock()
					return nil, status.Errorf(codes.Unavailable, "broker %s is stopping", b.option.BrokerAddress())
				}
				go b.watchReplica(t, partition, localPartition, assignment.Epoch)
				go b.purgeLoadedPartition(t, localPartition)
			}
		}
		b.accessLock.Unlock()
	}

	return ret, nil
}

// sealDrainedPartition waits for the last flush of a partition a repartition
// drained and seals its fence, so a publisher still holding the old assignment
// cannot load the range again and add to it, and readers can take it as complete.
// A range its leader does not have loaded has its stored fence sealed as found.
func (b *MessageQueueBroker) sealDrainedPartition(ctx context.Context, t topic.Topic, partition topic.Partition, p *topic.LocalPartition, removed bool) error {
	if p != nil {
		if !removed {
			// a broker shutdown under way retires p itself; seal after its last flush
			glog.V(0).Infof("drain %s %s: retired by the broker shutdown", t, partition)
		}
		p.LogBuffer.WaitForShutdown()
		if p.Fence == nil || p.Fence.IsLost() {
			return nil
		}
		if !p.StoredAll() {
			// its follower takes over to store the rest, which a sealed fence would refuse
			return fmt.Errorf("last flush of %s %s left offsets unstored", t, partition)
		}
		return b.renewPartitionFence(ctx, p.Fence, true)
	}
	fencePath := topic.PartitionFencePath(t, partition)
	for {
		current, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(fencePath))
		if errors.Is(err, filer_pb.ErrNotFound) || (err == nil && (current == nil || fenceSealed(current))) {
			return nil
		}
		if err != nil {
			return err
		}
		// a holder renewing it, as a follower storing what it took over does, seals it when done
		if time.Since(time.Unix(current.GetAttributes().GetMtime(), 0)) >= fenceSealWait {
			epoch, err := fenceEpoch(current)
			if err != nil {
				return err
			}
			// judged stale by its mtime, which a renewal changes but the token does not
			stale := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: current}
			if _, err = b.writePartitionFence(ctx, fencePath, stale, epoch, true); !errors.Is(err, errFenceLost) {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(drainSealPoll):
		}
	}
}

// drainSealPoll is how often a drain looks again at a fence another holder is still renewing.
var drainSealPoll = time.Second

// called by broker leader to drain existing partitions.
// new/updated partitions will be detected by broker from the filer
func (b *MessageQueueBroker) assignTopicPartitionsToBrokers(ctx context.Context, t *schema_pb.Topic, assignments []*mq_pb.BrokerPartitionAssignment, isAdd bool) error {
	// notify the brokers to create the topic partitions in parallel
	var wg sync.WaitGroup
	var errsLock sync.Mutex
	var errs []error
	for _, bpa := range assignments {
		wg.Add(1)
		go func(bpa *mq_pb.BrokerPartitionAssignment) {
			defer wg.Done()
			if doCreateErr := b.withBrokerClient(false, pb.ServerAddress(bpa.LeaderBroker), func(client mq_pb.SeaweedMessagingClient) error {
				_, doCreateErr := client.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
					Topic:                      t,
					BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{bpa},
					IsLeader:                   true,
					IsDraining:                 !isAdd,
				})
				if doCreateErr != nil {
					if !isAdd {
						return fmt.Errorf("drain topic %s %v on %s: %v", t, bpa.LeaderBroker, bpa.Partition, doCreateErr)
					} else {
						return fmt.Errorf("create topic %s %v on %s: %v", t, bpa.LeaderBroker, bpa.Partition, doCreateErr)
					}
				}
				// only a broker's own connection registers it, so one not connected is not made to look live
				if brokerStats, found := b.PubBalancer.Brokers.Get(bpa.LeaderBroker); found {
					brokerStats.RegisterAssignment(t, bpa.Partition, isAdd)
				}
				return nil
			}); doCreateErr != nil {
				glog.Errorf("create topic %s partition %+v on %s: %v", t, bpa.Partition, bpa.LeaderBroker, doCreateErr)
				errsLock.Lock()
				errs = append(errs, doCreateErr)
				errsLock.Unlock()
			}
		}(bpa)
	}
	wg.Wait()

	return errors.Join(errs...)
}
