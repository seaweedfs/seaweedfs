package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	errFenceLost       = errors.New("partition fence is held by another broker")
	errGenerationEnded = errors.New("partition generation ended")
	// the filer recorded this failure under the request id, so a retry of that id replays it
	errTransactionFailed = errors.New("transaction failed")
)

// fenceTakeTimeout bounds the filer calls a fence take makes while holding
// accessLock, and again the reads of what the partition already stores.
var fenceTakeTimeout = 10 * time.Second

// newLeaderPartition takes the partition's fence for the assignment's epoch before
// anything reads the partition's files, so a previous leader can no longer add to
// them, then starts replicating to the assigned follower.
func (b *MessageQueueBroker) newLeaderPartition(t topic.Topic, partition topic.Partition, assignment *mq_pb.BrokerPartitionAssignment) (*topic.LocalPartition, error) {
	epoch := assignment.Epoch
	ctx, cancel := context.WithTimeout(context.Background(), fenceTakeTimeout)
	defer cancel()
	fence, err := b.takePartitionFence(ctx, t, partition, epoch)
	if err != nil {
		return nil, fmt.Errorf("take fence of %s %s at epoch %d: %w", t, partition, epoch, err)
	}
	localPartition := topic.NewLocalPartition(partition, b.option.LogFlushInterval, b.genLogFlushFunc(t, partition, fence), logstore.GenMergedReadFunc(b, b.chunkLocator(), t, partition, b.partitionTable(t, partition)))
	localPartition.Fence = fence
	readCtx, cancelRead := context.WithTimeout(context.Background(), fenceTakeTimeout)
	err = b.initializePartitionOffsetFromExistingData(readCtx, localPartition, t, partition)
	cancelRead()
	if err != nil {
		localPartition.Shutdown()
		return nil, err
	}
	if follower := assignment.FollowerBroker; follower != "" && !pb.ServerAddress(follower).Equals(b.option.BrokerAddress()) {
		replica, err := topic.StartReplicator(follower, b.grpcDialOption, &mq_pb.PublishFollowMeRequest_InitMessage{
			Topic:     t.ToPbTopic(),
			Partition: assignment.Partition,
			Epoch:     epoch,
			Leader:    string(b.option.BrokerAddress()),
		})
		if err != nil {
			localPartition.Shutdown()
			// callers hold accessLock, so the seal gives up and the report goes out regardless
			sealCtx, cancelSeal := context.WithTimeout(context.Background(), fenceTakeTimeout)
			b.sealAndReportGeneration(sealCtx, t, partition, fence, epoch)
			cancelSeal()
			return nil, fmt.Errorf("%v: %w", err, errGenerationEnded)
		}
		localPartition.Replica, localPartition.Follower = replica, follower
	}
	return localPartition, nil
}

func fenceEpoch(entry *filer_pb.Entry) (int64, error) {
	value, found := entry.Extended[mq.ExtendedAttrFenceEpoch]
	if !found {
		return 0, nil
	}
	return strconv.ParseInt(string(value), 10, 64)
}

// fenceSealWait is how long a new leader leaves an unsealed fence of an earlier
// generation to its holder, which may still be persisting what it holds.
var fenceSealWait = 30 * time.Second

func (b *MessageQueueBroker) takePartitionFence(ctx context.Context, t topic.Topic, partition topic.Partition, epoch int64) (*topic.PartitionFence, error) {
	fencePath := topic.PartitionFencePath(t, partition)
	self := string(b.option.BrokerAddress())

	current, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(fencePath))
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, err
	}
	condition := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
	if current != nil {
		storedEpoch, parseErr := fenceEpoch(current)
		if parseErr != nil {
			return nil, fmt.Errorf("fence %s epoch: %w", fencePath, parseErr)
		}
		writer, sealed := string(current.Extended[mq.ExtendedAttrFenceWriter]), fenceSealed(current)
		switch {
		case storedEpoch > epoch:
			return nil, fmt.Errorf("fence %s is at epoch %d held by %s: %w", fencePath, storedEpoch, writer, errFenceLost)
		case storedEpoch == epoch && (sealed || writer != self):
			// this generation ended, or its follower took it over
			if sealed || time.Since(time.Unix(current.GetAttributes().GetMtime(), 0)) >= fenceSealWait {
				// its end may never have reached a balancer, as when the broker that
				// ended it, or a follower that stopped renewing, went before reporting
				b.reportGenerationEndedOnce(t, partition, epoch)
			}
			return nil, fmt.Errorf("fence %s epoch %d held by %s sealed %v: %w", fencePath, epoch, writer, sealed, errFenceLost)
		case storedEpoch < epoch && !sealed && time.Since(time.Unix(current.GetAttributes().GetMtime(), 0)) < fenceSealWait:
			return nil, fmt.Errorf("fence %s: epoch %d held by %s is still being sealed: %w", fencePath, storedEpoch, writer, errFenceLost)
		}
		condition = currentFenceCondition(current)
		if storedEpoch < epoch && !sealed {
			// judged stale by its mtime, which a renewal changes but the token does not
			condition = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: current}
		}
	}
	fence, err := b.writePartitionFence(ctx, fencePath, condition, epoch, false)
	if err != nil {
		return nil, err
	}
	glog.V(0).Infof("broker %s took fence %s at epoch %d", self, fencePath, epoch)
	return fence, nil
}

// takeOverPartitionFence moves the fence from a lost leader to this follower within
// the same generation, unless the leader sealed it or someone else moved it first.
func (b *MessageQueueBroker) takeOverPartitionFence(ctx context.Context, t topic.Topic, partition topic.Partition, epoch int64, leader string) (*topic.PartitionFence, error) {
	fencePath := topic.PartitionFencePath(t, partition)
	current, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(fencePath))
	if err != nil {
		return nil, err
	}
	storedEpoch, _ := fenceEpoch(current)
	if writer := string(current.Extended[mq.ExtendedAttrFenceWriter]); writer != leader || storedEpoch != epoch || fenceSealed(current) {
		return nil, fmt.Errorf("fence %s is held by %s at epoch %d sealed %v: %w", fencePath, writer, storedEpoch, fenceSealed(current), errFenceLost)
	}
	return b.writePartitionFence(ctx, fencePath, currentFenceCondition(current), epoch, false)
}

// currentFenceCondition holds while the fence is still current; a fence written
// before tokens is matched as a whole entry.
func currentFenceCondition(current *filer_pb.Entry) *filer_pb.WriteCondition_Clause {
	if token := current.Extended[s3_constants.ExtETagKey]; len(token) > 0 {
		return fenceTokenCondition(string(token))
	}
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: current}
}

// writePartitionFence stores the fence for this broker under a fresh token. The
// token is the entry's etag, so writes can require it without reading the entry
// back through a filer that may not have caught up with the owner.
func (b *MessageQueueBroker) writePartitionFence(ctx context.Context, fencePath string, condition *filer_pb.WriteCondition_Clause, epoch int64, sealed bool) (*topic.PartitionFence, error) {
	token := uuid.NewString()
	if err := b.putFence(ctx, fencePath, condition, epoch, token, sealed); err != nil {
		return nil, err
	}
	return topic.NewPartitionFence(fencePath, epoch, token), nil
}

// renewPartitionFence refreshes the held fence's mtime, which tells a new leader
// this holder is still persisting. Sealing also replaces the token, so a follower
// that read the fence unsealed cannot take it over afterwards.
func (b *MessageQueueBroker) renewPartitionFence(ctx context.Context, fence *topic.PartitionFence, seal bool) error {
	held, token := fence.Token(), fence.Token()
	if seal {
		token = uuid.NewString()
	}
	err := b.putFence(ctx, fence.Path, fenceTokenCondition(held), fence.Epoch, token, seal)
	if errors.Is(err, errFenceLost) {
		fence.MarkLost()
	}
	if err != nil {
		return err
	}
	fence.Hold(token)
	return nil
}

// fenceRenewInterval keeps a persisting holder's fence well inside fenceSealWait.
var fenceRenewInterval = fenceSealWait / 3

// keepFenceRenewed renews fence now and then periodically until stop, so a new
// leader keeps waiting while this broker persists what it holds.
func (b *MessageQueueBroker) keepFenceRenewed(fence *topic.PartitionFence) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if err := b.renewPartitionFence(ctx, fence, false); errors.Is(err, errFenceLost) {
				glog.Warningf("fence %s moved on while persisting: %v", fence.Path, err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(fenceRenewInterval):
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

func (b *MessageQueueBroker) putFence(ctx context.Context, fencePath string, condition *filer_pb.WriteCondition_Clause, epoch int64, token string, sealed bool) error {
	dir, name := util.FullPath(fencePath).DirAndName()
	now := time.Now().Unix()
	entry := &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Crtime:   now,
			Mtime:    now,
			FileMode: uint32(os.FileMode(0644)),
		},
		Extended: map[string][]byte{
			mq.ExtendedAttrFenceWriter: []byte(b.option.BrokerAddress()),
			mq.ExtendedAttrFenceEpoch:  []byte(strconv.FormatInt(epoch, 10)),
			s3_constants.ExtETagKey:    []byte(token),
		},
	}
	if sealed {
		entry.Extended[mq.ExtendedAttrFenceSealed] = []byte("true")
	}
	mutation := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: entry}
	requestId := uuid.NewString()
	return retryLogWrite(ctx, fencePath, func() error {
		// stamped per attempt, so a renewal that lands late is not already stale;
		// a replayed request id answers with the outcome the filer recorded
		entry.Attributes.Mtime = time.Now().Unix()
		err := b.fencedTransaction(ctx, fencePath, condition, requestId, mutation)
		if errors.Is(err, errTransactionFailed) {
			requestId = uuid.NewString()
		}
		return err
	})
}

func fenceSealed(entry *filer_pb.Entry) bool {
	return string(entry.Extended[mq.ExtendedAttrFenceSealed]) == "true"
}

// retireStaleLeader retires p if it lost its fence or holds it for an older
// leadership than epoch, so the partition reloads from its files under a new
// fence. p stays registered until its last flush lands, so a concurrent loader
// finds it and waits for the same flush rather than taking the fence first.
// The caller holds accessLock; it is released during the wait, because the flush
// takes it, so the caller must look the partition up again.
func (b *MessageQueueBroker) retireStaleLeader(t topic.Topic, p *topic.LocalPartition, epoch int64) bool {
	if p == nil || p.Fence == nil || (!p.Fence.IsLost() && p.Fence.Epoch >= epoch) {
		return false
	}
	// a new leader keeps waiting however long the last flush takes
	if _, renewing := b.retiringFences[p]; !renewing && !p.Fence.IsLost() {
		if b.retiringFences == nil {
			b.retiringFences = map[*topic.LocalPartition]func(){}
		}
		b.retiringFences[p] = b.keepFenceRenewed(p.Fence)
	}
	p.Shutdown()
	b.accessLock.Unlock()
	p.LogBuffer.WaitForShutdown()
	b.accessLock.Lock()
	// concurrent loaders share the renewals, stopped by whichever gets here first so none lands after the seal
	if stop, renewing := b.retiringFences[p]; renewing {
		stop()
		delete(b.retiringFences, p)
	}
	// once the broker is stopping, its Shutdown retires p instead
	removed := b.localTopicManager.RemoveLocalPartition(t, p)
	if removed && !p.Fence.IsLost() {
		// its last flush landed, so the next leader need not wait out fenceSealWait
		ctx, cancel := context.WithTimeout(context.Background(), fenceTakeTimeout)
		if err := b.renewPartitionFence(ctx, p.Fence, true); err != nil {
			glog.V(0).Infof("seal stale fence %s: %v", p.Fence.Path, err)
		}
		cancel()
	}
	return removed || b.localTopicManager.GetLocalPartition(t, p.Partition) != p
}

// fenceTokenCondition holds while the fence entry is still the one written with token.
func fenceTokenCondition(token string) *filer_pb.WriteCondition_Clause {
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{token}}
}

// fencedTransaction applies mutations on the filer owning the fence while condition
// holds on the fence entry; a failed condition is errFenceLost.
func (b *MessageQueueBroker) fencedTransaction(ctx context.Context, fencePath string, condition *filer_pb.WriteCondition_Clause, requestId string, mutations ...*filer_pb.ObjectMutation) error {
	var resp *filer_pb.ObjectTransactionResponse
	err := b.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		resp, err = client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:      fencePath,
			RouteKey:     s3_constants.ObjectWriteRouteKeyPrefix + fencePath,
			ConditionKey: fencePath,
			Condition:    &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}},
			Mutations:    mutations,
			RequestId:    requestId,
		})
		return err
	})
	if err != nil {
		return err
	}
	if resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
		return fmt.Errorf("%s: %w", fencePath, errFenceLost)
	}
	if resp.Error != "" {
		return fmt.Errorf("transaction on %s: %s: %w", fencePath, resp.Error, errTransactionFailed)
	}
	return nil
}
