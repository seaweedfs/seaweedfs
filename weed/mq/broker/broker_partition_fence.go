package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	errFenceLost = errors.New("partition fence is held by another broker")
	// the filer recorded this failure under the request id, so a retry of that id replays it
	errTransactionFailed = errors.New("transaction failed")
)

// fenceTakeTimeout bounds the filer calls a fence take makes while holding accessLock.
var fenceTakeTimeout = 10 * time.Second

// newLeaderPartition takes the partition's fence for epoch before anything reads
// the partition's files, so a previous leader can no longer add to them.
func (b *MessageQueueBroker) newLeaderPartition(t topic.Topic, partition topic.Partition, epoch int64) (*topic.LocalPartition, error) {
	ctx, cancel := context.WithTimeout(context.Background(), fenceTakeTimeout)
	defer cancel()
	fence, err := b.takePartitionFence(ctx, t, partition, epoch)
	if err != nil {
		return nil, fmt.Errorf("take fence of %s %s at epoch %d: %w", t, partition, epoch, err)
	}
	localPartition := topic.NewLocalPartition(partition, b.option.LogFlushInterval, b.genLogFlushFunc(t, partition, fence), logstore.GenMergedReadFunc(b, t, partition))
	localPartition.Fence = fence
	if err := b.initializePartitionOffsetFromExistingData(localPartition, t, partition); err != nil {
		localPartition.Shutdown()
		return nil, err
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

func (b *MessageQueueBroker) takePartitionFence(ctx context.Context, t topic.Topic, partition topic.Partition, epoch int64) (*topic.PartitionFence, error) {
	fencePath := util.FullPath(topic.PartitionFencePath(t, partition))
	dir, name := fencePath.DirAndName()
	self := string(b.option.BrokerAddress())

	current, _, _, err := filer_pb.GetEntry(ctx, b, fencePath)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, err
	}
	condition := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
	if current != nil {
		storedEpoch, parseErr := fenceEpoch(current)
		if parseErr != nil {
			return nil, fmt.Errorf("fence %s epoch: %w", fencePath, parseErr)
		}
		if storedEpoch > epoch {
			return nil, fmt.Errorf("fence %s is at epoch %d held by %s: %w", fencePath, storedEpoch, current.Extended[mq.ExtendedAttrFenceWriter], errFenceLost)
		}
		if string(current.Extended[mq.ExtendedAttrFenceSealed]) == "true" {
			return nil, fmt.Errorf("fence %s is sealed", fencePath)
		}
		condition = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: current}
		if token := current.Extended[s3_constants.ExtETagKey]; len(token) > 0 {
			condition = fenceTokenCondition(string(token))
		}
	}

	// The token is the fence entry's etag, so writes can require it without reading
	// the entry back through a filer that may not have caught up with the owner.
	token := uuid.NewString()
	now := time.Now().Unix()
	fenceEntry := &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Crtime:   now,
			Mtime:    now,
			FileMode: uint32(os.FileMode(0644)),
		},
		Extended: map[string][]byte{
			mq.ExtendedAttrFenceWriter: []byte(self),
			mq.ExtendedAttrFenceEpoch:  []byte(strconv.FormatInt(epoch, 10)),
			s3_constants.ExtETagKey:    []byte(token),
		},
	}
	if err := b.fencedTransaction(ctx, string(fencePath), condition, uuid.NewString(), &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_PUT,
		Directory: dir,
		Entry:     fenceEntry,
	}); err != nil {
		return nil, err
	}
	glog.V(0).Infof("broker %s took fence %s at epoch %d", self, fencePath, epoch)
	return &topic.PartitionFence{Path: string(fencePath), Epoch: epoch, Token: token}, nil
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
	p.Shutdown()
	b.accessLock.Unlock()
	p.LogBuffer.WaitForShutdown()
	b.accessLock.Lock()
	// once the broker is stopping, its Shutdown retires p instead
	return b.localTopicManager.RemoveLocalPartition(t, p) || b.localTopicManager.GetLocalPartition(t, p.Partition) != p
}

// fenceTokenCondition holds while the fence entry is still the one written with token.
func fenceTokenCondition(token string) *filer_pb.WriteCondition_Clause {
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{token}}
}

// fencedTransaction applies mutation on the filer owning the fence while condition
// holds on the fence entry; a failed condition is errFenceLost.
func (b *MessageQueueBroker) fencedTransaction(ctx context.Context, fencePath string, condition *filer_pb.WriteCondition_Clause, requestId string, mutation *filer_pb.ObjectMutation) error {
	var resp *filer_pb.ObjectTransactionResponse
	err := b.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		resp, err = client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:      fencePath,
			RouteKey:     s3_constants.ObjectWriteRouteKeyPrefix + fencePath,
			ConditionKey: fencePath,
			Condition:    &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}},
			Mutations:    []*filer_pb.ObjectMutation{mutation},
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
