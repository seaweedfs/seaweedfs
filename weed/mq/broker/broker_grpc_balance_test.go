package broker

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// newPeer is another broker on b's filer, serving gRPC at its own address.
func newPeer(t *testing.T, b *MessageQueueBroker) *MessageQueueBroker {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	flushCtx, flushCancel := context.WithCancel(context.Background())
	t.Cleanup(flushCancel)
	p := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port},
		grpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:      b.currentFiler,
		flushCtx:          flushCtx,
		localTopicManager: topic.NewLocalTopicManager(),
		topicCache:        map[string]*topicCacheEntry{},
	}
	p.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: p.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{p.GetFiler()} },
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, p)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	t.Cleanup(p.localTopicManager.Shutdown)
	return p
}

// newMove sets up a balancer whose next mq.balance moves one of two partitions,
// each led by source at epoch 1 and holding an unflushed message, to target.
func newMove(t *testing.T) (f *fencingFiler, b, source, target *MessageQueueBroker) {
	f, b = newBalancer(t)
	source, target = newPeer(t, b), newPeer(t, b)
	src, tgt := string(source.option.BrokerAddress()), string(target.option.BrokerAddress())
	b.PubBalancer.Brokers.Set(src, pub_balancer.NewBrokerStats())
	b.PubBalancer.Brokers.Set(tgt, pub_balancer.NewBrokerStats())

	halves := []topic.Partition{
		{RingSize: 2520, RangeStop: 1260, UnixTimeNs: 1},
		{RingSize: 2520, RangeStart: 1260, RangeStop: 2520, UnixTimeNs: 1},
	}
	conf := &mq_pb.ConfigureTopicResponse{}
	stats := &mq_pb.BrokerStats{Stats: map[string]*mq_pb.TopicPartitionStats{}}
	for _, p := range halves {
		assignment := &mq_pb.BrokerPartitionAssignment{Partition: p.ToPbPartition(), LeaderBroker: src, Epoch: 1}
		conf.BrokerPartitionAssignments = append(conf.BrokerPartitionAssignments, assignment)
		if _, err := source.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := source.localTopicManager.GetLocalPartition(fenceTestTopic, p).PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
		stats.Stats[p.String()] = &mq_pb.TopicPartitionStats{Topic: fenceTestTopic.ToPbTopic(), Partition: p.ToPbPartition()}
	}
	f.put(topicConfPath, topicConfEntry(conf))
	sourceStats, _ := b.PubBalancer.Brokers.Get(src)
	sourceStats.UpdateStats(stats)
	return f, b, source, target
}

// movedAssignment is the stored assignment of the partition the move gave target,
// failing unless the other partition is still the source's at epoch 1.
func movedAssignment(t *testing.T, f *fencingFiler, source, target *MessageQueueBroker) *mq_pb.BrokerPartitionAssignment {
	t.Helper()
	src, tgt := string(source.option.BrokerAddress()), string(target.option.BrokerAddress())
	var moved *mq_pb.BrokerPartitionAssignment
	for _, assignment := range f.topicConf(t).BrokerPartitionAssignments {
		if assignment.LeaderBroker == tgt {
			if moved != nil {
				t.Fatalf("more than one partition moved to %s", tgt)
			}
			moved = assignment
		} else if assignment.LeaderBroker != src || assignment.Epoch != 1 {
			t.Errorf("unmoved partition stored as %s at epoch %d", assignment.LeaderBroker, assignment.Epoch)
		}
	}
	if moved == nil || moved.Epoch != 2 {
		t.Fatalf("topic.conf move %v, want one partition led by %s at epoch 2", moved, tgt)
	}
	return moved
}

// mq.balance moves a partition through topic.conf: the target leads it at the
// next epoch, the source's unflushed messages land under its own fence first,
// and the target then holds the fence.
func TestBalanceMovesAPartitionThroughTopicConf(t *testing.T) {
	f, b, source, target := newMove(t)
	tgt := string(target.option.BrokerAddress())
	if _, err := b.BalanceTopics(context.Background(), &mq_pb.BalanceTopicsRequest{}); err != nil {
		t.Fatal(err)
	}

	p := topic.FromPbPartition(movedAssignment(t, f, source, target).Partition)
	if source.localTopicManager.GetLocalPartition(fenceTestTopic, p) != nil {
		t.Error("the source still serves the moved partition")
	}
	if lp := target.localTopicManager.GetLocalPartition(fenceTestTopic, p); lp == nil || lp.Fence.Epoch != 2 {
		t.Fatalf("target holds %v, want the partition at epoch 2", lp)
	}
	fencePath := topic.PartitionFencePath(fenceTestTopic, p)
	if fence := f.entry(fencePath); string(fence.Extended[mq.ExtendedAttrFenceWriter]) != tgt || string(fence.Extended[mq.ExtendedAttrFenceEpoch]) != "2" {
		t.Fatalf("fence %v, want the target's at epoch 2", fence.Extended)
	}

	txns := f.transactions()
	flushed := slices.IndexFunc(txns, func(txn *filer_pb.ObjectTransactionRequest) bool {
		return txn.Mutations[0].Directory == topic.PartitionDir(fenceTestTopic, p) && strings.HasPrefix(txn.Mutations[0].Entry.Name, "20")
	})
	taken := slices.IndexFunc(txns, func(txn *filer_pb.ObjectTransactionRequest) bool {
		return txn.ConditionKey == fencePath && string(txn.Mutations[0].Entry.Extended[mq.ExtendedAttrFenceWriter]) == tgt
	})
	if flushed < 0 || taken < flushed {
		t.Fatalf("source flush at transaction %d, target fence at %d: the source's message must land first", flushed, taken)
	}
}

// A target that refuses the move fails mq.balance, while the move stays saved
// for a retry or for the target to load on first use.
func TestBalanceReportsATargetThatRefuses(t *testing.T) {
	f, b, source, target := newMove(t)
	target.localTopicManager.Shutdown()

	if _, err := b.BalanceTopics(context.Background(), &mq_pb.BalanceTopicsRequest{}); err == nil {
		t.Fatal("a move the target refused reported success")
	}
	movedAssignment(t, f, source, target)
}

// A source told of a move retires its copy, and a last flush that outlasts
// fenceSealWait keeps the fence renewed: the target is refused until the window
// lands and the fence is sealed, so no acked message is dropped.
func TestSlowRetirementKeepsTheTargetWaiting(t *testing.T) {
	f, b := newFencingFiler(t)
	defer func(wait, interval time.Duration) { fenceSealWait, fenceRenewInterval = wait, interval }(fenceSealWait, fenceRenewInterval)
	// fence mtimes are whole seconds, so the wait must span a few of them
	fenceSealWait, fenceRenewInterval = 2*time.Second, 100*time.Millisecond
	old, _ := newFencedPartition(t, b)
	takenAt := time.Now()
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(gate) }) })
	f.mu.Lock()
	f.uploadGate = gate
	f.mu.Unlock()

	const tgt = "127.0.0.1:18888"
	retired := make(chan error, 1)
	go func() {
		_, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      fenceTestTopic.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: tgt, Epoch: 2}},
		})
		retired <- err
	}()
	for deadline := time.Now().Add(10 * time.Second); f.uploads.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the source's last flush never started")
		}
	}
	time.Sleep(time.Until(takenAt.Add(fenceSealWait + 1500*time.Millisecond)))

	_, target := newFencingFiler(t)
	target.currentFiler, target.option = b.currentFiler, &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 18888}
	if _, err := target.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 2); !errors.Is(err, errFenceLost) {
		t.Fatalf("the target took the fence during the source's last flush: %v", err)
	}

	release.Do(func() { close(gate) })
	select {
	case err := <-retired:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("retirement never finished")
	}
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	if stored := f.entry(path); !fenceSealed(stored) || string(stored.Extended[mq.ExtendedAttrFenceEpoch]) != "1" {
		t.Fatalf("fence %v after retirement, want epoch 1 sealed", stored.Extended)
	}
	isWindow := func(txn *filer_pb.ObjectTransactionRequest) bool {
		return strings.HasPrefix(txn.Mutations[0].Entry.Name, "20")
	}
	txns := f.transactions()
	if !slices.ContainsFunc(txns, isWindow) {
		t.Fatal("the source's last window never landed")
	}
	f.mu.Lock()
	for _, txn := range txns {
		if isWindow(txn) && f.outcome[txn.RequestId].GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
			t.Error("the source's last window was refused")
		}
	}
	f.mu.Unlock()
	if _, err := target.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 2); err != nil {
		t.Fatalf("the target could not take the sealed fence: %v", err)
	}
}

// A move whose topic.conf save applied but lost its answer is retried on the next
// filer as the same request, so it is not redone over its own save and refused.
func TestBalanceMoveKeepsASaveWhoseAnswerWasLost(t *testing.T) {
	f, b, source, target := newMove(t)
	b.fca.GetFilers = func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler(), b.GetFiler()} }
	f.mu.Lock()
	f.dropResponses = 1
	f.mu.Unlock()

	if _, err := b.BalanceTopics(context.Background(), &mq_pb.BalanceTopicsRequest{}); err != nil {
		t.Fatal(err)
	}
	movedAssignment(t, f, source, target)
}
