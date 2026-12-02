package broker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
)

func drain(t *testing.T, b *MessageQueueBroker) {
	t.Helper()
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1}},
		IsDraining:                 true,
	}); err != nil {
		t.Fatal(err)
	}
}

// A drained partition's last window is stored and its fence sealed before the
// drain answers, so the repartition that drained it moves on from a range that
// can take nothing more.
func TestDrainFlushesAndSealsThePartition(t *testing.T) {
	f, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	drain(t, b)

	txns := withoutRenewals(f.transactions())
	if len(txns) != 3 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") || !fenceSealed(txns[2].Mutations[0].Entry) {
		t.Fatalf("%d transactions, want the fence, the last window, then the seal", len(txns))
	}
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))) {
		t.Fatal("the drained partition's fence is not sealed")
	}

	// a publisher still holding the old assignment cannot load the range again
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", Epoch: 1},
	}}
	if p, _, err := b.doGetOrGenLocalPartition(fenceTestTopic, fenceTestPartition, conf); err == nil {
		p.LogBuffer.ShutdownLogBuffer()
		t.Fatal("reloaded a sealed range")
	}
}

// A repartition whose topic.conf save fails leaves the old ranges as they were:
// still assigned, unsealed and taking writes.
func TestFailedRepartitionKeepsTheOldRangesWritable(t *testing.T) {
	f, seed := newFencingFiler(t)
	b, address := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, b)
	b.PubBalancer.Brokers.Set(address, pub_balancer.NewBrokerStats())
	b.PubBalancer.OnPartitionChange = func(*schema_pb.Topic, []*mq_pb.BrokerPartitionAssignment) {}
	ctx := context.Background()
	if _, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	old := f.topicConf(t).BrokerPartitionAssignments[0]
	partition := topic.FromPbPartition(old.Partition)

	f.mu.Lock()
	f.failLockKey = topicConfPath
	f.mu.Unlock()
	if _, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 2}); err == nil {
		t.Fatal("repartition succeeded without saving topic.conf")
	}
	f.mu.Lock()
	f.failLockKey = ""
	f.mu.Unlock()

	if fence := f.entry(topic.PartitionFencePath(fenceTestTopic, partition)); fence == nil || fenceSealed(fence) {
		t.Fatal("the range topic.conf still assigns is sealed")
	}
	if got := f.topicConf(t).BrokerPartitionAssignments; len(got) != 1 || !proto.Equal(got[0], old) {
		t.Fatalf("topic.conf now %v", got)
	}
	b.accessLock.Lock()
	local := b.localTopicManager.GetLocalPartition(fenceTestTopic, partition)
	b.accessLock.Unlock()
	if local == nil {
		t.Fatal("the assigned range was unloaded")
	}
	if _, err := local.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatalf("the assigned range refuses writes: %v", err)
	}
}

// A follower that took the fence over and is still storing what it acked keeps
// it: the drain leaves the fence to it until it seals it, so its writes land.
func TestDrainLeavesAFenceTakenOverByAFollower(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	follower := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), false)
	f.put(path, follower)

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		drain(t, b)
	}()
	time.Sleep(200 * time.Millisecond)
	if got := f.entry(path); fenceSealed(got) || string(got.Extended[mq.ExtendedAttrFenceWriter]) != "127.0.0.1:19999" {
		t.Fatal("the drain took the fence from the follower storing under it")
	}
	select {
	case <-drained:
		t.Fatal("the drain answered before the range was sealed")
	default:
	}

	// the follower stores its last window and seals the fence itself
	sealed := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), true)
	f.put(path, sealed)
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the drain did not see the follower's seal")
	}
	if got := f.entry(path); !proto.Equal(got, sealed) {
		t.Fatalf("fence %v, want the follower's seal as it wrote it", got)
	}
}

// A holder renewing a fence the drain read as stale keeps it: the seal requires
// the entry as read, since a renewal moves the mtime but keeps the token.
func TestDrainLeavesAFenceRenewedAfterItsRead(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	defer func(poll time.Duration) { drainSealPoll = poll }(drainSealPoll)
	drainSealPoll = 10 * time.Millisecond
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, fenceAt("127.0.0.1:19999", "1", time.Now().Add(-time.Hour).Unix(), false))
	renewed := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), false)
	f.beforeApply = func() {
		if f.entries[path].Attributes.Mtime != renewed.Attributes.Mtime {
			f.entries[path] = proto.Clone(renewed).(*filer_pb.Entry)
		}
	}

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		drain(t, b)
	}()
	time.Sleep(200 * time.Millisecond)
	if got := f.entry(path); fenceSealed(got) || got.Attributes.Mtime != renewed.Attributes.Mtime {
		t.Fatalf("the drain sealed over a renewal that landed after its read: %v", got)
	}

	sealed := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), true)
	f.put(path, sealed)
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the drain did not see the holder's seal")
	}
}

// A drain arriving while the broker shuts down still seals the range, after the
// shutdown's last flush, rather than answering as if it had.
func TestDrainDuringShutdownSealsAfterTheLastFlush(t *testing.T) {
	f, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	b.localTopicManager.Shutdown()
	drain(t, b)
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))) {
		t.Fatal("the drain answered without sealing the range")
	}
	txns := withoutRenewals(f.transactions())
	if len(txns) != 3 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") || !fenceSealed(txns[2].Mutations[0].Entry) {
		t.Fatalf("%d transactions, want the fence, the last window, then the seal", len(txns))
	}
}

// A drained partition its leader does not have loaded still gets its fence sealed.
func TestDrainSealsAnUnloadedPartition(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	f.put(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition), fenceAt("127.0.0.1:17777", "1", time.Now().Add(-time.Hour).Unix(), false))
	drain(t, b)
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))) {
		t.Fatal("the drained partition's fence is not sealed")
	}
}
