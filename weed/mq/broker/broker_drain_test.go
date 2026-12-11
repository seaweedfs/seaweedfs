package broker

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func drain(t *testing.T, b *MessageQueueBroker) {
	t.Helper()
	if err := drainPartition(b); err != nil {
		t.Fatal(err)
	}
}

// drainPartition drains the test partition, for a caller off the test goroutine.
func drainPartition(b *MessageQueueBroker) error {
	_, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1}},
		IsDraining:                 true,
	})
	return err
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

	drained := make(chan error, 1)
	go func() { drained <- drainPartition(b) }()
	time.Sleep(200 * time.Millisecond)
	if got := f.entry(path); fenceSealed(got) || string(got.Extended[mq.ExtendedAttrFenceWriter]) != "127.0.0.1:19999" {
		t.Fatal("the drain took the fence from the follower storing under it")
	}
	select {
	case err := <-drained:
		t.Fatalf("the drain answered before the range was sealed: %v", err)
	default:
	}

	// the follower stores its last window and seals the fence itself
	sealed := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), true)
	f.put(path, sealed)
	select {
	case err := <-drained:
		if err != nil {
			t.Fatal(err)
		}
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

	drained := make(chan error, 1)
	go func() { drained <- drainPartition(b) }()
	time.Sleep(200 * time.Millisecond)
	if got := f.entry(path); fenceSealed(got) || got.Attributes.Mtime != renewed.Attributes.Mtime {
		t.Fatalf("the drain sealed over a renewal that landed after its read: %v", got)
	}

	sealed := fenceAt("127.0.0.1:19999", "1", time.Now().Unix(), true)
	f.put(path, sealed)
	select {
	case err := <-drained:
		if err != nil {
			t.Fatal(err)
		}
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

// A repartition's drain waits for the old ranges' last flush, which can be
// slow; meanwhile topic.conf reads go on, and the new ranges are assigned.
func TestSlowDrainHoldsNeitherTopicConfNorTheNewRanges(t *testing.T) {
	f, seed := newFencingFiler(t)
	b, _ := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, b)
	b.PubBalancer.OnPartitionChange = func(*schema_pb.Topic, []*mq_pb.BrokerPartitionAssignment) {}
	leader, leaderAddress := startBroker(t, seed.currentFiler, nil)
	b.PubBalancer.Brokers.Set(leaderAddress, pub_balancer.NewBrokerStats())
	ctx := context.Background()
	if _, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	old := topic.FromPbPartition(f.topicConf(t).BrokerPartitionAssignments[0].Partition)
	leader.accessLock.Lock()
	local := leader.localTopicManager.GetLocalPartition(fenceTestTopic, old)
	leader.accessLock.Unlock()
	if _, err := local.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}

	// the old range's last flush stalls
	gate := make(chan struct{})
	f.mu.Lock()
	f.uploadGate = gate
	f.mu.Unlock()
	configured := make(chan error, 1)
	go func() {
		_, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 2})
		configured <- err
	}()
	for deadline := time.Now().Add(10 * time.Second); f.uploads.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			close(gate)
			t.Fatal("the drain never started the old range's last flush")
		}
	}

	b.invalidateTopicCache(fenceTestTopic)
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	conf, err := b.getTopicConfFromCache(readCtx, fenceTestTopic)
	cancel()
	if err != nil || len(conf.BrokerPartitionAssignments) != 2 {
		close(gate)
		t.Fatalf("topic.conf read during the drain: %v, %v", conf, err)
	}
	for _, assignment := range conf.BrokerPartitionAssignments {
		leader.accessLock.Lock()
		p := leader.localTopicManager.GetLocalPartition(fenceTestTopic, topic.FromPbPartition(assignment.Partition))
		leader.accessLock.Unlock()
		if p == nil {
			close(gate)
			t.Fatalf("new range %v not assigned while the drain waits", assignment.Partition)
		}
	}

	close(gate)
	if err := <-configured; err != nil {
		t.Fatal(err)
	}
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, old))) {
		t.Fatal("the old range is not sealed after its drain")
	}
}

// A balancer that stopped between saving a repartition's topic.conf and
// draining the old ranges leaves them unsealed; a later balancer finds them,
// has their holder drain them, and they become readable with every record.
func TestBalancerFinishesADrainItsPredecessorMissed(t *testing.T) {
	f, seed := newFencingFiler(t)
	f.keepUploads = true
	first, _ := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, first)
	first.PubBalancer.OnPartitionChange = func(*schema_pb.Topic, []*mq_pb.BrokerPartitionAssignment) {}
	leader, leaderAddress := startBroker(t, seed.currentFiler, nil)
	first.PubBalancer.Brokers.Set(leaderAddress, pub_balancer.NewBrokerStats())
	ctx := context.Background()
	if _, err := first.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	old := topic.FromPbPartition(f.topicConf(t).BrokerPartitionAssignments[0].Partition)
	leader.accessLock.Lock()
	local := leader.localTopicManager.GetLocalPartition(fenceTestTopic, old)
	leader.accessLock.Unlock()
	for i := 0; i < 5; i++ {
		if _, err := local.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte(fmt.Sprint(i)), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}

	// the repartition's topic.conf is saved, and its balancer stops before the drain
	replaced := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, time.Now().Add(time.Hour).UnixNano()), leaderAddress)}
	f.put(topicConfPath, topicConfEntry(replaced))
	if fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, old))) {
		t.Fatal("sealed without a drain")
	}

	next, _ := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, next)
	next.PubBalancer.Brokers.Set(leaderAddress, pub_balancer.NewBrokerStats())
	next.sealOrphanedPartitions(ctx)

	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, old))) {
		t.Fatal("the old range is still unsealed")
	}
	retired, err := next.listRetiredPartitions(ctx, fenceTestTopic, replaced)
	if err != nil || len(retired) != 1 || retired[0].HighWaterMark != 5 {
		t.Fatalf("retired %v, %v; want the old range with 5 records", retired, err)
	}
	resp, err := next.FetchMessage(ctx, &mq_pb.FetchMessageRequest{Topic: fenceTestTopic.ToPbTopic(), Partition: retired[0].Partition, MaxMessages: 10})
	if err != nil || resp.Error != "" || len(resp.Messages) != 5 {
		t.Fatalf("read of the old range: %v %q, %d messages", err, resp.GetError(), len(resp.GetMessages()))
	}
	for i, m := range resp.Messages {
		if string(m.Value) != fmt.Sprint(i) {
			t.Fatalf("record %d is %s", i, m.Value)
		}
	}
}

// A broker that finds itself the balancer finishes its predecessor's drains
// right away, without waiting for the retention pass.
func TestNewBalancerFinishesDrainsOnElection(t *testing.T) {
	f, seed := newFencingFiler(t)
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	f.put(topicConfPath, topicConfEntry(conf))
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, fenceAt("127.0.0.1:1", "1", time.Now().Add(-time.Hour).Unix(), false))

	b, address := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, b)
	elected := make(chan string, 1)
	go b.KeepConnectedToBrokerBalancer(elected)
	elected <- address
	for deadline := time.Now().Add(10 * time.Second); !fenceSealed(f.entry(path)); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the new balancer left its predecessor's drain unfinished")
		}
	}
}

// A balancer whose cached topic.conf is older than the stored one does not
// take the ranges topic.conf now names for orphans.
func TestOrphanPassReadsTopicConfAsStored(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	b.PubBalancer = pub_balancer.NewPubBalancer()
	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 300 * time.Millisecond
	current := generation(1, 3*time.Second.Nanoseconds())
	f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(current, "127.0.0.1:17777")}))
	cached := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(1, time.Second.Nanoseconds()), "127.0.0.1:17777")}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: cached, expiresAt: time.Now().Add(time.Hour)}
	// a quiet current range: its fence not renewed for a while
	path := topic.PartitionFencePath(fenceTestTopic, current[0])
	f.put(path, fenceAt("127.0.0.1:1", "1", time.Now().Add(-time.Hour).Unix(), false))

	b.sealOrphanedPartitions(context.Background())
	if fenceSealed(f.entry(path)) {
		t.Fatal("sealed a range topic.conf assigns, read from a stale cache")
	}
}

// A repartition saving while the pass looks at the topic waits for it, so its
// new ranges are not taken for orphans of the topic.conf the pass read.
func TestOrphanPassAndRepartitionDoNotInterleave(t *testing.T) {
	f, seed := newFencingFiler(t)
	b, address := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, b)
	b.PubBalancer.OnPartitionChange = func(*schema_pb.Topic, []*mq_pb.BrokerPartitionAssignment) {}
	b.PubBalancer.Brokers.Set(address, pub_balancer.NewBrokerStats())
	ctx := context.Background()
	if _, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}

	repartitioned := make(chan error, 1)
	var once sync.Once
	f.mu.Lock()
	f.onList = func(dir string) {
		if dir != fenceTestTopic.Dir() {
			return
		}
		once.Do(func() {
			go func() {
				_, err := b.ConfigureTopic(ctx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 2})
				repartitioned <- err
			}()
			time.Sleep(300 * time.Millisecond)
		})
	}
	f.mu.Unlock()
	b.sealOrphanedPartitions(ctx)
	if err := <-repartitioned; err != nil {
		t.Fatal(err)
	}

	for _, assignment := range f.topicConf(t).BrokerPartitionAssignments {
		p := topic.FromPbPartition(assignment.Partition)
		if fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, p))) {
			t.Fatalf("the repartition's new range %v was sealed as an orphan", p)
		}
		b.accessLock.Lock()
		loaded := b.localTopicManager.GetLocalPartition(fenceTestTopic, p)
		b.accessLock.Unlock()
		if loaded == nil {
			t.Fatalf("the repartition's new range %v was unloaded", p)
		}
	}
}

// A topic repartitioned 1 -> 2 -> 1 has its first and its current range on the
// same boundaries; finishing the first one's drain leaves the current one loaded
// and unsealed.
func TestDrainOfAnOldGenerationLeavesTheCurrentOneOnTheSameRange(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	b.PubBalancer = pub_balancer.NewPubBalancer()
	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 300 * time.Millisecond
	first, current := generation(1, time.Second.Nanoseconds())[0], generation(1, 3*time.Second.Nanoseconds())
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(current, "127.0.0.1:17777")}
	f.put(topicConfPath, topicConfEntry(conf))
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(current, ""),
	}); err != nil {
		t.Fatal(err)
	}
	firstFence := topic.PartitionFencePath(fenceTestTopic, first)
	f.put(firstFence, fenceAt("127.0.0.1:17777", "1", time.Now().Add(-time.Hour).Unix(), false))

	b.sealOrphanedPartitions(context.Background())
	if !fenceSealed(f.entry(firstFence)) {
		t.Fatal("the first generation's range is still unsealed")
	}
	if fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, current[0]))) {
		t.Fatal("the current generation's range on the same boundaries was sealed")
	}
	if loaded := b.localTopicManager.GetLocalPartition(fenceTestTopic, current[0]); loaded == nil || !sameGeneration(fenceTestTopic, loaded.Partition, current[0]) {
		t.Fatal("the current generation's range was unloaded")
	}
}

// stalledDrains is a broker that takes a drain and never answers it.
type stalledDrains struct{ *MessageQueueBroker }

func (s stalledDrains) AssignTopicPartitions(ctx context.Context, _ *mq_pb.AssignTopicPartitionsRequest) (*mq_pb.AssignTopicPartitionsResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A holder that takes the drain and never answers leaves the balancer time to
// drain the orphaned range itself.
func TestOrphanPassOutlastsAHolderThatDoesNotAnswer(t *testing.T) {
	f, b := newFencingFiler(t)
	_, holder := startBroker(t, b.currentFiler, func(held *MessageQueueBroker) mq_pb.SeaweedMessagingServer { return stalledDrains{held} })
	b.localTopicManager = topic.NewLocalTopicManager()
	b.PubBalancer = pub_balancer.NewPubBalancer()
	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	// the holder waits out half the pass; the other half must cover the seal on a loaded machine
	generationPassTimeout = 5 * time.Second
	f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(1, 3*time.Second.Nanoseconds()), holder)}))
	orphan := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(orphan, fenceAt(holder, "1", time.Now().Add(-time.Hour).Unix(), false))

	b.sealOrphanedPartitions(context.Background())
	if !fenceSealed(f.entry(orphan)) {
		t.Fatal("the holder's silence used up the time to seal the orphaned range")
	}
}

// An orphaned range whose holder is gone is sealed by the balancer itself, but
// only once nobody has renewed its fence for fenceSealWait.
func TestBalancerSealsAnOrphanedRangeOnlyOnceItsHolderStopped(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	b.PubBalancer = pub_balancer.NewPubBalancer()
	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 300 * time.Millisecond
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	f.put(topicConfPath, topicConfEntry(conf))
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)

	// its holder, which no longer answers, renewed the fence a moment ago
	f.put(path, fenceAt("127.0.0.1:1", "1", time.Now().Unix(), false))
	b.sealOrphanedPartitions(context.Background())
	if fenceSealed(f.entry(path)) {
		t.Fatal("sealed a fence its holder renewed a moment ago")
	}

	f.put(path, fenceAt("127.0.0.1:1", "1", time.Now().Add(-time.Hour).Unix(), false))
	b.sealOrphanedPartitions(context.Background())
	if !fenceSealed(f.entry(path)) {
		t.Fatal("the orphaned range of a holder that stopped is still unsealed")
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

// A drained range stays unloadable from its last flush until its seal lands, so
// a loader still holding the topic.conf that assigned it cannot take its fence
// in between and make the seal fail.
func TestADrainedRangeIsNotReloadedBeforeItsSeal(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	old := generation(1, time.Second.Nanoseconds())
	fencePath := topic.PartitionFencePath(fenceTestTopic, old[0])
	var armed sync.Once
	reloaded := make(chan error, 1)
	f.beforeTxn = func(req *filer_pb.ObjectTransactionRequest) {
		for _, m := range req.Mutations {
			if m.Entry == nil || string(util.NewFullPath(m.Directory, m.Entry.Name)) != fencePath || !fenceSealed(m.Entry) {
				continue
			}
			armed.Do(func() {
				go func() {
					p, err := b.GetOrGenerateLocalPartition(fenceTestTopic, old[0])
					if err == nil && p == nil {
						err = fmt.Errorf("not loaded")
					}
					reloaded <- err
				}()
				// the reload gets this long to take the fence ahead of the seal
				select {
				case err := <-reloaded:
					reloaded <- err
				case <-time.After(300 * time.Millisecond):
				}
			})
		}
	}
	stale := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(old, "127.0.0.1:17777")}
	f.put(topicConfPath, topicConfEntry(stale))
	b.topicCacheMu.Lock()
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: stale, expiresAt: time.Now().Add(time.Hour)}
	b.topicCacheMu.Unlock()
	ctx := context.Background()
	if _, err := b.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, "127.0.0.1:17777"),
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := b.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, "127.0.0.1:17777"), IsDraining: true,
	}); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if !fenceSealed(f.entry(fencePath)) {
		t.Fatal("the drained range is unsealed")
	}
	select {
	case err := <-reloaded:
		if err == nil {
			t.Fatal("the drained range was loaded again")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the reload never ended")
	}
}
