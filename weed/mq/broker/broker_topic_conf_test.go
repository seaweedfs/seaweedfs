package broker

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	jsonpb "google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// newBalancer is a fake-filer broker that holds the balancer lease and has
// settled, knowing brokers as live.
func newBalancer(t *testing.T, brokers ...string) (*fencingFiler, *MessageQueueBroker) {
	f, b := newFencingFiler(t)
	lock := cluster.NewLockClient(b.grpcDialOption, b.currentFiler).NewBlockingLongLivedLock(pub_balancer.LockBrokerBalancer, string(b.option.BrokerAddress()), time.Hour)
	if lock == nil {
		t.Fatal("balancer lock not granted")
	}
	t.Cleanup(func() { lock.Stop() })
	b.lockAsBalancer.Store(lock)
	b.settleDeadline(lock.Generation(), time.Now().Add(-balancerSettleTime))
	b.PubBalancer = pub_balancer.NewPubBalancer()
	b.PubBalancer.OnPartitionChange = func(*schema_pb.Topic, []*mq_pb.BrokerPartitionAssignment) {}
	for _, broker := range brokers {
		b.PubBalancer.Brokers.Set(broker, pub_balancer.NewBrokerStats())
	}
	b.topicCache = map[string]*topicCacheEntry{}
	if !b.isLockOwner() || !b.balancerSettled() {
		t.Fatal("not the settled balancer")
	}
	return f, b
}

var topicConfPath = fenceTestTopic.Dir() + "/" + filer.TopicConfFile

func topicConfEntry(conf *mq_pb.ConfigureTopicResponse) *filer_pb.Entry {
	var buf bytes.Buffer
	filer.ProtoToText(&buf, conf)
	return &filer_pb.Entry{
		Name:       filer.TopicConfFile,
		Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0644, FileSize: uint64(buf.Len()), Md5: util.Md5(buf.Bytes())},
		Content:    buf.Bytes(),
	}
}

func (f *fencingFiler) topicConf(t *testing.T) *mq_pb.ConfigureTopicResponse {
	t.Helper()
	entry := f.entry(topicConfPath)
	if entry == nil {
		t.Fatal("no topic.conf")
	}
	conf := &mq_pb.ConfigureTopicResponse{}
	if err := jsonpb.Unmarshal(entry.Content, conf); err != nil {
		t.Fatal(err)
	}
	return conf
}

func pairAt(leader, follower string, epoch int64) *mq_pb.ConfigureTopicResponse {
	return &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leader, FollowerBroker: follower, Epoch: epoch},
	}}
}

func endGenerationRequest(epoch int64) *mq_pb.EndPartitionGenerationRequest {
	return &mq_pb.EndPartitionGenerationRequest{Topic: fenceTestTopic.ToPbTopic(), Partition: fenceTestPartition.ToPbPartition(), Epoch: epoch, Broker: "127.0.0.1:18888"}
}

// A filer that takes the read of topic.conf and never answers must not hold the
// balancer: a report gives up with its context, whether it is waiting on the
// filer or on another report holding topicConfLock, and leaves the lock free.
func TestEndPartitionGenerationGivesUpOnAStalledFiler(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999", "127.0.0.1:20000")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))
	f.mu.Lock()
	f.stalled = true
	f.mu.Unlock()

	end := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := b.EndPartitionGeneration(ctx, endGenerationRequest(1))
			done <- err
		}()
		return done
	}
	waitFor := func(done <-chan error, what string) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatalf("%s never returned", what)
			return nil
		}
	}

	holderCtx, cancelHolder := context.WithCancel(context.Background())
	defer cancelHolder()
	holder := end(holderCtx)
	for deadline := time.Now().Add(10 * time.Second); f.lookups.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the first report never read topic.conf")
		}
	}

	queuedCtx, cancelQueued := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelQueued()
	if err := waitFor(end(queuedCtx), "a report queued behind a stalled one"); err == nil {
		t.Fatal("a queued report succeeded")
	}
	cancelHolder()
	if err := waitFor(holder, "a report stalled on the filer"); err == nil {
		t.Fatal("a report succeeded through a stalled filer")
	}

	f.mu.Lock()
	f.stalled = false
	f.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := waitFor(end(ctx), "a report after the filer recovered"); err != nil {
		t.Fatal(err)
	}
	if epoch := f.topicConf(t).BrokerPartitionAssignments[0].Epoch; epoch != 2 {
		t.Fatalf("epoch %d after the report, want 2", epoch)
	}
}

// A lookup whose caller gives up while another operation holds topicConfLock
// returns then, and does not go on to read the filer once the lock frees.
func TestLookupGivesUpWaitingForTopicConfLock(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))
	f.mu.Lock()
	f.stalled = true
	f.mu.Unlock()

	holderCtx, cancelHolder := context.WithCancel(context.Background())
	defer cancelHolder()
	holder := make(chan struct{})
	go func() {
		defer close(holder)
		b.EndPartitionGeneration(holderCtx, endGenerationRequest(1))
	}()
	for deadline := time.Now().Add(10 * time.Second); f.lookups.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the holder never read topic.conf")
		}
	}

	lookupCtx, cancelLookup := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelLookup()
	looked := make(chan error, 1)
	go func() {
		_, err := b.LookupTopicBrokers(lookupCtx, &mq_pb.LookupTopicBrokersRequest{Topic: fenceTestTopic.ToPbTopic()})
		looked <- err
	}()
	select {
	case err := <-looked:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("lookup returned %v, want DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a lookup kept waiting for topicConfLock after its caller gave up")
	}

	f.mu.Lock()
	f.stalled = false
	f.mu.Unlock()
	cancelHolder()
	<-holder
	time.Sleep(100 * time.Millisecond)
	if n := f.lookups.Load(); n != 1 {
		t.Fatalf("%d topic.conf reads, want only the holder's", n)
	}
}

// writeOnce stores conf as topic.conf just before the next write applies, as a
// successor balancer does between this balancer's read and its save.
func (f *fencingFiler) writeOnce(conf *mq_pb.ConfigureTopicResponse) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeApply = func() {
		f.beforeApply = nil
		f.entries[topicConfPath] = topicConfEntry(conf)
	}
}

// A balancer whose lease ran out mid-report must not save its pair over the one
// a successor saved meanwhile; redone, its report finds the epoch moved on.
func TestEndPartitionGenerationKeepsASuccessorsSave(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999", "127.0.0.1:20000")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))
	f.writeOnce(pairAt("127.0.0.1:30000", "127.0.0.1:30001", 2))

	if _, err := b.EndPartitionGeneration(context.Background(), endGenerationRequest(1)); err != nil {
		t.Fatal(err)
	}
	if got := f.topicConf(t).BrokerPartitionAssignments[0]; got.LeaderBroker != "127.0.0.1:30000" || got.FollowerBroker != "127.0.0.1:30001" || got.Epoch != 2 {
		t.Fatalf("stored %s/%s at epoch %d, want the successor's pair", got.LeaderBroker, got.FollowerBroker, got.Epoch)
	}
}

// Creating a topic another balancer created meanwhile keeps that topic.
func TestConfigureTopicKeepsATopicCreatedMeanwhile(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	f.writeOnce(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1))

	resp, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	stored := f.topicConf(t).BrokerPartitionAssignments
	if len(stored) != 1 || !proto.Equal(stored[0].Partition, fenceTestPartition.ToPbPartition()) {
		t.Fatalf("stored %v, want the topic created meanwhile", stored)
	}
	if len(resp.BrokerPartitionAssignments) != 1 || !proto.Equal(resp.BrokerPartitionAssignments[0], stored[0]) {
		t.Fatalf("answered %v, stored %v", resp.BrokerPartitionAssignments, stored)
	}
}

// A balancer that keeps losing the race gives up with Unavailable for its caller to retry.
func TestTopicConfChangeGivesUpWhileItKeepsChanging(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999", "127.0.0.1:20000")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))
	f.mu.Lock()
	f.beforeApply = func() {
		// another writer touches topic.conf without moving the epoch
		touched := proto.Clone(f.entries[topicConfPath]).(*filer_pb.Entry)
		touched.Attributes.Mtime++
		f.entries[topicConfPath] = touched
	}
	f.mu.Unlock()

	_, err := b.EndPartitionGeneration(context.Background(), endGenerationRequest(1))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v, want Unavailable", err)
	}
	if epoch := f.topicConf(t).BrokerPartitionAssignments[0].Epoch; epoch != 1 {
		t.Fatalf("saved epoch %d over a changed topic.conf", epoch)
	}
	if n := len(f.transactions()); n != topicConfSaveAttempts {
		t.Fatalf("%d saves, want %d", n, topicConfSaveAttempts)
	}
}

// A lookup's repair of a dead leader is redone on what a successor saved
// meanwhile, rather than saved from the stale read.
func TestLookupRepairIsRedoneOnASuccessorsSave(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:40000", "127.0.0.1:19999", 1)))
	f.writeOnce(pairAt("127.0.0.1:40001", "127.0.0.1:19999", 5))

	resp, err := b.LookupTopicBrokers(context.Background(), &mq_pb.LookupTopicBrokersRequest{Topic: fenceTestTopic.ToPbTopic()})
	if err != nil {
		t.Fatal(err)
	}
	got := f.topicConf(t).BrokerPartitionAssignments[0]
	if got.Epoch != 6 || got.LeaderBroker != "127.0.0.1:18888" {
		t.Fatalf("stored %s at epoch %d, want the successor's epoch 5 repaired to 6", got.LeaderBroker, got.Epoch)
	}
	if !proto.Equal(resp.BrokerPartitionAssignments[0], got) {
		t.Fatalf("answered %v, stored %v", resp.BrokerPartitionAssignments[0], got)
	}
}

// A configure that both repairs a dead leader and changes retention saves once,
// rather than having its update refused against its own repair.
func TestConfigureTopicSavesItsRepairWithTheUpdate(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:40000", "127.0.0.1:19999", 1)))
	retention := &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true}

	if _, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1, Retention: retention}); err != nil {
		t.Fatal(err)
	}
	if txns := f.transactions(); len(txns) != 1 {
		t.Fatalf("%d saves, want the repair and the retention in one", len(txns))
	}
	stored := f.topicConf(t)
	if got := stored.BrokerPartitionAssignments[0]; got.LeaderBroker != "127.0.0.1:18888" || got.Epoch != 2 || !proto.Equal(stored.Retention, retention) {
		t.Fatalf("stored %s at epoch %d retention %v", got.LeaderBroker, got.Epoch, stored.Retention)
	}
}

// A generation whose end never reached a balancer is reported by the next
// broker asked to lead it, so the partition gets a new pair instead of every
// setup refusing the fence: a broker that seals a generation while stopping
// can go before its report lands, and a follower can stop mid-takeover.
func TestAnEndedGenerationIsReportedByItsNextLeader(t *testing.T) {
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	for name, end := range map[string]func(held *filer_pb.Entry){
		"sealed by its leader": func(held *filer_pb.Entry) {
			held.Extended[mq.ExtendedAttrFenceSealed] = []byte("true")
		},
		"taken over by a follower that stopped": func(held *filer_pb.Entry) {
			held.Extended[mq.ExtendedAttrFenceWriter] = []byte("127.0.0.1:19999")
			held.Attributes.Mtime = time.Now().Add(-2 * fenceSealWait).Unix()
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, b := newBalancer(t, "127.0.0.1:17777", "127.0.0.1:19999", "127.0.0.1:20000")
			f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:17777", "127.0.0.1:19999", 1)))
			if _, err := b.writePartitionFence(context.Background(), fencePath, &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}, 1, false); err != nil {
				t.Fatal(err)
			}
			held := proto.Clone(f.entry(fencePath)).(*filer_pb.Entry)
			end(held)
			f.put(fencePath, held)

			if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1); !errors.Is(err, errFenceLost) {
				t.Fatalf("took the fence of an ended generation: %v", err)
			}
			deadline := time.Now().Add(10 * time.Second)
			for f.topicConf(t).BrokerPartitionAssignments[0].Epoch == 1 {
				if time.Now().After(deadline) {
					t.Fatal("the ended generation was never reported")
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

// A report still retrying for an earlier generation of the same range, which a
// repartition replaced, does not hold back the report of the current one.
func TestAnEndedGenerationIsReportedBesideAnEarlierOneOfItsRange(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:17777", "127.0.0.1:19999", "127.0.0.1:20000")
	ctx, cancel := context.WithCancel(context.Background())
	b.ctx = ctx
	t.Cleanup(func() {
		cancel()
		for drained := false; !drained; time.Sleep(20 * time.Millisecond) {
			drained = true
			b.generationReports.Range(func(any, any) bool { drained = false; return false })
		}
	})
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:17777", "127.0.0.1:19999", 1)))
	earlier := fenceTestPartition
	earlier.UnixTimeNs--
	b.reportGenerationEndedOnce(fenceTestTopic, earlier, 1)
	b.reportGenerationEndedOnce(fenceTestTopic, fenceTestPartition, 1)

	deadline := time.Now().Add(10 * time.Second)
	for f.topicConf(t).BrokerPartitionAssignments[0].Epoch == 1 {
		if time.Now().After(deadline) {
			t.Fatal("the current generation's report was held back by the earlier one")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
