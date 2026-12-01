package broker

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	jsonpb "google.golang.org/protobuf/encoding/protojson"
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
