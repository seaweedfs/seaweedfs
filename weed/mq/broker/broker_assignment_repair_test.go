package broker

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// DistributedLock grants every request, so the broker asking is the balancer.
func (f *fencingFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner, Generation: 1}, nil
}

func (f *fencingFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.put(string(util.NewFullPath(req.Directory, req.Entry.Name)), proto.Clone(req.Entry).(*filer_pb.Entry))
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *fencingFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.put(string(util.NewFullPath(req.Directory, req.Entry.Name)), proto.Clone(req.Entry).(*filer_pb.Entry))
	return &filer_pb.UpdateEntryResponse{}, nil
}

// electBalancer makes b the settled balancer, holding the lock its fencing filer grants.
func electBalancer(t *testing.T, b *MessageQueueBroker) {
	t.Helper()
	b.PubBalancer = pub_balancer.NewPubBalancer()
	if b.localTopicManager == nil {
		b.localTopicManager = topic.NewLocalTopicManager()
	}
	b.topicCache = map[string]*topicCacheEntry{}
	b.topicCacheTTL = time.Minute
	lock := cluster.NewLockClient(b.grpcDialOption, b.currentFiler).StartLongLivedLock(pub_balancer.LockBrokerBalancer, string(b.option.BrokerAddress()), func(string) {}, 0)
	t.Cleanup(func() { lock.Stop() })
	b.lockAsBalancer.Store(lock)
	b.balancerSettle.generation, b.balancerSettle.since = 1, time.Now().Add(-time.Hour)
	for deadline := time.Now().Add(10 * time.Second); !b.isLockOwner(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never took the balancer lock")
		}
	}
}

// startBroker serves a broker on its own port, storing through filer.
func startBroker(t *testing.T, filer pb.ServerAddress) (*MessageQueueBroker, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port},
		grpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:      filer,
		ctx:               ctx,
		cancel:            cancel,
		flushCtx:          ctx,
		localTopicManager: topic.NewLocalTopicManager(),
		topicCache:        map[string]*topicCacheEntry{},
	}
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, b)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	t.Cleanup(cancel)
	t.Cleanup(b.localTopicManager.Shutdown)
	return b, string(b.option.BrokerAddress())
}

// waitForGeneration waits until b leads the test partition at epoch, replicating to follower.
func waitForGeneration(t *testing.T, b *MessageQueueBroker, epoch int64, follower string) *topic.LocalPartition {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		b.accessLock.Lock()
		p := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
		b.accessLock.Unlock()
		if p != nil && p.Fence.Epoch == epoch && p.Follower == follower && p.Replica != nil {
			return p
		}
		if time.Now().After(deadline) {
			t.Fatalf("leader never served epoch %d replicating to %s; serving %+v", epoch, follower, p)
		}
	}
}

// A leader-only partition that the balancer gives a follower is reloaded by its
// leader at the new epoch, replicating to the follower, once what the old copy
// acked is stored.
func TestRepairedAssignmentReachesTheLeader(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})

	assignment := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment}}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
	}); err != nil {
		t.Fatal(err)
	}
	old := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	for range 3 {
		if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}

	balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.PubBalancer.AddBroker(followerAddr)
	balancer.topicConfLock.Lock()
	conf, err := balancer.fca.ReadTopicConfFromFiler(fenceTestTopic)
	if err == nil {
		err = balancer.ensureTopicActiveAssignments(fenceTestTopic, conf)
	}
	balancer.topicConfLock.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	stored, err := balancer.fca.ReadTopicConfFromFiler(fenceTestTopic)
	if err != nil {
		t.Fatal(err)
	}
	if got := stored.BrokerPartitionAssignments[0]; got.FollowerBroker != followerAddr || got.Epoch != 2 {
		t.Fatalf("stored assignment %v, want follower %s at epoch 2", got, followerAddr)
	}

	current := waitForGeneration(t, leader, 2, followerAddr)
	if ranges := storedRanges(f, topic.PartitionDir(fenceTestTopic, fenceTestPartition)); fmt.Sprint(ranges) != "[0-2]" {
		t.Fatalf("stored ranges %v before the reload, want the old copy's 0-2", ranges)
	}
	offset, err := current.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if offset != 3 {
		t.Fatalf("new generation published at offset %d, want 3", offset)
	}
	if err := current.Replica.WaitAcked(offset); err != nil {
		t.Fatal(err)
	}
}

// Once another broker joins, the balancer gives a partition placed while its leader
// was alone a follower, without waiting for a lookup, and the leader replicates to
// it. A broker reconnecting changes nothing more.
func TestJoiningBrokerBecomesAFollower(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	// its own accessor, as the balancer's tracks filer health unsynchronized
	reader := &filer_client.FilerClientAccessor{
		GetGrpcDialOption: balancer.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{balancer.currentFiler} },
	}
	storedAssignment := func() *mq_pb.BrokerPartitionAssignment {
		t.Helper()
		conf, err := reader.ReadTopicConfFromFiler(fenceTestTopic)
		if err != nil {
			t.Fatal(err)
		}
		return conf.BrokerPartitionAssignments[0]
	}

	defer func(interval time.Duration) { assignmentRepairInterval = interval }(assignmentRepairInterval)
	assignmentRepairInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	balancer.ctx = ctx
	done := make(chan struct{})
	go func() {
		defer close(done)
		balancer.loopRepairAssignments()
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	balancer.PubBalancer.AddBroker(leaderAddr)
	time.Sleep(200 * time.Millisecond)
	if got := storedAssignment(); got.FollowerBroker != "" || got.Epoch != 1 {
		t.Fatalf("a lone leader's assignment became %v", got)
	}
	balancer.topicCacheMu.Lock()
	balancer.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{storedAssignment()}}, expiresAt: time.Now().Add(time.Hour)}
	balancer.topicCacheMu.Unlock()

	balancer.PubBalancer.AddBroker(followerAddr)
	p := waitForGeneration(t, leader, 2, followerAddr)
	if got := storedAssignment(); got.FollowerBroker != followerAddr || got.Epoch != 2 {
		t.Fatalf("stored assignment %v, want follower %s at epoch 2", got, followerAddr)
	}
	balancer.topicCacheMu.RLock()
	cached := balancer.topicCache[fenceTestTopic.String()]
	balancer.topicCacheMu.RUnlock()
	if cached != nil {
		t.Fatalf("balancer still answers lookups with %v after the repair", cached.conf)
	}

	balancer.PubBalancer.AddBroker(followerAddr)
	time.Sleep(200 * time.Millisecond)
	if got := storedAssignment(); got.Epoch != 2 {
		t.Fatalf("a reconnect moved the assignment to %v", got)
	}
	if current := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition); current != p {
		t.Fatal("a reconnect reloaded the partition")
	}
}
