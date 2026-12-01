package broker

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

// startBroker serves a broker on its own port, storing through filer, behind serve
// when it is set.
func startBroker(t *testing.T, filer pb.ServerAddress, serve func(*MessageQueueBroker) mq_pb.SeaweedMessagingServer) (*MessageQueueBroker, string) {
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
	var srv mq_pb.SeaweedMessagingServer = b
	if serve != nil {
		srv = serve(b)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, srv)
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
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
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
	balancer.deliverPendingGenerations(context.Background())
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
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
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

// refusingLeader refuses its first assignments, as a leader that is briefly unreachable does.
type refusingLeader struct {
	*MessageQueueBroker
	refusals atomic.Int32
}

func (r *refusingLeader) AssignTopicPartitions(ctx context.Context, req *mq_pb.AssignTopicPartitionsRequest) (*mq_pb.AssignTopicPartitionsResponse, error) {
	if r.refusals.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "refused")
	}
	return r.MessageQueueBroker.AssignTopicPartitions(ctx, req)
}

// A saved generation its leader refuses is handed to it again until it takes it,
// and the join that caused it is not done until then, while the leader keeps
// serving the old generation without a follower.
func TestRefusedGenerationIsResent(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	refusing := &refusingLeader{}
	refusing.refusals.Store(3)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, func(b *MessageQueueBroker) mq_pb.SeaweedMessagingServer {
		refusing.MessageQueueBroker = b
		return refusing
	})
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	assignment := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment}}); err != nil {
		t.Fatal(err)
	}
	// loaded for a publisher whose stream keeps it
	if _, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
	}); err != nil {
		t.Fatal(err)
	}
	old := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	for range 2 {
		if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}

	defer func(interval time.Duration) { assignmentRepairInterval = interval }(assignmentRepairInterval)
	assignmentRepairInterval = 10 * time.Millisecond
	balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.PubBalancer.AddBroker(followerAddr)
	joins := balancer.PubBalancer.Joins()
	ctx := context.Background()
	repaired := balancer.repairAssignmentsAfterJoins(ctx, 0)
	if repaired == joins {
		t.Fatal("the join was done while its leader refused the new generation")
	}
	for deadline := time.Now().Add(10 * time.Second); repaired != joins; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the new generation was never handed over; %d refusals left", refusing.refusals.Load())
		}
		repaired = balancer.repairAssignmentsAfterJoins(ctx, repaired)
	}
	if left := refusing.refusals.Load(); left >= 0 {
		t.Fatalf("done with %d refusals left", left)
	}

	current := waitForGeneration(t, leader, 2, followerAddr)
	if ranges := storedRanges(f, topic.PartitionDir(fenceTestTopic, fenceTestPartition)); fmt.Sprint(ranges) != "[0-1]" {
		t.Fatalf("stored ranges %v before the reload, want the old copy's 0-1", ranges)
	}
	offset, err := current.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if err := current.Replica.WaitAcked(offset); err != nil {
		t.Fatal(err)
	}
	if n := balancer.pendingGenerations.count(); n != 0 {
		t.Fatalf("%d generations still pending", n)
	}
}

// A pending generation that topic.conf has moved past is dropped, not handed over.
func TestSupersededGenerationIsDropped(t *testing.T) {
	_, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 3},
	}}); err != nil {
		t.Fatal(err)
	}
	balancer.pendingGenerations.add(fenceTestTopic, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 2})

	balancer.deliverPendingGenerations(context.Background())
	if n := balancer.pendingGenerations.count(); n != 0 {
		t.Fatalf("%d generations still pending", n)
	}
	if p := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition); p != nil {
		t.Fatalf("leader loaded a superseded generation at epoch %d", p.Fence.Epoch)
	}
}

// stalledLeader never answers an assignment, as a hung broker does.
type stalledLeader struct {
	*MessageQueueBroker
}

func (stalledLeader) AssignTopicPartitions(ctx context.Context, _ *mq_pb.AssignTopicPartitionsRequest) (*mq_pb.AssignTopicPartitionsResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A leader that stops answering delays only its own generations: one pass still
// hands a healthy leader its generation and returns within its deadline.
func TestStalledLeaderDelaysOnlyItsOwnGenerations(t *testing.T) {
	_, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	healthy, healthyAddr := startBroker(t, balancer.currentFiler, nil)
	_, stalledAddr := startBroker(t, balancer.currentFiler, func(b *MessageQueueBroker) mq_pb.SeaweedMessagingServer {
		return stalledLeader{b}
	})
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	// more due topics than senders, which must not crowd out the healthy leader
	var stalledTopics []topic.Topic
	for i := range 4 * generationSenders {
		stalledTopics = append(stalledTopics, topic.NewTopic("test", fmt.Sprintf("s%d", i)))
	}
	for _, st := range stalledTopics {
		stalled := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: stalledAddr, Epoch: 2}
		if err := balancer.fca.SaveTopicConfToFiler(st, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{stalled}}); err != nil {
			t.Fatal(err)
		}
		balancer.pendingGenerations.add(st, stalled)
	}
	assignment := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: healthyAddr, FollowerBroker: followerAddr, Epoch: 2}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment}}); err != nil {
		t.Fatal(err)
	}
	balancer.pendingGenerations.add(fenceTestTopic, assignment)

	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = time.Second
	started := time.Now()
	balancer.deliverPendingGenerations(context.Background())
	if took := time.Since(started); took > 3*time.Second {
		t.Fatalf("one pass took %v", took)
	}
	healthy.accessLock.Lock()
	p := healthy.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	healthy.accessLock.Unlock()
	if p == nil || p.Fence.Epoch != 2 || p.Follower != followerAddr {
		t.Fatalf("healthy leader serves %+v after one pass", p)
	}
	if n := balancer.pendingGenerations.count(); n != len(stalledTopics) {
		t.Fatalf("%d generations pending, want the stalled leader's %d", n, len(stalledTopics))
	}
}

// Generations still waiting for a sender when the pass runs out were never sent, so
// they stay pending.
func TestUnsentGenerationsStayPending(t *testing.T) {
	_, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leaders := generationSenders + 1
	for i := range leaders {
		_, stalledAddr := startBroker(t, balancer.currentFiler, func(b *MessageQueueBroker) mq_pb.SeaweedMessagingServer {
			return stalledLeader{b}
		})
		st := topic.NewTopic("test", fmt.Sprintf("s%d", i))
		stalled := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: stalledAddr, Epoch: 2}
		if err := balancer.fca.SaveTopicConfToFiler(st, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{stalled}}); err != nil {
			t.Fatal(err)
		}
		balancer.pendingGenerations.add(st, stalled)
	}

	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 500 * time.Millisecond
	balancer.deliverPendingGenerations(context.Background())
	if n := balancer.pendingGenerations.count(); n != leaders {
		t.Fatalf("%d generations pending after a pass that delivered none, want %d", n, leaders)
	}
}

// A topic repartitioned back to the same range gets a new partition whose epochs
// start over; a pending generation of the old partition must not hide it.
func TestRecreatedPartitionGenerationIsQueued(t *testing.T) {
	_, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	oldPartition := fenceTestPartition.ToPbPartition()
	balancer.pendingGenerations.add(fenceTestTopic, &mq_pb.BrokerPartitionAssignment{Partition: oldPartition, LeaderBroker: "127.0.0.1:1", Epoch: 5})

	recreated := topic.Partition{RingSize: fenceTestPartition.RingSize, RangeStart: fenceTestPartition.RangeStart, RangeStop: fenceTestPartition.RangeStop, UnixTimeNs: 2}
	assignment := &mq_pb.BrokerPartitionAssignment{Partition: recreated.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 2}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment}}); err != nil {
		t.Fatal(err)
	}
	balancer.pendingGenerations.add(fenceTestTopic, assignment)

	balancer.deliverPendingGenerations(context.Background())
	p := leader.localTopicManager.GetLocalPartition(fenceTestTopic, recreated)
	if p == nil || p.Partition.UnixTimeNs != 2 || p.Fence.Epoch != 2 {
		t.Fatalf("leader serves %+v, want the recreated partition at epoch 2", p)
	}
	if n := balancer.pendingGenerations.count(); n != 0 {
		t.Fatalf("%d generations still pending", n)
	}
}

// A balancer that saved a generation and stopped before handing it over leaves it to
// the next balancer, which hands the leader every generation it serves once: the
// stale copy reloads, and a copy already on its generation is left alone.
func TestNewBalancerHandsOverAnUndeliveredGeneration(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	current := topic.NewTopic("test", "current")
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	for _, tp := range []topic.Topic{fenceTestTopic, current} {
		f.put(tp.Dir(), &filer_pb.Entry{Name: tp.Name, IsDirectory: true})
	}
	load := func(tp topic.Topic, assignment *mq_pb.BrokerPartitionAssignment) *topic.LocalPartition {
		t.Helper()
		if _, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      tp.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
		}); err != nil {
			t.Fatal(err)
		}
		return leader.localTopicManager.GetLocalPartition(tp, fenceTestPartition)
	}
	// the earlier balancer saved epoch 2 with a follower, but the leader still serves epoch 1
	load(fenceTestTopic, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1})
	saved := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, FollowerBroker: followerAddr, Epoch: 2}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{saved}}); err != nil {
		t.Fatal(err)
	}
	// and the leader already serves this one's saved generation
	held := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, FollowerBroker: followerAddr, Epoch: 3}
	heldCopy := load(current, held)
	if err := balancer.fca.SaveTopicConfToFiler(current, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{held}}); err != nil {
		t.Fatal(err)
	}

	balancer.PubBalancer.OnBrokerStatsUpdated(leaderAddr, balancer.PubBalancer.AddBroker(leaderAddr), leader.localTopicManager.CollectStats(0))
	balancer.PubBalancer.AddBroker(followerAddr)
	joins := balancer.PubBalancer.Joins()
	defer func(interval time.Duration) { assignmentRepairInterval = interval }(assignmentRepairInterval)
	assignmentRepairInterval = 10 * time.Millisecond
	var repaired int64
	for deadline := time.Now().Add(10 * time.Second); repaired != joins; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("join never repaired; %d generations pending", balancer.pendingGenerations.count())
		}
		repaired = balancer.repairAssignmentsAfterJoins(context.Background(), repaired)
	}

	waitForGeneration(t, leader, 2, followerAddr)
	if got := leader.localTopicManager.GetLocalPartition(current, fenceTestPartition); got != heldCopy {
		t.Fatal("a copy already on its generation was reloaded")
	}
}

// A leader that connects to the new balancer before its first stats arrive still
// gets its undelivered generation once they do.
func TestLateStatsStillHandOverAnUndeliveredGeneration(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if _, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	saved := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, FollowerBroker: followerAddr, Epoch: 2}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{saved}}); err != nil {
		t.Fatal(err)
	}

	leaderStats := balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.PubBalancer.OnBrokerStatsUpdated(followerAddr, balancer.PubBalancer.AddBroker(followerAddr), &mq_pb.BrokerStats{})
	ctx := context.Background()
	repaired := balancer.repairAssignmentsAfterJoins(ctx, 0)
	if p := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition); p.Fence.Epoch != 1 {
		t.Fatalf("leader moved to epoch %d before its stats arrived", p.Fence.Epoch)
	}

	balancer.PubBalancer.OnBrokerStatsUpdated(leaderAddr, leaderStats, leader.localTopicManager.CollectStats(0))
	balancer.repairAssignmentsAfterJoins(ctx, repaired)
	waitForGeneration(t, leader, 2, followerAddr)
}

// A leader that disconnects while the balancer scans what it reported, then
// reconnects and reports again, still gets its undelivered generation.
func TestLeaderReconnectingDuringTheScanGetsItsGeneration(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if _, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	saved := &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, FollowerBroker: followerAddr, Epoch: 2}
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{saved}}); err != nil {
		t.Fatal(err)
	}
	leaderStats := balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.PubBalancer.OnBrokerStatsUpdated(leaderAddr, leaderStats, leader.localTopicManager.CollectStats(0))
	balancer.PubBalancer.OnBrokerStatsUpdated(followerAddr, balancer.PubBalancer.AddBroker(followerAddr), &mq_pb.BrokerStats{})

	ctx := context.Background()
	reported := balancer.PubBalancer.ReportedBrokers()
	balancer.PubBalancer.RemoveBroker(leaderAddr, leaderStats)
	if err := balancer.requeueReportedBrokers(ctx, balancer.balancerLease(), reported); err != nil {
		t.Fatal(err)
	}
	balancer.PubBalancer.OnBrokerStatsUpdated(leaderAddr, balancer.PubBalancer.AddBroker(leaderAddr), leader.localTopicManager.CollectStats(0))
	balancer.repairAssignmentsAfterJoins(ctx, 0)
	waitForGeneration(t, leader, 2, followerAddr)
}

// Handing a partition to a leader that is not connected to the balancer does not
// make it look live, which would let assignments pick a broker the balancer cannot see.
func TestAssigningToAnUnconnectedLeaderKeepsItOutOfTheLiveSet(t *testing.T) {
	_, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	_, leaderAddr := startBroker(t, balancer.currentFiler, nil)

	balancer.assignTopicPartitionsToBrokers(context.Background(), fenceTestTopic.ToPbTopic(), []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1},
	}, true)
	if balancer.PubBalancer.Brokers.Has(leaderAddr) {
		t.Fatal("an assignment registered a broker that never connected")
	}

	stats := balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.assignTopicPartitionsToBrokers(context.Background(), fenceTestTopic.ToPbTopic(), []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1},
	}, true)
	if !stats.HoldsPartition(fenceTestTopic, fenceTestPartition) {
		t.Fatal("a connected leader's assignment was not recorded")
	}
}

// A broker that reconnects while its old stream is still ending is a new
// connection to the handoff scan, which scans it again.
func TestReconnectIsScannedAsANewConnection(t *testing.T) {
	balancer := newUnelectedBroker()
	old := balancer.PubBalancer.AddBroker("10.0.0.1:17777")
	balancer.PubBalancer.OnBrokerStatsUpdated("10.0.0.1:17777", old, &mq_pb.BrokerStats{})
	scanned := balancer.pendingGenerations.unscanned(1, balancer.PubBalancer.ReportedBrokers())
	balancer.pendingGenerations.scanned(1, scanned)

	current := balancer.PubBalancer.AddBroker("10.0.0.1:17777")
	balancer.PubBalancer.RemoveBroker("10.0.0.1:17777", old)
	balancer.PubBalancer.OnBrokerStatsUpdated("10.0.0.1:17777", current, &mq_pb.BrokerStats{})
	if unscanned := balancer.pendingGenerations.unscanned(1, balancer.PubBalancer.ReportedBrokers()); unscanned["10.0.0.1:17777"] != current {
		t.Fatalf("handoff scan would scan %v after the reconnect, want the new connection", unscanned)
	}
}

// A sweep that could not list the topics has not repaired them, so the join stays
// pending until a sweep lists them all.
func TestJoinStaysPendingWhenTopicsCannotBeListed(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	_, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	followerAddr, _ := startFollower(t, &MessageQueueBroker{})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := balancer.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	balancer.PubBalancer.AddBroker(leaderAddr)
	balancer.PubBalancer.AddBroker(followerAddr)
	joins := balancer.PubBalancer.Joins()

	f.mu.Lock()
	f.failLists = 1
	f.mu.Unlock()
	ctx := context.Background()
	if repaired := balancer.repairAssignmentsAfterJoins(ctx, 0); repaired == joins {
		t.Fatal("the join was done by a sweep that could not list the topics")
	}

	if repaired := balancer.repairAssignmentsAfterJoins(ctx, 0); repaired != joins {
		t.Fatalf("join still pending after a sweep that listed every topic")
	}
	conf, err := balancer.fca.ReadTopicConfFromFiler(fenceTestTopic)
	if err != nil {
		t.Fatal(err)
	}
	if got := conf.BrokerPartitionAssignments[0]; got.FollowerBroker != followerAddr || got.Epoch != 2 {
		t.Fatalf("stored assignment %v, want follower %s at epoch 2", got, followerAddr)
	}
}

// Namespaces and topics past the first page of a listing are swept too.
func TestStoredTopicsAreListedPastOnePage(t *testing.T) {
	f, balancer := newFencingFiler(t)
	const page = 1000
	for i := range page + 1 {
		name := fmt.Sprintf("n%04d", i)
		f.put("/topics/"+name, &filer_pb.Entry{Name: name, IsDirectory: true})
	}
	f.put("/topics/zz", &filer_pb.Entry{Name: "zz", IsDirectory: true})
	for i := range page + 1 {
		st := topic.NewTopic("zz", fmt.Sprintf("t%04d", i))
		f.put(st.Dir(), &filer_pb.Entry{Name: st.Name, IsDirectory: true})
		f.put(st.Dir()+"/topic.conf", &filer_pb.Entry{Name: "topic.conf", Attributes: &filer_pb.FuseAttributes{}})
	}

	topics, err := balancer.listStoredTopics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != page+1 {
		t.Fatalf("listed %d topics, want %d", len(topics), page+1)
	}
}

// The handoff scan forgets a connection once it has ended, so a long-running
// balancer does not keep one record per reconnect.
func TestEndedConnectionsAreForgottenByTheScan(t *testing.T) {
	balancer := newUnelectedBroker()
	scan := func() {
		balancer.pendingGenerations.scanned(1, balancer.pendingGenerations.unscanned(1, balancer.PubBalancer.ReportedBrokers()))
	}
	old := balancer.PubBalancer.AddBroker("10.0.0.1:17777")
	balancer.PubBalancer.OnBrokerStatsUpdated("10.0.0.1:17777", old, &mq_pb.BrokerStats{})
	scan()

	current := balancer.PubBalancer.AddBroker("10.0.0.1:17777")
	balancer.PubBalancer.RemoveBroker("10.0.0.1:17777", old)
	balancer.PubBalancer.OnBrokerStatsUpdated("10.0.0.1:17777", current, &mq_pb.BrokerStats{})
	scan()

	balancer.pendingGenerations.Lock()
	defer balancer.pendingGenerations.Unlock()
	if balancer.pendingGenerations.scannedBrokers[old] {
		t.Error("still remembers the ended connection")
	}
	if !balancer.pendingGenerations.scannedBrokers[current] || len(balancer.pendingGenerations.scannedBrokers) != 1 {
		t.Errorf("remembers %d connections, want only the current one", len(balancer.pendingGenerations.scannedBrokers))
	}
}
