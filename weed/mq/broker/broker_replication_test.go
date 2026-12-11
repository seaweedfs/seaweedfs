package broker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startFollower(t *testing.T, srv mq_pb.SeaweedMessagingServer) (string, *grpc.Server) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, srv)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String(), server
}

func startReplica(t *testing.T, follower string) *topic.Replicator {
	replica, err := topic.StartReplicator(follower, grpc.WithTransportCredentials(insecure.NewCredentials()), &mq_pb.PublishFollowMeRequest_InitMessage{
		Topic:     &schema_pb.Topic{Namespace: "test", Name: "t"},
		Partition: &schema_pb.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1},
		Epoch:     1,
		Leader:    "127.0.0.1:17777",
	})
	if err != nil {
		t.Fatal(err)
	}
	return replica
}

func TestReplicaAcksWhatTheFollowerHolds(t *testing.T) {
	follower, _ := startFollower(t, &MessageQueueBroker{})
	replica := startReplica(t, follower)

	for offset := int64(0); offset < 100; offset++ {
		if err := replica.Send(&filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Offset: offset}); err != nil {
			t.Fatal(err)
		}
	}
	if err := replica.WaitAcked(99); err != nil {
		t.Fatal(err)
	}
	replica.Flushed(99)

	replica.Close()
	if err := replica.Err(); !errors.Is(err, topic.ErrReplicaClosed) {
		t.Fatalf("closed replica reports %v", err)
	}
}

func TestReplicaBreaksWhenTheFollowerGoes(t *testing.T) {
	follower, server := startFollower(t, &MessageQueueBroker{})
	replica := startReplica(t, follower)
	if err := replica.Send(&filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Offset: 0}); err != nil {
		t.Fatal(err)
	}
	if err := replica.WaitAcked(0); err != nil {
		t.Fatal(err)
	}

	server.Stop()

	select {
	case <-replica.Broken():
	case <-time.After(10 * time.Second):
		t.Fatal("pair not broken after the follower stopped")
	}
	if err := replica.WaitAcked(1); err == nil {
		t.Fatal("an offset the follower never held was acked")
	}
}

// silentFollower takes the stream and never answers, as a hung broker would.
type silentFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
}

func (silentFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func TestReplicaBreaksWhenTheFollowerFallsSilent(t *testing.T) {
	follower, _ := startFollower(t, silentFollower{})
	replica := startReplica(t, follower)
	select {
	case <-replica.Broken():
	case <-time.After(15 * time.Second):
		t.Fatal("pair not broken after the follower fell silent")
	}
}

// A leader that loses its follower stores what it holds under its fence and seals it.
// stuckFollower takes the stream and stops reading, so the leader's sends block.
type stuckFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
}

func (stuckFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	<-stream.Context().Done()
	return nil
}

func TestReplicaBreaksWhenASendBlocks(t *testing.T) {
	follower, _ := startFollower(t, stuckFollower{})
	replica := startReplica(t, follower)
	value := make([]byte, 64*1024)
	go func() {
		for offset := int64(0); ; offset++ {
			if replica.Send(&filer_pb.LogEntry{Offset: offset, Data: value}) != nil {
				return
			}
		}
	}()
	select {
	case <-replica.Broken():
	case <-time.After(15 * time.Second):
		t.Fatal("pair not broken while sends to the follower were blocked")
	}
}

func TestLeaderStoresAndSealsWhenItLosesItsFollower(t *testing.T) {
	f, leader := newFencingFiler(t)
	leader.localTopicManager = topic.NewLocalTopicManager()
	leader.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: leader.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{leader.GetFiler()} },
	}
	followerAddr, followerServer := startFollower(t, &MessageQueueBroker{})

	lp, err := leader.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{
		Partition:      fenceTestPartition.ToPbPartition(),
		LeaderBroker:   "127.0.0.1:17777",
		FollowerBroker: followerAddr,
		Epoch:          1,
	})
	if err != nil {
		t.Fatal(err)
	}
	leader.localTopicManager.AddLocalPartition(fenceTestTopic, lp)
	go leader.watchReplica(fenceTestTopic, fenceTestPartition, lp, 1)
	for i := 0; i < 10; i++ {
		offset, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()})
		if err != nil {
			t.Fatal(err)
		}
		if err := lp.Replica.WaitAcked(offset); err != nil {
			t.Fatal(err)
		}
	}

	followerServer.Stop()

	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	deadline := time.Now().Add(20 * time.Second)
	for !fenceSealed(f.entry(fencePath)) {
		if time.Now().After(deadline) {
			t.Fatal("fence not sealed after the follower was lost")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("late"), TsNs: time.Now().UnixNano()}); err == nil {
		t.Fatal("a broken pair accepted a publish")
	}
	var stored mq.OffsetRange
	dir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	f.mu.Lock()
	for path, entry := range f.entries {
		if d, name := util.FullPath(path).DirAndName(); d == dir && name != topic.PartitionFenceName {
			stored.Add(entry)
		}
	}
	f.mu.Unlock()
	if earliest, hwm := stored.Bounds(); earliest != 0 || hwm != 10 {
		t.Fatalf("stored offsets %d..%d, want 0..9", earliest, hwm-1)
	}
}

// A follower whose leader vanishes takes the fence and stores what the leader had
// not, exactly once.
func TestFollowerTakesOverALostLeader(t *testing.T) {
	f, follower := newFencingFiler(t)
	follower.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: follower.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{follower.GetFiler()} },
	}
	followerAddr, _ := startFollower(t, follower)
	leaderAddr := "127.0.0.1:18888"
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	dir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	f.put(fencePath, fenceAt(leaderAddr, "1", time.Now().Unix(), false))
	// the leader had stored offsets 0..4 before it went
	f.put(dir+"/"+topic.LogFileName(time.Now(), 0), &filer_pb.Entry{Name: topic.LogFileName(time.Now(), 0), Attributes: &filer_pb.FuseAttributes{}, Extended: rangeExtended(0, 4)})

	conn, err := grpc.NewClient(followerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, vanish := context.WithCancel(context.Background())
	stream, err := mq_pb.NewSeaweedMessagingClient(conn).PublishFollowMe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Init{Init: &mq_pb.PublishFollowMeRequest_InitMessage{
		Topic: fenceTestTopic.ToPbTopic(), Partition: fenceTestPartition.ToPbPartition(), Epoch: 1, Leader: leaderAddr,
	}}}); err != nil {
		t.Fatal(err)
	}
	for offset := int64(0); offset < 10; offset++ {
		if err := stream.Send(&mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Entry{Entry: &filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Data: []byte("v"), Offset: offset}}}); err != nil {
			t.Fatal(err)
		}
		if ack, err := stream.Recv(); err != nil || ack.AckOffset != offset {
			t.Fatalf("ack %v, %v; want offset %d", ack, err, offset)
		}
	}
	vanish()

	deadline := time.Now().Add(20 * time.Second)
	for !fenceSealed(f.entry(fencePath)) {
		if time.Now().After(deadline) {
			t.Fatal("follower did not take over and seal")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if writer := string(f.entry(fencePath).Extended[mq.ExtendedAttrFenceWriter]); writer != follower.option.BrokerAddress().String() {
		t.Fatalf("fence held by %s", writer)
	}
	if stored, want := storedRanges(f, dir), []string{"0-4", "5-9"}; fmt.Sprint(stored) != fmt.Sprint(want) {
		t.Fatalf("stored ranges %v, want %v", stored, want)
	}
}

// storedRanges lists the offset ranges of the log files in dir.
func storedRanges(f *fencingFiler, dir string) (stored []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for path, entry := range f.entries {
		if d, name := util.FullPath(path).DirAndName(); d == dir && name != topic.PartitionFenceName {
			var r mq.OffsetRange
			r.Add(entry)
			earliest, hwm := r.Bounds()
			stored = append(stored, fmt.Sprintf("%d-%d", earliest, hwm-1))
		}
	}
	sort.Strings(stored)
	return stored
}

// ackFailingStream delivers the leader's messages but fails the follower's ack
// at failAt, as a connection that broke while the follower answered.
type ackFailingStream struct {
	grpc.ServerStream
	ctx    context.Context
	reqs   []*mq_pb.PublishFollowMeRequest
	acks   int
	failAt int
}

func (s *ackFailingStream) Context() context.Context { return s.ctx }

func (s *ackFailingStream) Recv() (*mq_pb.PublishFollowMeRequest, error) {
	if len(s.reqs) == 0 {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	req := s.reqs[0]
	s.reqs = s.reqs[1:]
	return req, nil
}

func (s *ackFailingStream) Send(*mq_pb.PublishFollowMeResponse) error {
	if s.acks++; s.acks == s.failAt {
		return io.ErrClosedPipe
	}
	return nil
}

func TestFollowerTakesOverWhenItCannotAck(t *testing.T) {
	f, follower := newFencingFiler(t)
	leaderAddr := "127.0.0.1:18888"
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(fencePath, fenceAt(leaderAddr, "1", time.Now().Unix(), false))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &ackFailingStream{ctx: ctx, failAt: 5}
	stream.reqs = append(stream.reqs, &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Init{Init: &mq_pb.PublishFollowMeRequest_InitMessage{
		Topic: fenceTestTopic.ToPbTopic(), Partition: fenceTestPartition.ToPbPartition(), Epoch: 1, Leader: leaderAddr,
	}}})
	for offset := int64(0); offset < 5; offset++ {
		stream.reqs = append(stream.reqs, &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Entry{Entry: &filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Data: []byte("v"), Offset: offset}}})
	}
	done := make(chan error, 1)
	go func() { done <- follower.PublishFollowMe(stream) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("follower kept waiting after its ack failed")
	}
	if !fenceSealed(f.entry(fencePath)) {
		t.Fatal("follower did not take over and seal")
	}
	if stored, want := storedRanges(f, topic.PartitionDir(fenceTestTopic, fenceTestPartition)), []string{"0-4"}; fmt.Sprint(stored) != fmt.Sprint(want) {
		t.Fatalf("stored ranges %v, want %v", stored, want)
	}
}

func rangeExtended(min, max int64) map[string][]byte {
	return map[string][]byte{
		mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(min)),
		mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(max)),
	}
}

// A follower whose filer briefly fails keeps the only copy of what the leader had
// not stored and retries, rather than give up the takeover.
func TestFollowerTakeoverRetriesAFilerError(t *testing.T) {
	f, follower := newFencingFiler(t)
	leaderAddr := "127.0.0.1:18888"
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	dir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	f.put(fencePath, fenceAt(leaderAddr, "1", time.Now().Unix(), false))
	f.put(dir+"/"+topic.LogFileName(time.Now(), 0), &filer_pb.Entry{Name: topic.LogFileName(time.Now(), 0), Attributes: &filer_pb.FuseAttributes{}, Extended: rangeExtended(0, 4)})
	f.mu.Lock()
	f.failLists = 2
	f.mu.Unlock()

	var held []*filer_pb.LogEntry
	for offset := int64(0); offset < 10; offset++ {
		held = append(held, &filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Data: []byte("v"), Offset: offset})
	}
	follower.takeOverPartition(fenceTestTopic, fenceTestPartition, &mq_pb.PublishFollowMeRequest_InitMessage{Epoch: 1, Leader: leaderAddr}, held)

	if !fenceSealed(f.entry(fencePath)) {
		t.Fatal("follower gave up the takeover")
	}
	if stored, want := storedRanges(f, dir), []string{"0-4", "5-9"}; fmt.Sprint(stored) != fmt.Sprint(want) {
		t.Fatalf("stored ranges %v, want %v", stored, want)
	}
}

// endingFollower acks every entry and reports how its stream ended.
type endingFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	ended chan string
}

func (f endingFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			f.ended <- "broken"
			return nil
		}
		if req.GetClose() != nil {
			f.ended <- "closed"
			return nil
		}
		if entry := req.GetEntry(); entry != nil {
			if err := stream.Send(&mq_pb.PublishFollowMeResponse{AckOffset: entry.Offset}); err != nil {
				f.ended <- "broken"
				return nil
			}
		}
	}
}

// A leader whose last flush was dropped leaves the follower to store its copy
// instead of telling it everything is stored.
func TestRetiredLeaderClosesItsFollowerOnlyWhenAllIsStored(t *testing.T) {
	for _, tc := range []struct {
		dropFlush bool
		want      string
	}{{false, "closed"}, {true, "broken"}} {
		follower := endingFollower{ended: make(chan string, 1)}
		addr, _ := startFollower(t, follower)
		flush := func(logBuffer *log_buffer.LogBuffer, _, _ time.Time, buf []byte, _, _ int64) {
			if tc.dropFlush {
				logBuffer.NoteFlushDropped(len(buf))
			}
		}
		manager := topic.NewLocalTopicManager()
		lp := topic.NewLocalPartition(fenceTestPartition, 3600, flush, nil)
		lp.Replica = startReplica(t, addr)
		manager.AddLocalPartition(fenceTestTopic, lp)
		offset, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()})
		if err != nil {
			t.Fatal(err)
		}
		// as before a publish is acked; a stream closed before it is sent never reaches the follower
		if err := lp.Replica.WaitAcked(offset); err != nil {
			t.Fatal(err)
		}
		manager.RemoveLocalPartition(fenceTestTopic, lp)
		if err := manager.WaitRetired(context.Background(), fenceTestTopic, fenceTestPartition); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-follower.ended:
			if got != tc.want {
				t.Errorf("dropped flush %v: follow stream %s, want %s", tc.dropFlush, got, tc.want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("dropped flush %v: follow stream never ended", tc.dropFlush)
		}
	}
}

// refusingFollower takes the init and then drops the stream.
type refusingFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
}

func (refusingFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

// A pair that breaks before its partition is registered ends the generation
// only once it is, so the generation never ends under a partition still to be served.
func TestPairBrokenBeforeRegistrationEndsOnceRegistered(t *testing.T) {
	f, leader := newFencingFiler(t)
	leader.localTopicManager = topic.NewLocalTopicManager()
	followerAddr, _ := startFollower(t, refusingFollower{})
	lp, err := leader.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{
		Partition:      fenceTestPartition.ToPbPartition(),
		LeaderBroker:   "127.0.0.1:17777",
		FollowerBroker: followerAddr,
		Epoch:          1,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lp.Replica.Broken():
	case <-time.After(10 * time.Second):
		t.Fatal("pair did not break")
	}
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	time.Sleep(200 * time.Millisecond)
	if fenceSealed(f.entry(fencePath)) {
		t.Fatal("generation ended before its partition was registered")
	}

	leader.localTopicManager.AddLocalPartition(fenceTestTopic, lp)
	go leader.watchReplica(fenceTestTopic, fenceTestPartition, lp, 1)
	for deadline := time.Now().Add(10 * time.Second); !fenceSealed(f.entry(fencePath)); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("generation not ended once registered")
		}
	}
	if leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition) == lp {
		t.Fatal("ended generation still registered")
	}
}

// A follower taking over names its file no earlier than the newest one stored, so
// names keep offset order when its clock is behind its lost leader's.
func TestTakeoverNamesSortAfterTheNewestStoredLogFile(t *testing.T) {
	f, follower := newFencingFiler(t)
	leaderAddr := "127.0.0.1:18888"
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	dir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	f.put(fencePath, fenceAt(leaderAddr, "1", time.Now().Unix(), false))
	ahead := topic.LogFileName(time.Now().Add(time.Hour), 0)
	f.put(dir+"/"+ahead, &filer_pb.Entry{Name: ahead, Attributes: &filer_pb.FuseAttributes{}, Extended: rangeExtended(0, 4)})

	var held []*filer_pb.LogEntry
	for offset := int64(0); offset < 10; offset++ {
		held = append(held, &filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Data: []byte("v"), Offset: offset})
	}
	follower.takeOverPartition(fenceTestTopic, fenceTestPartition, &mq_pb.PublishFollowMeRequest_InitMessage{Epoch: 1, Leader: leaderAddr}, held)

	var names []string
	f.mu.Lock()
	for path := range f.entries {
		if d, name := util.FullPath(path).DirAndName(); d == dir && name != topic.PartitionFenceName {
			names = append(names, name)
		}
	}
	f.mu.Unlock()
	sort.Strings(names)
	if len(names) != 2 || names[0] != ahead {
		t.Fatalf("stored %v, want the takeover's file after %s", names, ahead)
	}
}

// A drain whose last flush is abandoned, as when it overlaps a broker stop that
// runs out its flush budget, leaves the fence to the follower storing its copy,
// and a later drain finds it sealed.
func TestDrainLeavesAnUnstoredRangeToItsFollower(t *testing.T) {
	f, leader := newFencingFiler(t)
	leader.localTopicManager = topic.NewLocalTopicManager()
	flushCtx, flushCancel := context.WithCancel(context.Background())
	defer flushCancel()
	leader.flushCtx = flushCtx
	follower := otherBroker(leader, &mq_pb.ConfigureTopicResponse{})
	follower.flushCtx = context.Background()
	followerAddr, _ := startFollower(t, follower)

	lp, err := leader.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{
		Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", FollowerBroker: followerAddr, Epoch: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	leader.localTopicManager.AddLocalPartition(fenceTestTopic, lp)
	go leader.watchReplica(fenceTestTopic, fenceTestPartition, lp, 1)
	for i := 0; i < 10; i++ {
		offset, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()})
		if err != nil {
			t.Fatal(err)
		}
		if err := lp.Replica.WaitAcked(offset); err != nil {
			t.Fatal(err)
		}
	}

	// the last flush stalls until the flush budget runs out
	gate := make(chan struct{})
	f.mu.Lock()
	f.uploadGate = gate
	f.mu.Unlock()
	opened := false
	defer func() {
		if !opened {
			close(gate)
		}
	}()
	drain := func() error {
		_, err := leader.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic: fenceTestTopic.ToPbTopic(), IsDraining: true,
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", Epoch: 1}},
		})
		return err
	}
	drained := make(chan error, 1)
	go func() { drained <- drain() }()
	for deadline := time.Now().Add(10 * time.Second); f.uploads.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the drain never started the last flush")
		}
	}
	flushCancel()
	select {
	case err := <-drained:
		if err == nil {
			t.Fatal("a drain that stored nothing reported the range sealed")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the drain never ended")
	}
	fencePath := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	if fenceSealed(f.entry(fencePath)) {
		t.Fatal("the drain sealed a range its follower still has to store")
	}

	opened = true
	close(gate)
	deadline := time.Now().Add(20 * time.Second)
	for !fenceSealed(f.entry(fencePath)) {
		if time.Now().After(deadline) {
			t.Fatal("the follower did not take over and seal")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if writer := string(f.entry(fencePath).Extended[mq.ExtendedAttrFenceWriter]); writer != follower.option.BrokerAddress().String() {
		t.Fatalf("fence held by %s, want the follower", writer)
	}
	if stored, want := storedRanges(f, topic.PartitionDir(fenceTestTopic, fenceTestPartition)), []string{"0-9"}; fmt.Sprint(stored) != fmt.Sprint(want) {
		t.Fatalf("stored ranges %v, want %v", stored, want)
	}
	if err := drain(); err != nil {
		t.Fatalf("drain after the takeover: %v", err)
	}
}
