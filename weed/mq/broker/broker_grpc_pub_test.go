package broker

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// publishStream feeds PublishMessage its requests and keeps what it answers.
type publishStream struct {
	grpc.ServerStream
	requests  []*mq_pb.PublishMessageRequest
	responses []*mq_pb.PublishMessageResponse
}

func (s *publishStream) Context() context.Context { return context.Background() }

func (s *publishStream) Recv() (*mq_pb.PublishMessageRequest, error) {
	if len(s.requests) == 0 {
		return nil, io.EOF
	}
	req := s.requests[0]
	s.requests = s.requests[1:]
	return req, nil
}

func (s *publishStream) Send(resp *mq_pb.PublishMessageResponse) error {
	s.responses = append(s.responses, resp)
	return nil
}

// A publisher's close marker is acked but takes no offset and is not logged,
// so a log holds only messages. A message that carries a Ctrl along with a
// key or value is a message, and is stored at its offset as before.
func TestCloseMarkerIsAckedNotLogged(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:17777")
	b.localTopicManager = topic.NewLocalTopicManager()
	resp, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	partition := resp.BrokerPartitionAssignments[0].Partition
	ts := time.Now().UnixNano()
	stream := &publishStream{requests: []*mq_pb.PublishMessageRequest{
		{Message: &mq_pb.PublishMessageRequest_Init{Init: &mq_pb.PublishMessageRequest_InitMessage{Topic: fenceTestTopic.ToPbTopic(), Partition: partition, PublisherName: "p"}}},
		{Message: &mq_pb.PublishMessageRequest_Data{Data: &mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: ts}}},
		{Message: &mq_pb.PublishMessageRequest_Data{Data: &mq_pb.DataMessage{TsNs: ts + 1, Ctrl: &mq_pb.ControlMessage{IsClose: true, PublisherName: "p"}}}},
		{Message: &mq_pb.PublishMessageRequest_Data{Data: &mq_pb.DataMessage{Key: []byte("k"), Value: []byte("after"), TsNs: ts + 2}}},
		{Message: &mq_pb.PublishMessageRequest_Data{Data: &mq_pb.DataMessage{Value: []byte("payload"), TsNs: ts + 3, Ctrl: &mq_pb.ControlMessage{PublisherName: "p"}}}},
	}}
	lp, err := b.GetOrGenerateLocalPartition(fenceTestTopic, topic.FromPbPartition(partition))
	if err != nil || lp == nil {
		t.Fatalf("local partition %v: %v", lp, err)
	}
	if err := b.PublishMessage(stream); err != nil {
		t.Fatal(err)
	}

	acks := map[int64]int64{}
	for _, r := range stream.responses {
		if r.Error != "" {
			t.Fatalf("publish answered %v", r)
		}
		if r.AckTsNs > 0 {
			acks[r.AckTsNs] = r.AssignedOffset
		}
	}
	if len(acks) != 4 {
		t.Fatalf("acks %v, want one per message and one for the marker", acks)
	}
	if acks[ts] != 0 || acks[ts+2] != 1 || acks[ts+3] != 2 {
		t.Fatalf("offsets %v: want 0, 1 and 2 for the messages and none for the marker", acks)
	}
	if hwm := lp.LogBuffer.GetHighWaterMark(); hwm != 3 {
		t.Fatalf("log holds offsets up to %d, want the three messages", hwm)
	}
}

// slowFollower answers only once it holds count entries, and is lost right after with lost set.
type slowFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	count int64
	lost  bool
}

func (f slowFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	for {
		req, err := stream.Recv()
		if err != nil || req.GetClose() != nil {
			return nil
		}
		if entry := req.GetEntry(); entry != nil && entry.Offset+1 == f.count {
			if err := stream.Send(&mq_pb.PublishFollowMeResponse{AckOffset: entry.Offset}); err != nil || f.lost {
				return err
			}
		}
	}
}

// publishToPair publishes messages to a partition led by this broker, and waits for as many answers
// as wanted before it closes the stream. A refusal is the last one, and ends the stream.
func publishToPair(t *testing.T, follower mq_pb.SeaweedMessagingServer, messages, wanted int) (answers []*mq_pb.PublishMessageResponse) {
	t.Helper()
	const leader = "127.0.0.1:17777"
	followerAddr, _ := startFollower(t, follower)
	f, b := newBalancer(t, leader, followerAddr)
	b.localTopicManager = topic.NewLocalTopicManager()
	f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
		Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leader, FollowerBroker: followerAddr, Epoch: 1,
	}}}))
	leaderAddr, _ := startFollower(t, b)
	conn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	stream, err := mq_pb.NewSeaweedMessagingClient(conn).PublishMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream.Send(&mq_pb.PublishMessageRequest{Message: &mq_pb.PublishMessageRequest_Init{Init: &mq_pb.PublishMessageRequest_InitMessage{
		Topic: fenceTestTopic.ToPbTopic(), Partition: fenceTestPartition.ToPbPartition(), PublisherName: "p",
	}}})
	for i := 0; i < messages; i++ {
		stream.Send(&mq_pb.PublishMessageRequest{Message: &mq_pb.PublishMessageRequest_Data{Data: &mq_pb.DataMessage{Value: []byte("v"), TsNs: time.Now().UnixNano()}}})
	}
	if hello, err := stream.Recv(); err != nil || hello.Error != "" {
		t.Fatalf("init answered %v, %v", hello, err)
	}
	for len(answers) < wanted {
		answer, err := stream.Recv()
		if err != nil {
			t.Fatalf("answers %v, then %v", answers, err)
		}
		answers = append(answers, answer)
	}
	if last := answers[len(answers)-1]; last.Error != "" {
		// the broker ends the stream, though the publisher neither sends nor closes
		if answer, err := stream.Recv(); err != io.EOF {
			t.Fatalf("after the refusal %v: %v, %v", last, answer, err)
		}
	}
	return answers
}

// One round trip to the follower acks every message that arrived meanwhile.
func TestPublishTakesMessagesWhileTheFollowerIsBehind(t *testing.T) {
	for i, answer := range publishToPair(t, slowFollower{count: 50}, 50, 50) {
		if answer.Error != "" || answer.AssignedOffset != int64(i) {
			t.Fatalf("message %d answered %v", i, answer)
		}
	}
}

func TestPublishRefusesWhatALostFollowerDidNotHold(t *testing.T) {
	answers := publishToPair(t, slowFollower{count: 3, lost: true}, 5, 4)
	for i, answer := range answers[:3] {
		if answer.Error != "" || answer.AssignedOffset != int64(i) {
			t.Fatalf("message %d, which the follower holds, answered %v", i, answer)
		}
	}
	if answers[3].ErrorCode != BrokerErrorGenerationEnded {
		t.Fatalf("the first message the follower did not hold answered %v", answers[3])
	}
}

// The follower is lost after it held every message, and the publisher is idle.
func TestPublishEndsAnIdleStreamWhenTheFollowerIsLost(t *testing.T) {
	answers := publishToPair(t, slowFollower{count: 3, lost: true}, 3, 4)
	for i, answer := range answers[:3] {
		if answer.Error != "" || answer.AssignedOffset != int64(i) {
			t.Fatalf("message %d, which the follower holds, answered %v", i, answer)
		}
	}
	if answers[3].ErrorCode != BrokerErrorGenerationEnded {
		t.Fatalf("the idle stream ended with %v", answers[3])
	}
}

// A message stored before the follower is lost, whose ack is not queued yet, is acked before the refusal.
func TestPublishAcksAMessageStoredJustBeforeTheFollowerIsLost(t *testing.T) {
	follower, _ := startFollower(t, slowFollower{count: 1, lost: true})
	replica := startReplica(t, follower)
	if err := replica.Send(&filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Offset: 0}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-replica.Broken():
	case <-time.After(10 * time.Second):
		t.Fatal("pair not broken after the follower went")
	}

	var publishing sync.Mutex
	publishing.Lock()
	acks := make(chan publishAck, maxPendingAcks)
	stream := &publishStream{}
	sent := make(chan error, 1)
	go func() {
		sent <- sendPublishAcks(stream, acks, &publishing, replica, topic.NewLocalPublisher())
	}()
	time.Sleep(100 * time.Millisecond)
	acks <- publishAck{response: &mq_pb.PublishMessageResponse{AckTsNs: 1}, offset: 0}
	publishing.Unlock()

	if err := <-sent; err == nil {
		t.Fatal("the lost follower ended the stream without an error")
	}
	if len(stream.responses) != 1 || stream.responses[0].AckTsNs != 1 {
		t.Fatalf("answered %v, want the ack of the message the follower holds", stream.responses)
	}
}
