package broker

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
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
