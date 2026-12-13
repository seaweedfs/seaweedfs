package broker

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
)

// A subscriber that has read everything is woken by the next publish, instead
// of waiting until it disconnects.
func TestCaughtUpSubscriberReceivesTheNextMessage(t *testing.T) {
	_, b := newFencingFiler(t)
	b.offsetManager = &BrokerOffsetManager{} // the consumer group save on disconnect fails harmlessly
	localPartition, _ := newFencedPartition(t, b)
	// nothing is on disk yet
	localPartition.LogBuffer.ReadFromDiskFn = func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		return startPosition, false, nil
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: string(b.option.BrokerAddress())},
	}}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}

	listener := listenGrpc(t)
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, b)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	received := make(chan *mq_pb.DataMessage, 8)
	go func() {
		_ = pb.WithBrokerGrpcClient(true, listener.Addr().String(), b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
			stream, err := client.SubscribeMessage(ctx)
			if err != nil {
				return err
			}
			if err := stream.Send(&mq_pb.SubscribeMessageRequest{Message: &mq_pb.SubscribeMessageRequest_Init{Init: &mq_pb.SubscribeMessageRequest_InitMessage{
				ConsumerGroup: "g", ConsumerId: "c", Topic: fenceTestTopic.ToPbTopic(),
				PartitionOffset:   &schema_pb.PartitionOffset{Partition: fenceTestPartition.ToPbPartition()},
				OffsetType:        schema_pb.OffsetType_RESET_TO_EARLIEST,
				SlidingWindowSize: 16,
			}}}); err != nil {
				return err
			}
			for {
				resp, err := stream.Recv()
				if err != nil {
					return err
				}
				if data := resp.GetData(); data != nil && len(data.Value) > 0 {
					received <- data
					if err := stream.Send(&mq_pb.SubscribeMessageRequest{Message: &mq_pb.SubscribeMessageRequest_Ack{Ack: &mq_pb.SubscribeMessageRequest_AckMessage{
						TsNs: data.TsNs, Key: data.Key,
					}}}); err != nil {
						return err
					}
				}
			}
		})
	}()

	publish := func(value string) {
		if err := localPartition.LogBuffer.AddToBuffer(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte(value), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(value string) {
		t.Helper()
		select {
		case data := <-received:
			if string(data.Value) != value {
				t.Fatalf("received %q, want %q", data.Value, value)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("the subscriber never received %q", value)
		}
	}

	publish("first")
	expect("first")
	// the subscriber is now caught up and waiting
	time.Sleep(500 * time.Millisecond)
	publish("second")
	expect("second")
}
