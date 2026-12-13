package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
)

// serveTestPartition serves the fenced test partition over gRPC.
func serveTestPartition(t *testing.T) (*topic.LocalPartition, *MessageQueueBroker, string) {
	t.Helper()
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
	return localPartition, b, listener.Addr().String()
}

// subscribeToTestPartition serves the fenced test partition and returns it
// with the messages a streaming subscriber, acking each, receives from it.
func subscribeToTestPartition(t *testing.T) (*topic.LocalPartition, <-chan *mq_pb.DataMessage) {
	t.Helper()
	localPartition, b, addr := serveTestPartition(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	received := make(chan *mq_pb.DataMessage, 1024)
	go func() {
		_ = pb.WithBrokerGrpcClient(true, addr, b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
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
	return localPartition, received
}

func publishToTestPartition(t *testing.T, localPartition *topic.LocalPartition, key, value string) {
	t.Helper()
	if err := localPartition.LogBuffer.AddToBuffer(&mq_pb.DataMessage{Key: []byte(key), Value: []byte(value), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
}

func expectMessage(t *testing.T, received <-chan *mq_pb.DataMessage, value string, within time.Duration) {
	t.Helper()
	select {
	case data := <-received:
		if string(data.Value) != value {
			t.Fatalf("received %q, want %q", data.Value, value)
		}
	case <-time.After(within):
		t.Fatalf("the subscriber did not receive %q within %v", value, within)
	}
}

// A subscriber that has read everything is woken by the next publish, instead
// of waiting until it disconnects.
func TestCaughtUpSubscriberReceivesTheNextMessage(t *testing.T) {
	localPartition, received := subscribeToTestPartition(t)

	publishToTestPartition(t, localPartition, "k", "first")
	expectMessage(t, received, "first", 5*time.Second)
	// the subscriber is now caught up and waiting
	time.Sleep(500 * time.Millisecond)
	publishToTestPartition(t, localPartition, "k", "second")
	expectMessage(t, received, "second", 5*time.Second)
}

// A message waits for the ack of the previous one with its key; that ack
// releases it at once, so a backlog on one key drains at the pace of the acks.
func TestBacklogOnOneKeyDrainsAtThePaceOfTheAcks(t *testing.T) {
	const backlog = 300
	localPartition, received := subscribeToTestPartition(t)
	for i := 0; i < backlog; i++ {
		publishToTestPartition(t, localPartition, "k", fmt.Sprintf("m%d", i))
	}
	start := time.Now()
	for i := 0; i < backlog; i++ {
		expectMessage(t, received, fmt.Sprintf("m%d", i), 5*time.Second)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("%d messages on one key took %v", backlog, took)
	}
}

// A seek ends the read at the old position: nothing from there is sent once
// the seek is asked for, and the seek's answer comes next.
func TestSeekStopsSendingFromTheOldPosition(t *testing.T) {
	localPartition, b, addr := serveTestPartition(t)
	publishToTestPartition(t, localPartition, "k", "m0")
	publishToTestPartition(t, localPartition, "k", "m1") // held until m0 is acked, which it never is
	for i := 2; i < 10; i++ {
		publishToTestPartition(t, localPartition, fmt.Sprintf("k%d", i), fmt.Sprintf("m%d", i))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := pb.WithBrokerGrpcClient(true, addr, b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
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
		sought := false
		for {
			resp, err := stream.Recv()
			if err != nil {
				return err
			}
			if ctrl := resp.GetCtrl(); ctrl != nil {
				if sought {
					return nil
				}
				continue
			}
			data := resp.GetData()
			if data == nil || len(data.Value) == 0 {
				continue
			}
			if sought {
				return fmt.Errorf("received %q from the old position after the seek", data.Value)
			}
			if string(data.Value) != "m0" {
				return fmt.Errorf("received %q, want m0", data.Value)
			}
			if err := stream.Send(&mq_pb.SubscribeMessageRequest{Message: &mq_pb.SubscribeMessageRequest_Seek{Seek: &mq_pb.SubscribeMessageRequest_SeekMessage{
				OffsetType: schema_pb.OffsetType_RESET_TO_LATEST,
			}}}); err != nil {
				return err
			}
			sought = true
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}
