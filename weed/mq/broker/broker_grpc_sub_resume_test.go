package broker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/offset"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

type failingOffsetStorage struct {
	offset.ConsumerGroupOffsetStorage
	err error
}

func (s failingOffsetStorage) LoadConsumerGroupOffset(topic.Topic, topic.Partition, string) (int64, error) {
	return -1, s.err
}

// A consumer group whose position cannot be read must not be moved to the
// latest message: it would never see the ones published while it was away.
func TestResumeNeedsThePositionOfTheGroup(t *testing.T) {
	// resume returns the value of the first message the group receives
	resume := func(t *testing.T, loadErr error, offsetType schema_pb.OffsetType) (value string, err error) {
		localPartition, b, addr := serveTestPartition(t)
		b.offsetManager = &BrokerOffsetManager{consumerGroupStorage: failingOffsetStorage{err: loadErr}}
		publishToTestPartition(t, localPartition, "k", "published while away")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		defer func() {
			if err != nil && b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition) != nil {
				t.Error("a partition that nobody uses stays loaded")
			}
		}()
		err = pb.WithBrokerGrpcClient(true, addr, b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
			stream, err := client.SubscribeMessage(ctx)
			if err != nil {
				return err
			}
			if err := stream.Send(&mq_pb.SubscribeMessageRequest{Message: &mq_pb.SubscribeMessageRequest_Init{Init: &mq_pb.SubscribeMessageRequest_InitMessage{
				ConsumerGroup: "g", ConsumerId: "c", Topic: fenceTestTopic.ToPbTopic(),
				PartitionOffset:   &schema_pb.PartitionOffset{Partition: fenceTestPartition.ToPbPartition()},
				OffsetType:        offsetType,
				SlidingWindowSize: 16,
			}}}); err != nil {
				return err
			}
			resp, err := stream.Recv()
			value = string(resp.GetData().GetValue())
			return err
		})
		return value, err
	}

	for _, offsetType := range []schema_pb.OffsetType{schema_pb.OffsetType_RESUME_OR_LATEST, schema_pb.OffsetType_RESUME_OR_EARLIEST} {
		t.Run(offsetType.String(), func(t *testing.T) {
			if value, err := resume(t, errors.New("no filer answers"), offsetType); err == nil || !strings.Contains(err.Error(), "no filer answers") {
				t.Fatalf("received %q, %v; want the error of the filer", value, err)
			}
		})
	}
	t.Run("new group", func(t *testing.T) {
		if value, err := resume(t, filer_pb.ErrNotFound, schema_pb.OffsetType_RESUME_OR_EARLIEST); err != nil || value != "published while away" {
			t.Fatalf("received %q, %v; want the earliest message", value, err)
		}
	})
}
