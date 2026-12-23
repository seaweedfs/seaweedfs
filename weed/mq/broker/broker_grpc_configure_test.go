package broker

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestConfigureTopicRefusesPartitionCountOutsideTheRing(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	for _, count := range []int32{0, -1, pub_balancer.MaxPartitionCount + 1, 1<<31 - 1} {
		_, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: count})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("partition count %d: error %v, want InvalidArgument", count, err)
		}
	}
	if f.entry(topicConfPath) != nil {
		t.Fatal("a refused count saved topic.conf")
	}
}

// A topic saved with no partitions before the check keeps taking updates that
// resubmit its stored count.
func TestConfigureTopicUpdatesATopicSavedWithoutPartitions(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{}))
	retention := &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true}

	if _, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), Retention: retention}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t); !proto.Equal(stored.Retention, retention) {
		t.Fatalf("stored retention %v, want %v", stored.Retention, retention)
	}
}
