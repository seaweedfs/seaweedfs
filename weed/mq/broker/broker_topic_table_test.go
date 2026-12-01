package broker

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/protobuf/proto"
)

var testTopicTable = &mq_pb.TopicTable{TableBucketArn: "arn:aws:s3tables:us-east-1:000000000000:bucket/history", Namespace: "mq", Name: "events"}

func configureTopic(t *testing.T, b *MessageQueueBroker, request *mq_pb.ConfigureTopicRequest) (*mq_pb.ConfigureTopicResponse, error) {
	t.Helper()
	request.Topic = fenceTestTopic.ToPbTopic()
	if request.PartitionCount == 0 {
		request.PartitionCount = 1
	}
	return b.ConfigureTopic(context.Background(), request)
}

// The table survives configures that do not name it, a partition count change
// included, and comes back from GetTopicConfiguration.
func TestTopicTableIsKeptInTopicConf(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))

	resp, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{Table: testTopicTable})
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(resp.Table, testTopicTable) || !proto.Equal(f.topicConf(t).Table, testTopicTable) {
		t.Fatalf("answered %v, stored %v", resp.Table, f.topicConf(t).Table)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{Retention: &mq_pb.TopicRetention{RetentionSeconds: 60, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{PartitionCount: 2}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t); !proto.Equal(stored.Table, testTopicTable) || len(stored.BrokerPartitionAssignments) != 2 {
		t.Fatalf("stored table %v with %d partitions", stored.Table, len(stored.BrokerPartitionAssignments))
	}
	got, err := b.GetTopicConfiguration(context.Background(), &mq_pb.GetTopicConfigurationRequest{Topic: fenceTestTopic.ToPbTopic()})
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got.Table, testTopicTable) {
		t.Fatalf("GetTopicConfiguration table %v", got.Table)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{PartitionCount: 2, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t).Table; stored != nil {
		t.Fatalf("detached topic still names %v", stored)
	}
}
