package broker

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestConfigureTopicRefusesPartitionCountOutsideTheRing(t *testing.T) {
	b := &MessageQueueBroker{}
	for _, count := range []int32{0, -1, pub_balancer.MaxPartitionCount + 1, 1<<31 - 1} {
		_, err := b.ConfigureTopic(t.Context(), &mq_pb.ConfigureTopicRequest{
			Topic:          &schema_pb.Topic{Namespace: "test", Name: "topic"},
			PartitionCount: count,
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("partition count %d: error %v, want InvalidArgument", count, err)
		}
	}
}
