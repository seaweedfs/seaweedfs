package broker

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newUnelectedBroker() *MessageQueueBroker {
	return &MessageQueueBroker{
		option:      &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 17777},
		PubBalancer: pub_balancer.NewPubBalancer(),
	}
}

// Requests that reach a broker before it has found a filer used to dereference
// the not yet created balancer lock.
func TestBalancerRequestsBeforeElection(t *testing.T) {
	b := newUnelectedBroker()
	assert.False(t, b.isLockOwner())

	_, err := b.LookupTopicBrokers(context.Background(), &mq_pb.LookupTopicBrokersRequest{
		Topic: &schema_pb.Topic{Namespace: "test", Name: "t"},
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	_, err = b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{
		Topic: &schema_pb.Topic{Namespace: "test", Name: "t"},
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))
}
