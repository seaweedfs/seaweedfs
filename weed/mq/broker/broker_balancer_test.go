package broker

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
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
		Topic:          &schema_pb.Topic{Namespace: "test", Name: "t"},
		PartitionCount: 1,
	})
	assert.Equal(t, codes.Unavailable, status.Code(err))
}

func TestLockRingAppliedWhenClientAttaches(t *testing.T) {
	var ring lockRing
	ring.set([]pb.ServerAddress{"filer1:8888"}, 3)

	client := cluster.NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "filer0:8888")
	assert.Equal(t, pb.ServerAddress(""), client.PrimaryForKey(pub_balancer.LockBrokerBalancer))
	ring.attach(client)
	assert.Equal(t, pb.ServerAddress("filer1:8888"), client.PrimaryForKey(pub_balancer.LockBrokerBalancer))

	ring.set([]pb.ServerAddress{"filer2:8888"}, 4)
	assert.Equal(t, pb.ServerAddress("filer2:8888"), client.PrimaryForKey(pub_balancer.LockBrokerBalancer))
}

// Only the balancer tracks live brokers; any other broker sees an empty set and
// used to blank every leader of the topic it read.
func TestNonBalancerKeepsStoredAssignments(t *testing.T) {
	b := newUnelectedBroker()
	conf := &mq_pb.ConfigureTopicResponse{
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
			{LeaderBroker: "10.0.0.1:17777", FollowerBroker: "10.0.0.2:17777", Partition: &schema_pb.Partition{RingSize: 2520, RangeStop: 2520}},
		},
	}
	assert.False(t, b.ensureTopicActiveAssignmentsUnsafe(topic.NewTopic("test", "t"), conf))
	assert.Equal(t, "10.0.0.1:17777", conf.BrokerPartitionAssignments[0].LeaderBroker)
	assert.Equal(t, "10.0.0.2:17777", conf.BrokerPartitionAssignments[0].FollowerBroker)
}

// A new master's ring versions start over, even before the client attaches.
func TestLockRingResetBeforeClientAttaches(t *testing.T) {
	var ring lockRing
	ring.set([]pb.ServerAddress{"filer1:8888"}, 100)
	ring.reset()
	client := cluster.NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "filer0:8888")
	ring.attach(client)

	ring.set([]pb.ServerAddress{"filer2:8888"}, 1)
	assert.Equal(t, pb.ServerAddress("filer2:8888"), client.PrimaryForKey(pub_balancer.LockBrokerBalancer))
}

func TestSettleWindowRestartsWithANewLease(t *testing.T) {
	b := newUnelectedBroker()
	start := time.Now()
	want := start.Add(balancerSettleTime).UnixNano()
	assert.Equal(t, want, b.settleDeadline(1, start).UnixNano())
	assert.Equal(t, want, b.settleDeadline(1, start.Add(time.Minute)).UnixNano(), "a renewal keeps the window")

	regained := start.Add(2 * time.Minute)
	assert.Equal(t, regained.Add(balancerSettleTime).UnixNano(), b.settleDeadline(2, regained).UnixNano())
}

func TestTopicConfCachedNoLongerThanTheSettleWindow(t *testing.T) {
	now := time.Now()
	ttl := 30 * time.Second
	assert.Equal(t, now.Add(10*time.Second), cacheExpiry(now, ttl, now.Add(10*time.Second)), "settling: until the deadline")
	assert.Equal(t, now.Add(ttl), cacheExpiry(now, ttl, now.Add(time.Minute)), "deadline past the TTL")
	assert.Equal(t, now.Add(ttl), cacheExpiry(now, ttl, now.Add(-time.Second)), "settled")
}

// The balancer records an assignment the broker acknowledged, so a stopping
// broker must refuse it rather than drop the partition and report success.
// That holds for a partition it already hosts, which Shutdown leaves registered.
func TestStoppingBrokerRefusesAssignment(t *testing.T) {
	for _, hosted := range []bool{false, true} {
		b := newUnelectedBroker()
		b.localTopicManager = topic.NewLocalTopicManager()
		if hosted {
			b.localTopicManager.AddLocalPartition(topic.NewTopic("test", "t"),
				topic.NewLocalPartition(topic.Partition{RingSize: 2520, RangeStop: 2520}, 3600, nil, nil))
		}
		b.localTopicManager.Shutdown()

		_, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic: &schema_pb.Topic{Namespace: "test", Name: "t"},
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
				{Partition: &schema_pb.Partition{RingSize: 2520, RangeStop: 2520}},
			},
		})
		assert.Equal(t, codes.Unavailable, status.Code(err), "hosted=%v", hosted)
	}
}
