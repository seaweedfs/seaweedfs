package pub_balancer

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/stretchr/testify/assert"
)

func statsHolding(t topic.Topic, p topic.Partition) *mq_pb.BrokerStats {
	tp := topic.TopicPartition{Topic: t, Partition: p}
	return &mq_pb.BrokerStats{Stats: map[string]*mq_pb.TopicPartitionStats{tp.TopicPartitionId(): {
		Topic:     &schema_pb.Topic{Namespace: t.Namespace, Name: t.Name},
		Partition: p.ToPbPartition(),
	}}}
}

// A broker that reconnects before its old stream's cleanup runs stays in the live
// set under its new connection's stats.
func TestReconnectSurvivesTheOldConnectionsCleanup(t *testing.T) {
	balancer := NewPubBalancer()
	tp := topic.NewTopic("test", "t")
	before := topic.Partition{RingSize: 2520, RangeStop: 1260, UnixTimeNs: 1}
	after := topic.Partition{RingSize: 2520, RangeStart: 1260, RangeStop: 2520, UnixTimeNs: 1}

	old := balancer.AddBroker("localhost:1")
	balancer.OnBrokerStatsUpdated("localhost:1", old, statsHolding(tp, before))
	current := balancer.AddBroker("localhost:1")
	assert.NotSame(t, old, current, "a reconnect reused the old connection's stats")

	balancer.RemoveBroker("localhost:1", old)
	registered, found := balancer.Brokers.Get("localhost:1")
	assert.True(t, found, "the old connection's cleanup removed the reconnected broker")
	assert.Same(t, current, registered)

	balancer.OnBrokerStatsUpdated("localhost:1", current, statsHolding(tp, after))
	assert.Same(t, current, balancer.ReportedBrokers()["localhost:1"])
	assert.True(t, current.HoldsPartition(tp, after))
	assert.False(t, current.HoldsPartition(tp, before))

	balancer.RemoveBroker("localhost:1", current)
	_, found = balancer.Brokers.Get("localhost:1")
	assert.False(t, found)
}
