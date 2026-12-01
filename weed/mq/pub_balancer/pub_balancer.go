package pub_balancer

import (
	"sync/atomic"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

const (
	MaxPartitionCount  = 8 * 9 * 5 * 7 //2520
	LockBrokerBalancer = "broker_balancer"
)

// PubBalancer collects stats from all brokers.
//
//	When publishers wants to create topics, it picks brokers to assign the topic partitions.
//	When consumers wants to subscribe topics, it tells which brokers are serving the topic partitions.
//
// When a partition needs to be split or merged, or a partition needs to be moved to another broker,
// the balancer will let the broker tell the consumer instance to stop processing the partition.
// The existing consumer instance will flush the internal state, and then stop processing.
// Then the balancer will tell the brokers to start sending new messages in the new/moved partition to the consumer instances.
//
// Failover to standby consumer instances:
//
//	A consumer group can have min and max number of consumer instances.
//	For consumer instances joined after the max number, they will be in standby mode.
//
//	When a consumer instance is down, the broker will notice this and inform the balancer.
//	The balancer will then tell the broker to send the partition to another standby consumer instance.
type PubBalancer struct {
	Brokers cmap.ConcurrentMap[string, *BrokerStats] // key: broker address
	// Collected from all brokers when they connect to the broker leader
	TopicToBrokers    cmap.ConcurrentMap[string, *PartitionSlotToBrokerList] // key: topic name
	OnPartitionChange func(topic *schema_pb.Topic, assignments []*mq_pb.BrokerPartitionAssignment)
	joins             atomic.Int64
}

func NewPubBalancer() *PubBalancer {
	return &PubBalancer{
		Brokers:        cmap.New[*BrokerStats](),
		TopicToBrokers: cmap.New[*PartitionSlotToBrokerList](),
	}
}

// AddBroker registers a new connection of broker under fresh stats, which replace
// those of any earlier connection still ending.
func (balancer *PubBalancer) AddBroker(broker string) (brokerStats *BrokerStats) {
	brokerStats = NewBrokerStats()
	balancer.Brokers.Set(broker, brokerStats)
	balancer.onPubAddBroker(broker, brokerStats)
	return brokerStats
}

// RemoveBroker ends the connection registered with stats, leaving a newer one of the same broker.
func (balancer *PubBalancer) RemoveBroker(broker string, stats *BrokerStats) {
	removed := balancer.Brokers.RemoveCb(broker, func(_ string, current *BrokerStats, exists bool) bool {
		return exists && current == stats
	})
	if !removed {
		return
	}

	// update TopicToBrokers
	for _, topic := range stats.Topics {
		partitionSlotToBrokerList, found := balancer.TopicToBrokers.Get(topic.String())
		if !found {
			continue
		}
		pickedBroker := pickBrokers(balancer.Brokers, 1)
		if len(pickedBroker) == 0 {
			partitionSlotToBrokerList.RemoveBroker(broker)
		} else {
			partitionSlotToBrokerList.ReplaceBroker(broker, pickedBroker[0])
		}
	}
	balancer.onPubRemoveBroker(broker, stats)
}

func (balancer *PubBalancer) OnBrokerStatsUpdated(broker string, brokerStats *BrokerStats, receivedStats *mq_pb.BrokerStats) {
	brokerStats.UpdateStats(receivedStats)

	// update TopicToBrokers
	for _, topicPartitionStats := range receivedStats.Stats {
		topicKey := topic.FromPbTopic(topicPartitionStats.Topic).String()
		partition := topicPartitionStats.Partition
		partitionSlotToBrokerList, found := balancer.TopicToBrokers.Get(topicKey)
		if !found {
			partitionSlotToBrokerList = NewPartitionSlotToBrokerList(MaxPartitionCount)
			if !balancer.TopicToBrokers.SetIfAbsent(topicKey, partitionSlotToBrokerList) {
				partitionSlotToBrokerList, _ = balancer.TopicToBrokers.Get(topicKey)
			}
		}
		partitionSlotToBrokerList.AddBroker(partition, broker, topicPartitionStats.Follower)
	}
}

// OnPubAddBroker is called when a broker is added for a publisher coordinator
func (balancer *PubBalancer) onPubAddBroker(broker string, brokerStats *BrokerStats) {
	balancer.joins.Add(1)
}

// ReportedBrokers maps each connected broker whose stats have arrived to the stats
// of its connection; a reconnect gets new stats.
func (balancer *PubBalancer) ReportedBrokers() map[string]*BrokerStats {
	brokers := make(map[string]*BrokerStats)
	for item := range balancer.Brokers.IterBuffered() {
		if item.Val.reported.Load() {
			brokers[item.Key] = item.Val
		}
	}
	return brokers
}

// Joins counts the brokers that have connected, reconnects included.
func (balancer *PubBalancer) Joins() int64 {
	return balancer.joins.Load()
}

// OnPubRemoveBroker is called when a broker is removed for a publisher coordinator
func (balancer *PubBalancer) onPubRemoveBroker(broker string, brokerStats *BrokerStats) {
}
