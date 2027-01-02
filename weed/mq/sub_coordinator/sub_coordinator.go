package sub_coordinator

import (
	"fmt"
	"sync"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

type TopicConsumerGroups struct {
	// map a consumer group name to a consumer group
	ConsumerGroups cmap.ConcurrentMap[string, *ConsumerGroup]
}

// SubCoordinator coordinates the instances in the consumer group for one topic.
// It is responsible for:
// 1. (Maybe) assigning partitions when a consumer instance is up/down.

type SubCoordinator struct {
	// map topic name to consumer groups
	TopicSubscribers    cmap.ConcurrentMap[string, *TopicConsumerGroups]
	FilerClientAccessor *filer_client.FilerClientAccessor

	membersLock sync.Mutex // held while a consumer joins or leaves its group
}

func NewSubCoordinator() *SubCoordinator {
	return &SubCoordinator{
		TopicSubscribers: cmap.New[*TopicConsumerGroups](),
	}
}

func (c *SubCoordinator) GetTopicConsumerGroups(topic *schema_pb.Topic, createIfMissing bool) *TopicConsumerGroups {
	topicName := toTopicName(topic)
	tcg, _ := c.TopicSubscribers.Get(topicName)
	if tcg == nil && createIfMissing {
		tcg = &TopicConsumerGroups{
			ConsumerGroups: cmap.New[*ConsumerGroup](),
		}
		if !c.TopicSubscribers.SetIfAbsent(topicName, tcg) {
			tcg, _ = c.TopicSubscribers.Get(topicName)
		}
	}
	return tcg
}
func (c *SubCoordinator) RemoveTopic(topic *schema_pb.Topic) {
	topicName := toTopicName(topic)
	c.TopicSubscribers.Remove(topicName)
}

func toTopicName(topic *schema_pb.Topic) string {
	topicName := topic.Namespace + "." + topic.Name
	return topicName
}

func (c *SubCoordinator) AddSubscriber(initMessage *mq_pb.SubscriberToSubCoordinatorRequest_InitMessage) (*ConsumerGroup, *ConsumerGroupInstance, error) {
	for {
		var created *ConsumerGroup
		if !c.hasConsumerGroup(initMessage) {
			// this reads the topic from the filer, so without the lock
			created = NewConsumerGroup(initMessage.Topic, initMessage.RebalanceSeconds, c.FilerClientAccessor)
			if created == nil {
				return nil, nil, fmt.Errorf("fail to create consumer group %s: topic %s not found", initMessage.ConsumerGroup, initMessage.Topic)
			}
		}
		if cg, cgi := c.joinConsumerGroup(initMessage, created); cg != nil {
			return cg, cgi, nil
		}
		// the last consumer of the group has left meanwhile
	}
}

func (c *SubCoordinator) hasConsumerGroup(initMessage *mq_pb.SubscriberToSubCoordinatorRequest_InitMessage) bool {
	tcg := c.GetTopicConsumerGroups(initMessage.Topic, false)
	return tcg != nil && tcg.ConsumerGroups.Has(initMessage.ConsumerGroup)
}

// joinConsumerGroup adds the consumer to its group, or to created if there is
// none. It returns nil if there is neither.
func (c *SubCoordinator) joinConsumerGroup(initMessage *mq_pb.SubscriberToSubCoordinatorRequest_InitMessage, created *ConsumerGroup) (*ConsumerGroup, *ConsumerGroupInstance) {
	c.membersLock.Lock()
	defer c.membersLock.Unlock()
	tcg := c.GetTopicConsumerGroups(initMessage.Topic, created != nil)
	if tcg == nil {
		return nil, nil
	}
	cg, _ := tcg.ConsumerGroups.Get(initMessage.ConsumerGroup)
	if cg == nil {
		if created == nil {
			return nil, nil
		}
		cg = created
		tcg.ConsumerGroups.Set(initMessage.ConsumerGroup, cg)
	} else if created != nil {
		// another consumer has created the group meanwhile
		created.Shutdown()
	}
	// a consumer may be back before the end of its previous stream is noticed
	cgi := NewConsumerGroupInstance(initMessage.ConsumerGroupInstanceId, initMessage.MaxPartitionCount)
	if previous, _ := cg.ConsumerGroupInstances.Get(initMessage.ConsumerGroupInstanceId); previous != nil {
		close(previous.left)
	}
	cg.ConsumerGroupInstances.Set(initMessage.ConsumerGroupInstanceId, cgi)
	cg.Market.RemoveConsumerInstance(cgi.InstanceId)
	cg.Market.AddConsumerInstance(cgi, initMessage.MaxPartitionCount)
	return cg, cgi
}

// RemoveSubscriber removes cgi from its group, unless the consumer has joined
// again since.
func (c *SubCoordinator) RemoveSubscriber(initMessage *mq_pb.SubscriberToSubCoordinatorRequest_InitMessage, cgi *ConsumerGroupInstance) {
	c.membersLock.Lock()
	defer c.membersLock.Unlock()
	tcg := c.GetTopicConsumerGroups(initMessage.Topic, false)
	if tcg == nil {
		return
	}
	cg, _ := tcg.ConsumerGroups.Get(initMessage.ConsumerGroup)
	if cg == nil {
		return
	}
	if current, _ := cg.ConsumerGroupInstances.Get(initMessage.ConsumerGroupInstanceId); current != cgi {
		return
	}
	close(cgi.left)
	cg.ConsumerGroupInstances.Remove(initMessage.ConsumerGroupInstanceId)
	cg.Market.RemoveConsumerInstance(cgi.InstanceId)
	if cg.ConsumerGroupInstances.Count() == 0 {
		tcg.ConsumerGroups.Remove(initMessage.ConsumerGroup)
		cg.Shutdown()
	}
	if tcg.ConsumerGroups.Count() == 0 {
		c.RemoveTopic(initMessage.Topic)
	}
}

func (c *SubCoordinator) OnPartitionChange(topic *schema_pb.Topic, assignments []*mq_pb.BrokerPartitionAssignment) {
	tcg, _ := c.TopicSubscribers.Get(toTopicName(topic))
	if tcg == nil {
		return
	}
	for _, cg := range tcg.ConsumerGroups.Items() {
		cg.OnPartitionListChange(assignments)
	}
}
