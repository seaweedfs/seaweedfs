package broker

import (
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/offset"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
)

// BrokerOffsetManager keeps consumer-group positions. Publish offsets are
// assigned by each partition's log buffer.
type BrokerOffsetManager struct {
	consumerGroupStorage offset.ConsumerGroupOffsetStorage
}

func NewBrokerOffsetManagerWithFilerAccessor(filerAccessor *filer_client.FilerClientAccessor) *BrokerOffsetManager {
	return &BrokerOffsetManager{
		consumerGroupStorage: offset.NewFilerConsumerGroupOffsetStorageWithAccessor(filerAccessor),
	}
}

// SaveConsumerGroupOffset saves the committed offset for a consumer group
func (bom *BrokerOffsetManager) SaveConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string, offset int64) error {
	if bom.consumerGroupStorage == nil {
		return fmt.Errorf("consumer group storage not configured")
	}
	return bom.consumerGroupStorage.SaveConsumerGroupOffset(t, p, consumerGroup, offset)
}

// LoadConsumerGroupOffset loads the committed offset for a consumer group
func (bom *BrokerOffsetManager) LoadConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) (int64, error) {
	if bom.consumerGroupStorage == nil {
		return -1, fmt.Errorf("consumer group storage not configured")
	}
	return bom.consumerGroupStorage.LoadConsumerGroupOffset(t, p, consumerGroup)
}

// ListConsumerGroups returns all consumer groups for a topic partition
func (bom *BrokerOffsetManager) ListConsumerGroups(t topic.Topic, p topic.Partition) ([]string, error) {
	if bom.consumerGroupStorage == nil {
		return nil, fmt.Errorf("consumer group storage not configured")
	}
	return bom.consumerGroupStorage.ListConsumerGroups(t, p)
}

// DeleteConsumerGroupOffset removes the offset file for a consumer group
func (bom *BrokerOffsetManager) DeleteConsumerGroupOffset(t topic.Topic, p topic.Partition, consumerGroup string) error {
	if bom.consumerGroupStorage == nil {
		return fmt.Errorf("consumer group storage not configured")
	}
	return bom.consumerGroupStorage.DeleteConsumerGroupOffset(t, p, consumerGroup)
}
