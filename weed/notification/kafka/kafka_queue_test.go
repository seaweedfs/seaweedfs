package kafka

import (
	"testing"

	"github.com/Shopify/sarama/mocks"
	"github.com/seaweedfs/seaweedfs/weed/notification"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestSendMessageFiltersByPathAndType(t *testing.T) {
	config := util.GetViper()
	config.Set("kafka_filter_test.event_types", []string{"create"})
	config.Set("kafka_filter_test.path_prefixes", []string{"/data/"})
	// the producer reports a message that it does not expect, and one that is missing at Close
	producer := mocks.NewAsyncProducer(t, nil)
	producer.ExpectInputAndSucceed()
	q := &KafkaQueue{topic: "events", producer: producer, filter: notification.LoadEventFilter(config, "kafka_filter_test.")}

	entry := &filer_pb.Entry{Name: "a.txt"}
	for key, event := range map[string]*filer_pb.EventNotification{
		"/data/a.txt":       {NewEntry: entry, NewParentPath: "/data"},
		"/data/deleted.txt": {OldEntry: entry},
		"/other/a.txt":      {NewEntry: entry, NewParentPath: "/other"},
	} {
		if err := q.SendMessage(key, event); err != nil {
			t.Errorf("%s: %v", key, err)
		}
	}
	if err := producer.Close(); err != nil {
		t.Error(err)
	}
}
