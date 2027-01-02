package sub

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/IBM/sarama"
	kafkanotif "github.com/seaweedfs/seaweedfs/weed/notification/kafka"
)

// startKafka serves one partition that holds only message 100, and answers the
// first fetches with fetches.
func startKafka(t *testing.T, oldestAtStart int64, fetches ...any) *sarama.MockBroker {
	broker := sarama.NewMockBroker(t, 1)
	t.Cleanup(broker.Close)
	offsets := func(oldest int64) *sarama.MockOffsetResponse {
		return sarama.NewMockOffsetResponse(t).
			SetOffset("topic", 0, sarama.OffsetOldest, oldest).
			SetOffset("topic", 0, sarama.OffsetNewest, 101)
	}
	messages := sarama.NewMockFetchResponse(t, 1).
		SetMessageWithKey("topic", 0, 100, sarama.StringEncoder("/a"), sarama.StringEncoder("")).
		SetHighWaterMark("topic", 0, 101)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: 1, MaxVersion: 11}, // fetch
			{ApiKey: 2, MaxVersion: 1},  // list offsets
			{ApiKey: 3, MaxVersion: 7},  // metadata
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader("topic", 0, broker.BrokerID()),
		// a consumer asks for the newest and the oldest offset when it starts
		"OffsetRequest": sarama.NewMockSequence(offsets(oldestAtStart), offsets(oldestAtStart), offsets(100)),
		"FetchRequest":  sarama.NewMockSequence(append(fetches, messages)...),
	})
	return broker
}

func TestKafkaInputResumesAfterDeletedMessages(t *testing.T) {
	gone := &sarama.FetchResponse{Version: 11}
	gone.AddError("topic", 0, sarama.ErrOffsetOutOfRange)
	for name, broker := range map[string]*sarama.MockBroker{
		"deleted before the start": startKafka(t, 100),
		"deleted while consuming":  startKafka(t, 1, gone),
	} {
		t.Run(name, func(t *testing.T) {
			offsetFile := filepath.Join(t.TempDir(), "offset")
			if err := os.WriteFile(offsetFile, []byte(`{"topic":"topic","partitionOffsets":{"0":5}}`), 0644); err != nil {
				t.Fatal(err)
			}
			input := &KafkaInput{}
			if err := input.initialize([]string{broker.Addr()}, "topic", offsetFile, 3600, kafkanotif.SASLTLSConfig{}); err != nil {
				t.Fatal(err)
			}
			select {
			case msg := <-input.messageChan:
				if msg == nil || msg.Offset != 100 {
					t.Fatalf("received %+v, want the message at offset 100", msg)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("no message")
			}
		})
	}
}
