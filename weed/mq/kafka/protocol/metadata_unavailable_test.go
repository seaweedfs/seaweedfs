package protocol

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unavailableMQHandler is a gateway whose brokers do not answer.
type unavailableMQHandler struct {
	FastMockHandler
	exists    bool
	createErr error
}

func (h *unavailableMQHandler) TopicExists(string) bool         { return h.exists }
func (h *unavailableMQHandler) CreateTopic(string, int32) error { return h.createErr }
func (h *unavailableMQHandler) GetTopicInfo(string) (*integration.KafkaTopicInfo, bool) {
	return nil, false
}

func TestMetadataTopicsWithoutABroker(t *testing.T) {
	unavailable := fmt.Errorf("configure topic with broker: %w", status.Error(codes.Unavailable, "connection refused"))
	for _, tc := range []struct {
		name      string
		mq        *unavailableMQHandler
		wantError []int16
	}{
		{"topic known, partitions not", &unavailableMQHandler{exists: true}, []int16{ErrorCodeLeaderNotAvailable}},
		{"existence unknown", &unavailableMQHandler{createErr: unavailable}, []int16{ErrorCodeLeaderNotAvailable}},
		{"topic refused", &unavailableMQHandler{createErr: fmt.Errorf("no schema")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topics := (&Handler{seaweedMQHandler: tc.mq}).metadataTopics([]string{"events"})
			if len(topics) != len(tc.wantError) {
				t.Fatalf("got topics %+v, want %d", topics, len(tc.wantError))
			}
			for i, topic := range topics {
				if topic.errorCode != tc.wantError[i] || topic.partitions != 0 {
					t.Fatalf("got %+v, want error %d and no partitions", topic, tc.wantError[i])
				}
			}
		})
	}
}

// Every Metadata version ends with the topics, so the error and the empty partition array sit at a fixed distance from the end.
func TestMetadataVersionsReportLeaderNotAvailable(t *testing.T) {
	const topic = "events"
	h := &Handler{seaweedMQHandler: &unavailableMQHandler{exists: true}}
	request := binary.BigEndian.AppendUint32(nil, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
	request = append(request, topic...)
	for version, afterName := range map[uint16]int{0: 4, 1: 5, 2: 5, 3: 5, 4: 5, 5: 5, 7: 5} {
		response, err := h.handleMetadata(1, version, request)
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		nameEnd := len(response) - afterName
		errorAt := nameEnd - len(topic) - 4
		if errorAt < 0 || string(response[nameEnd-len(topic):nameEnd]) != topic {
			t.Fatalf("v%d: topic not where expected in %x", version, response)
		}
		if got := int16(binary.BigEndian.Uint16(response[errorAt:])); got != ErrorCodeLeaderNotAvailable {
			t.Errorf("v%d: got error %d, want LEADER_NOT_AVAILABLE", version, got)
		}
	}
}
