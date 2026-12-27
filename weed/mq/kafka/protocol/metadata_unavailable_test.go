package protocol

import (
	"context"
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
	known     bool
}

func (h *unavailableMQHandler) TopicExists(string) bool         { return h.exists }
func (h *unavailableMQHandler) CreateTopic(string, int32) error { return h.createErr }
func (h *unavailableMQHandler) GetTopicInfo(name string) (*integration.KafkaTopicInfo, bool) {
	if h.known {
		return &integration.KafkaTopicInfo{Name: name, Partitions: 3}, true
	}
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
		{"existing topic refused", &unavailableMQHandler{createErr: fmt.Errorf("Schema Registry unavailable"), known: true}, []int16{ErrorCodeLeaderNotAvailable}},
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

// offsetErrorMQHandler cannot look up offsets.
type offsetErrorMQHandler struct {
	FastMockHandler
	err error
}

func (h *offsetErrorMQHandler) GetEarliestOffset(string, int32) (int64, error) { return 0, h.err }
func (h *offsetErrorMQHandler) GetLatestOffset(string, int32) (int64, error)   { return 0, h.err }

func TestListOffsetsWithoutABroker(t *testing.T) {
	for _, lookupErr := range []error{
		fmt.Errorf("lookup: %w", status.Error(codes.Unavailable, "connection refused")),
		fmt.Errorf("failed to list topic versions: filer unreachable"),
	} {
		testListOffsetsLookupError(t, lookupErr)
	}
}

func testListOffsetsLookupError(t *testing.T, lookupErr error) {
	h := &Handler{seaweedMQHandler: &offsetErrorMQHandler{err: lookupErr}}
	for _, timestamp := range []int64{-2, -1, 1000} {
		request := binary.BigEndian.AppendUint32(nil, 0) // replica_id
		request = binary.BigEndian.AppendUint32(request, 1)
		request = binary.BigEndian.AppendUint16(request, uint16(len("events")))
		request = append(request, "events"...)
		request = binary.BigEndian.AppendUint32(request, 1)
		request = binary.BigEndian.AppendUint32(request, 0) // partition
		request = binary.BigEndian.AppendUint64(request, uint64(timestamp))
		response, err := h.handleListOffsets(context.Background(), 1, 1, request)
		if err != nil {
			t.Fatal(err)
		}
		// The partition is last: error(2) timestamp(8) offset(8)
		partition := response[len(response)-18:]
		if got := int16(binary.BigEndian.Uint16(partition)); got != ErrorCodeNotLeaderOrFollower {
			t.Errorf("%v, timestamp %d: got error %d, want NOT_LEADER_OR_FOLLOWER", lookupErr, timestamp, got)
		}
		if got := int64(binary.BigEndian.Uint64(partition[10:])); got != -1 {
			t.Errorf("%v, timestamp %d: got offset %d, want -1", lookupErr, timestamp, got)
		}
	}
}
