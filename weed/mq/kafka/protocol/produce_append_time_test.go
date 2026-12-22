package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"
)

type existingTopicHandler struct{ FastMockHandler }

func (h *existingTopicHandler) TopicExists(string) bool { return true }

// Clients take log_append_time as the message's timestamp, which Kafka counts in milliseconds.
func TestProduceAppendTimeIsInMilliseconds(t *testing.T) {
	const topic = "events"
	h := &Handler{seaweedMQHandler: &existingTopicHandler{}}
	request := binary.BigEndian.AppendUint16(nil, 0xFFFF) // transactional_id
	request = binary.BigEndian.AppendUint16(request, 0xFFFF)
	request = binary.BigEndian.AppendUint32(request, 1000)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
	request = append(request, topic...)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint32(request, 0) // partition
	request = binary.BigEndian.AppendUint32(request, 0) // no records

	before := time.Now().UnixMilli()
	response, err := h.handleProduceV2Plus(context.Background(), 1, 7, request)
	if err != nil {
		t.Fatal(err)
	}
	// after the topic: partition count(4) partition(4) error(2) base offset(8)
	at := bytes.Index(response, []byte(topic)) + len(topic) + 18
	if got := int64(binary.BigEndian.Uint64(response[at:])); got < before || got > time.Now().UnixMilli() {
		t.Fatalf("got append time %d, want milliseconds around %d", got, before)
	}
}
