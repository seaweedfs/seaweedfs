package protocol

import (
	"context"
	"encoding/binary"
	"testing"
)

type noStoreTopicHandler struct {
	FastMockHandler
	t *testing.T
}

func (h *noStoreTopicHandler) TopicExists(string) bool { return true }

func (h *noStoreTopicHandler) ProduceRecord(context.Context, string, int32, []byte, []byte) (int64, error) {
	h.t.Fatal("stored a record from a legacy message set")
	return 0, nil
}

// Produce v0-v2 carry legacy message sets (magic 0/1); each partition gets UNSUPPORTED_VERSION
// in the response layout of the request's own version.
func TestProduceRefusesLegacyMessageSetVersions(t *testing.T) {
	const topic = "events"
	h := &Handler{seaweedMQHandler: &noStoreTopicHandler{t: t}}
	// magic 1 message: offset, size, crc, magic, attributes, timestamp, null key, 5-byte value
	messageSet := binary.BigEndian.AppendUint64(nil, 0)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 27)
	messageSet = append(messageSet, 0, 0, 0, 0, 1, 0)
	messageSet = binary.BigEndian.AppendUint64(messageSet, 0)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 0xFFFFFFFF)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 5)
	messageSet = append(messageSet, "hello"...)

	for v := uint16(0); v <= 2; v++ {
		request := binary.BigEndian.AppendUint16(nil, 1) // acks
		request = binary.BigEndian.AppendUint32(request, 1000)
		request = binary.BigEndian.AppendUint32(request, 1)
		request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
		request = append(request, topic...)
		request = binary.BigEndian.AppendUint32(request, 1)
		request = binary.BigEndian.AppendUint32(request, 4) // partition
		request = binary.BigEndian.AppendUint32(request, uint32(len(messageSet)))
		request = append(request, messageSet...)

		response, err := h.handleProduce(context.Background(), 1, v, request)
		if err != nil {
			t.Fatalf("v%d: %v", v, err)
		}
		want := 4 + 2 + len(topic) + 4 + 4 + 2 + 8 // topics, name, partitions, partition, error, base offset
		if v >= 2 {
			want += 8 // log_append_time
		}
		if v >= 1 {
			want += 4 // throttle_time_ms
		}
		if len(response) != want {
			t.Fatalf("v%d: response is %d bytes, want %d", v, len(response), want)
		}
		at := 4 + 2 + len(topic) + 4
		if partition := binary.BigEndian.Uint32(response[at:]); partition != 4 {
			t.Fatalf("v%d: partition %d, want 4", v, partition)
		}
		if code := int16(binary.BigEndian.Uint16(response[at+4:])); code != ErrorCodeUnsupportedVersion {
			t.Fatalf("v%d: error code %d, want %d", v, code, ErrorCodeUnsupportedVersion)
		}
	}
}
