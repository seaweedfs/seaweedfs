package protocol

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

type noStoreTopicHandler struct {
	FastMockHandler
	t *testing.T
}

func (h *noStoreTopicHandler) TopicExists(string) bool { return true }

func (h *noStoreTopicHandler) ProduceRecords(context.Context, string, int32, []*mq_pb.DataMessage) (int64, error) {
	h.t.Fatal("stored a record from a record set that is not a record batch")
	return 0, nil
}

// legacyMessageSet is one magic 1 message: offset, size, crc, magic, attributes, timestamp, null key, 5-byte value.
func legacyMessageSet() []byte {
	messageSet := binary.BigEndian.AppendUint64(nil, 0)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 27)
	messageSet = append(messageSet, 0, 0, 0, 0, 1, 0)
	messageSet = binary.BigEndian.AppendUint64(messageSet, 0)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 0xFFFFFFFF)
	messageSet = binary.BigEndian.AppendUint32(messageSet, 5)
	return append(messageSet, "hello"...)
}

func produceRequest(apiVersion uint16, topic string, partition uint32, recordSet []byte) []byte {
	var request []byte
	if apiVersion >= 3 {
		request = binary.BigEndian.AppendUint16(request, 0xFFFF) // transactional_id
	}
	request = binary.BigEndian.AppendUint16(request, 1) // acks
	request = binary.BigEndian.AppendUint32(request, 1000)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
	request = append(request, topic...)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint32(request, partition)
	request = binary.BigEndian.AppendUint32(request, uint32(len(recordSet)))
	return append(request, recordSet...)
}

func produceErrorCodeAt(t *testing.T, h *Handler, apiVersion uint16, recordSet []byte) int16 {
	const topic = "events"
	response, err := h.handleProduce(context.Background(), 1, apiVersion, produceRequest(apiVersion, topic, 4, recordSet))
	if err != nil {
		t.Fatalf("v%d: %v", apiVersion, err)
	}
	want := 4 + 2 + len(topic) + 4 + 4 + 2 + 8 // topics, name, partitions, partition, error, base offset
	if apiVersion >= 2 {
		want += 8 // log_append_time
	}
	if apiVersion >= 5 {
		want += 8 // log_start_offset
	}
	if apiVersion >= 1 {
		want += 4 // throttle_time_ms
	}
	if len(response) != want {
		t.Fatalf("v%d: response is %d bytes, want %d", apiVersion, len(response), want)
	}
	at := 4 + 2 + len(topic) + 4
	if partition := binary.BigEndian.Uint32(response[at:]); partition != 4 {
		t.Fatalf("v%d: partition %d, want 4", apiVersion, partition)
	}
	return int16(binary.BigEndian.Uint16(response[at+4:]))
}

// Produce v0-v2 carry legacy message sets (magic 0/1); each partition gets UNSUPPORTED_VERSION
// in the response layout of the request's own version.
func TestProduceRefusesLegacyMessageSetVersions(t *testing.T) {
	h := &Handler{seaweedMQHandler: &noStoreTopicHandler{t: t}}
	for v := uint16(0); v <= 2; v++ {
		if code := produceErrorCodeAt(t, h, v, legacyMessageSet()); code != ErrorCodeUnsupportedVersion {
			t.Fatalf("v%d: error code %d, want UNSUPPORTED_VERSION", v, code)
		}
	}
}

// OffsetCommit v0 and v1 lay their requests out differently from v2, the layout the gateway reads, so
// they are neither advertised nor accepted.
func TestOffsetCommitOffersOnlyTheLayoutItReads(t *testing.T) {
	h := &Handler{}
	for v := uint16(0); v <= 3; v++ {
		if err := h.validateAPIVersion(uint16(APIKeyOffsetCommit), v); (err == nil) != (v == 2) {
			t.Errorf("OffsetCommit v%d: %v", v, err)
		}
	}
	var advertised []ApiKeyInfo
	for _, api := range SupportedApiKeys {
		if api.ApiKey == APIKeyOffsetCommit {
			advertised = append(advertised, api)
		}
	}
	if !slices.Equal(advertised, []ApiKeyInfo{{APIKeyOffsetCommit, 2, 2}}) {
		t.Errorf("OffsetCommit advertised as %v, want only v2", advertised)
	}
}

func TestProduceRefusesRecordSetShorterThanBatchHeader(t *testing.T) {
	h := &Handler{seaweedMQHandler: &noStoreTopicHandler{t: t}}
	for _, recordSet := range [][]byte{legacyMessageSet(), make([]byte, 60)} {
		if code := produceErrorCodeAt(t, h, 7, recordSet); code != 87 {
			t.Fatalf("%d-byte record set: error code %d, want INVALID_RECORD", len(recordSet), code)
		}
	}
}

// oneRecordBatch is a magic 2 batch holding one record with a null key and the value "hello".
func oneRecordBatch() []byte {
	record := []byte{0, 0, 0, 1, 10, 'h', 'e', 'l', 'l', 'o', 0}
	batch := binary.BigEndian.AppendUint64(nil, 0)
	batch = binary.BigEndian.AppendUint32(batch, uint32(49+1+len(record)))
	batch = append(batch, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	batch = append(batch, make([]byte, 16)...)
	batch = append(batch, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
	batch = binary.BigEndian.AppendUint32(batch, 1)
	batch = append(batch, byte(len(record)<<1))
	batch = append(batch, record...)
	binary.BigEndian.PutUint32(batch[17:], crc32.Checksum(batch[21:], crc32.MakeTable(crc32.Castagnoli)))
	return batch
}

type storingTopicHandler struct {
	FastMockHandler
	values []string
}

func (h *storingTopicHandler) TopicExists(string) bool { return true }

func (h *storingTopicHandler) ProduceRecords(_ context.Context, _ string, _ int32, records []*mq_pb.DataMessage) (int64, error) {
	for _, record := range records {
		h.values = append(h.values, string(record.Value))
	}
	return 0, nil
}

func TestProduceRefusesRecordBatchWithWrongCRC(t *testing.T) {
	stored := &storingTopicHandler{}
	if code := produceErrorCodeAt(t, &Handler{seaweedMQHandler: stored}, 7, oneRecordBatch()); code != 0 || len(stored.values) != 1 || stored.values[0] != "hello" {
		t.Fatalf("valid batch: error code %d, stored %q", code, stored.values)
	}
	corrupted := oneRecordBatch()
	corrupted[len(corrupted)-2] ^= 0xFF
	if code := produceErrorCodeAt(t, &Handler{seaweedMQHandler: &noStoreTopicHandler{t: t}}, 7, corrupted); code != 87 {
		t.Fatalf("batch with a wrong CRC: error code %d, want INVALID_RECORD", code)
	}
}

// A body that ends before the topics and partitions it counts gets an error, and none of its
// partitions is stored, not even those that arrived complete before the cut.
func TestProduceRefusesTruncatedRequest(t *testing.T) {
	batch := oneRecordBatch()
	request := produceRequest(7, "events", 4, batch)
	headerEnd := len(request) - len(batch) - 8
	extraTopic := append([]byte(nil), request...)
	binary.BigEndian.PutUint32(extraTopic[2+2+4:], 2)
	extraPartition := append([]byte(nil), request...)
	binary.BigEndian.PutUint32(extraPartition[headerEnd-4:], 2)
	for name, body := range map[string][]byte{
		"record set":       request[:len(request)-1],
		"partition header": request[:headerEnd+4],
		"partition list":   request[:headerEnd],
		"second partition": extraPartition,
		"second topic":     extraTopic,
	} {
		stored := &storingTopicHandler{}
		if _, err := (&Handler{seaweedMQHandler: stored}).handleProduce(context.Background(), 1, 7, body); err == nil {
			t.Errorf("%s cut short: no error", name)
		}
		if len(stored.values) != 0 {
			t.Errorf("%s cut short: stored %q", name, stored.values)
		}
	}
}
