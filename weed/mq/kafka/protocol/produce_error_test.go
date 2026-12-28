package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestProduceErrorCodeAsksClientToRetryOnLostLeader(t *testing.T) {
	lostLeader := fmt.Errorf("failed to publish to SeaweedMQ: %w",
		fmt.Errorf("%w: failed to receive ack: connection reset", integration.ErrNotLeaderOrFollower))
	if got := produceErrorCode(lostLeader); got != uint16(ErrorCodeNotLeaderOrFollower) {
		t.Fatalf("lost leader mapped to %d, want NOT_LEADER_OR_FOLLOWER", got)
	}
	if got := produceErrorCode(errors.New("failed to marshal record")); got != 0xFFFF {
		t.Fatalf("other errors mapped to %d, want UNKNOWN_SERVER_ERROR", got)
	}
}

// A framed key does not turn a plain value into the key's fields: both come back as produced, also
// from a gateway that has not seen the topic's value schema.
func TestProduceKeepsPlainValuesUnderFramedKeys(t *testing.T) {
	schemas := map[string]string{
		"1": `{"type":"record","name":"K","fields":[{"name":"id","type":"int"}]}`,
		"2": `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`,
		"3": `"long"`,
	}
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/subjects" {
			w.Write([]byte("[]"))
		} else if r.URL.Path == "/subjects/events-value/versions/latest" {
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": schemas["2"]})
		} else if schema, found := schemas[strings.TrimPrefix(r.URL.Path, "/schemas/ids/")]; found {
			json.NewEncoder(w).Encode(map[string]string{"schema": schema})
		} else {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	gateway := func(stored *storingHandler) *Handler {
		h := NewTestHandlerWithMock(stored)
		if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
			t.Fatal(err)
		}
		return h
	}
	stored := &storingHandler{}
	h := gateway(stored)

	// Confluent framing: magic byte, schema ID, Avro
	recordKey := []byte{0, 0, 0, 0, 1, 14} // K{id: 7}
	longKey := []byte{0, 0, 0, 0, 3, 14}   // 7
	framedValue := []byte{0, 0, 0, 0, 2, 2, 'a'}
	// another record first, so the topic has a value schema
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{{recordKey, framedValue}}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		key, value []byte
	}{
		{"string value", recordKey, []byte("hello")},
		{"LongSerializer value", recordKey, binary.BigEndian.AppendUint64(nil, 7)},
		{"key of a schema that is not a record", longKey, []byte("hello")},
		{"empty value", recordKey, []byte{}},
	} {
		if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{{tc.key, tc.value}}); err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		for _, fetching := range []*Handler{h, gateway(stored)} {
			fetching.isSchematizedTopic("events") // as Fetch does first
			key := fetching.decodeRecordValueToKafkaMessage("events", stored.key, true, func() bool { return fetching.hasKeySchema("events") })
			value := fetching.decodeRecordValueToKafkaMessage("events", stored.value, false, func() bool { return fetching.hasValueSchema("events") })
			// bytes.Equal takes an empty value for a null one, which is a tombstone
			if !bytes.Equal(key, tc.key) || !bytes.Equal(value, tc.value) || (value == nil) != (tc.value == nil) {
				t.Errorf("%s: fetched %q=%q (null: %v), produced %q=%q", tc.name, key, value, value == nil, tc.key, tc.value)
			}
		}
	}
}

func TestProduceWithoutABrokerAsksClientToRetry(t *testing.T) {
	const topic = "events"
	for _, tc := range []struct {
		name      string
		createErr error
		want      int16
	}{
		{"no broker", fmt.Errorf("configure topic with broker: %w", status.Error(codes.Unavailable, "connection refused")), ErrorCodeNotLeaderOrFollower},
		{"topic refused", errors.New("no schema"), ErrorCodeUnknownTopicOrPartition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{seaweedMQHandler: &unavailableMQHandler{createErr: tc.createErr}}
			request := binary.BigEndian.AppendUint16(nil, 0xFFFF) // transactional_id
			request = binary.BigEndian.AppendUint16(request, 0xFFFF)
			request = binary.BigEndian.AppendUint32(request, 1000)
			request = binary.BigEndian.AppendUint32(request, 1)
			request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
			request = append(request, topic...)
			request = binary.BigEndian.AppendUint32(request, 1)
			request = binary.BigEndian.AppendUint32(request, 0) // partition
			request = binary.BigEndian.AppendUint32(request, 0) // no records
			response, err := h.handleProduceV2Plus(context.Background(), 1, 7, request)
			if err != nil {
				t.Fatal(err)
			}
			errorAt := bytes.Index(response, []byte(topic)) + len(topic) + 8 // partition count and id
			if got := int16(binary.BigEndian.Uint16(response[errorAt:])); got != tc.want {
				t.Fatalf("got error %d, want %d", got, tc.want)
			}
		})
	}
}

// storingHandler keeps the last record produced.
type storingHandler struct {
	FastMockHandler
	key, value []byte
}

func (h *storingHandler) ProduceRecords(_ context.Context, _ string, _ int32, records []*mq_pb.DataMessage) (int64, error) {
	last := records[len(records)-1]
	h.key, h.value = last.Key, last.Value
	return 0, nil
}

// GetBrokerAddresses names none, so that no schema is registered with a broker that happens to run here.
func (h *storingHandler) GetBrokerAddresses() []string { return nil }

// Java's LongSerializer writes longs below 2^32 with a leading 0x00 and four zero bytes, which
// with schema management on looks like a frame of schema 0. There is none, so the bytes are kept.
func TestProduceKeepsLongSerializerKeysAndValues(t *testing.T) {
	registry := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(registry.Close)
	manager, err := schema.NewManager(schema.ManagerConfig{RegistryURL: registry.URL})
	if err != nil {
		t.Fatal(err)
	}
	stored := &storingHandler{}
	h := &Handler{seaweedMQHandler: stored, schemaManager: manager, useSchema: true}

	key := binary.BigEndian.AppendUint64(nil, 42)
	value := binary.BigEndian.AppendUint64(nil, 7)
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{{key, value}}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.key, key) || !bytes.Equal(stored.value, value) {
		t.Fatalf("stored %x=%x, want %x=%x", stored.key, stored.value, key, value)
	}
}

// A producer sends a refused batch again as a whole, so none of its records may stay behind.
func TestProduceStoresNothingOfARefusedBatch(t *testing.T) {
	registry := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(registry.Close)
	manager, err := schema.NewManager(schema.ManagerConfig{RegistryURL: registry.URL})
	if err != nil {
		t.Fatal(err)
	}
	stored := &storingTopicHandler{}
	h := &Handler{seaweedMQHandler: stored, schemaManager: manager, useSchema: true}

	unknownSchema := []byte{0, 0, 0, 0, 9, 1}
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{
		{nil, []byte("a")}, {nil, unknownSchema}, {nil, []byte("c")},
	}); err == nil {
		t.Fatal("a value of an unknown schema was accepted")
	}
	if len(stored.values) != 0 {
		t.Fatalf("stored %q of the refused batch", stored.values)
	}
}

// Nor does a refused batch change the schema Fetch frames the topic's stored values with.
func TestProduceKeepsTheTopicSchemaOfARefusedBatch(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/schemas/ids/2", "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&storingHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	h.storeTopicSchemaConfig("events", 1, schema.FormatAvro)

	ofSchema2 := []byte{0, 0, 0, 0, 2, 2, 'a'}
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{
		{nil, ofSchema2}, {nil, []byte{0, 0, 0, 0, 9, 1}},
	}); err == nil {
		t.Fatal("a value of an unknown schema was accepted")
	}
	if config, err := h.getTopicSchemaConfig("events"); err != nil || config.ValueSchemaID != 1 {
		t.Fatalf("topic schema %+v (%v) after a refused batch, want ID 1", config, err)
	}

	ofSchema3 := []byte{0, 0, 0, 0, 3, 2, 'a'}
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{
		{nil, ofSchema2}, {nil, ofSchema3}, {nil, ofSchema3},
	}); err != nil {
		t.Fatal(err)
	}
	if config, err := h.getTopicSchemaConfig("events"); err != nil || config.ValueSchemaID != 3 {
		t.Fatalf("topic schema %+v (%v) after a stored batch, want ID 3", config, err)
	}
}
