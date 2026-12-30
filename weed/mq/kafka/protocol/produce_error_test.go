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
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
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

// A Protobuf value comes back framed as its producer framed it: with the Confluent index list naming
// its message (the first, a second top-level one or a nested one), or without one. A gateway that has
// seen no produce writes [0], a key with a list keeps its bytes, and an empty message, which would be
// stored as no value, is refused.
func TestProtobufMessageIndexes(t *testing.T) {
	const proto = `syntax = "proto3"; message First { string name = 1; } message Second { int32 count = 1; message Inner { string tag = 1; } }`
	const deep = `syntax = "proto2"; message Numbers { repeated int32 n = 1; message A {} message B {} message C {} message D {} message E { message F {
		message G {} message H {} message I {} message J {} message K { optional string tag = 1; } } } }`
	const imports = `syntax = "proto3"; import "google/protobuf/timestamp.proto"; message Event { google.protobuf.Timestamp at = 1; }`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": imports, "schemaType": "PROTOBUF"})
		case "/schemas/ids/1":
			json.NewEncoder(w).Encode(map[string]string{"schema": proto, "schemaType": "PROTOBUF"})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": deep, "schemaType": "PROTOBUF"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	stored := &storingHandler{}
	h := NewTestHandlerWithMock(stored)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}

	produce := func(topic string, key, value []byte) error {
		_, err := h.produceToSeaweedMQ(context.Background(), topic, 0, []struct{ Key, Value []byte }{{key, value}})
		return err
	}
	fetchValue := func(topic string) []byte {
		return h.decodeRecordValueToKafkaMessage(topic, stored.value, false, func() bool { return h.hasValueSchema(topic) })
	}

	// magic byte, schema ID, message-index list (a count and the indexes, zigzag; 0 alone for [0])
	frame := func(indexes, message []byte) []byte { return slices.Concat([]byte{0, 0, 0, 0, 1}, indexes, message) }
	first := []byte{0x0a, 1, 'x'} // First{name: "x"}: without a list its first byte reads as a count of 5
	second := []byte{0x08, 7}     // Second{count: 7}
	inner := []byte{0x0a, 1, 'y'} // Second.Inner{tag: "y"}
	for _, tc := range []struct {
		topic          string
		produced, want []byte
	}{
		{"first", frame([]byte{0}, first), frame([]byte{0}, first)},
		{"second", frame([]byte{2, 2}, second), frame([]byte{2, 2}, second)},
		{"nested", frame([]byte{4, 2, 0}, inner), frame([]byte{4, 2, 0}, inner)},
		{"listed-in-full", frame([]byte{2, 0}, first), frame([]byte{0}, first)},
		{"without-a-list", frame(nil, first), frame(nil, first)},
		// a count of 5 and five indexes, which name no message
		{"like-a-list", frame(nil, []byte("\x0a\x0abbbbbbbbbb")), frame(nil, []byte("\x0a\x0abbbbbbbbbb"))},
		// Numbers{n: 0, 0, 1}, which starts with the list of K, but the rest is no message
		{"like-the-list-of-a-message", []byte{0, 0, 0, 0, 2, 8, 0, 8, 0, 8, 1}, []byte{0, 0, 0, 0, 2, 8, 0, 8, 0, 8, 1}},
		// Event{at: {seconds: 7}}, of a schema with an import
		{"imports", []byte{0, 0, 0, 0, 3, 0, 0x0a, 2, 8, 7}, []byte{0, 0, 0, 0, 3, 0, 0x0a, 2, 8, 7}},
		// the topic's producer stops sending a list
		{"second", frame(nil, first), frame(nil, first)},
	} {
		if err := produce(tc.topic, nil, tc.produced); err != nil {
			t.Errorf("%s: %v", tc.topic, err)
			continue
		}
		h.isSchematizedTopic(tc.topic) // as Fetch does first
		if got := fetchValue(tc.topic); !bytes.Equal(got, tc.want) {
			t.Errorf("%s: fetched % x, want % x", tc.topic, got, tc.want)
		}
	}
	// as a restarted gateway knows the topic's schema but has seen no produce
	h.topicSchemaConfigs["unseen"] = &TopicSchemaConfig{ValueSchemaID: 1, ValueSchemaFormat: schema.FormatProtobuf, valueFromRegistry: true}
	if got := fetchValue("unseen"); !bytes.Equal(got, frame([]byte{0}, first)) {
		t.Errorf("with no produce seen: fetched % x, want % x", got, frame([]byte{0}, first))
	}
	if err := produce("unseen", nil, frame(nil, first)); err != nil {
		t.Fatalf("first produce without a list: %v", err)
	}
	if got := fetchValue("unseen"); !bytes.Equal(got, frame(nil, first)) {
		t.Errorf("first produce without a list: fetched % x, want % x", got, frame(nil, first))
	}
	// a framed key, also one with no field set, under a value and under a tombstone
	for _, key := range [][]byte{frame([]byte{2, 2}, second), frame([]byte{2, 2}, nil)} {
		for _, value := range [][]byte{frame([]byte{0}, first), nil} {
			if err := produce("keyed", key, value); err != nil {
				t.Fatalf("framed key: %v", err)
			}
			if got := h.decodeRecordValueToKafkaMessage("keyed", stored.key, true, func() bool { return h.hasKeySchema("keyed") }); !bytes.Equal(got, key) {
				t.Errorf("framed key: fetched % x, want % x", got, key)
			}
			if got := fetchValue("keyed"); !bytes.Equal(got, value) {
				t.Errorf("value under a framed key: fetched % x, want % x", got, value)
			}
		}
	}
	if err := produce("empty", nil, frame([]byte{0}, nil)); err == nil {
		t.Error("an empty message was stored, as no value")
	}
}

// The messages of one schema can differ in the type of a field alone. Each is registered with the
// brokers, once.
func TestRecordTypesAreRegisteredByTheirWholeType(t *testing.T) {
	typeOf := func(scalar schema_pb.ScalarType) *schema_pb.RecordType {
		return &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "value", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: scalar}}}}}
	}
	h := &Handler{}
	number := h.getRecordTypeHash(typeOf(schema_pb.ScalarType_INT32))
	if number == h.getRecordTypeHash(typeOf(schema_pb.ScalarType_STRING)) {
		t.Error("a number and a string of the same name are taken for one type")
	}
	if number != h.getRecordTypeHash(typeOf(schema_pb.ScalarType_INT32)) {
		t.Error("the same type is not recognized")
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
