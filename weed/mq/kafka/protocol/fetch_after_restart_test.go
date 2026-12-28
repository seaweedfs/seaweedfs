package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// offlineMock is FastMockHandler without a broker address: the gateway registers topic schemas with
// brokers, which a test must not reach
type offlineMock struct {
	FastMockHandler
	brokerLookups atomic.Int32
}

func (m *offlineMock) GetBrokerAddresses() []string {
	m.brokerLookups.Add(1)
	return nil
}

// A gateway that has not seen a produce returns a stored record framed with the topic's latest
// value schema, not as JSON.
func TestFetchFramesValuesAfterRestart(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/events-value/versions/latest", "/subjects/total-value-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&offlineMock{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	stored, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: "a"}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	// Confluent framing: magic byte, schema ID 2, Avro
	want := []byte{0, 0, 0, 0, 2, 2, 'a'}
	for _, topic := range []string{"events", "total-value"} {
		h.isSchematizedTopic(topic) // as Fetch does first
		if got := h.decodeRecordValueToKafkaMessage(topic, stored, false, nil); !bytes.Equal(got, want) {
			t.Errorf("%s: fetched %q, want %q", topic, got, want)
		}
	}
}

// The schema a produce records while the gateway looks up the latest one is kept.
func TestFetchKeepsTheSchemaAProduceRecorded(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	var h *Handler
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/events-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/schemas/ids/2":
			h.storeTopicSchemaConfig("events", 1, schema.FormatAvro) // a produce, during the lookup
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h = NewTestHandlerWithMock(&offlineMock{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}

	h.isSchematizedTopic("events")
	if config, err := h.getTopicSchemaConfig("events"); err != nil || config.ValueSchemaID != 1 {
		t.Errorf("recorded schema %+v (%v), want ID 1", config, err)
	}
}

// A stored key is framed with the topic's key schema, never with its value schema.
func TestFetchFramesKeysWithTheKeySchema(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	const keySchema = `{"type":"record","name":"K","fields":[{"name":"name","type":"string"}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		case "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": keySchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&offlineMock{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	stored, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: "a"}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	h.storeTopicSchemaConfig("events", 2, schema.FormatAvro)
	if got, want := h.decodeRecordValueToKafkaMessage("events", stored, true, nil), []byte(`{"name":"a"}`); !bytes.Equal(got, want) {
		t.Errorf("key fetched as %q without a key schema, want %q", got, want)
	}
	h.storeTopicKeySchemaConfig("events", 3, schema.FormatAvro)
	if got, want := h.decodeRecordValueToKafkaMessage("events", stored, true, nil), []byte{0, 0, 0, 0, 3, 2, 'a'}; !bytes.Equal(got, want) {
		t.Errorf("key fetched as %q, want %q", got, want)
	}
}

// A stored record returned as JSON, such as a key without a key schema, keeps its strings escaped.
func TestFetchReturnsStoredRecordsAsValidJSON(t *testing.T) {
	got := (&Handler{}).recordValueToJSON(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		`na"me`: {Kind: &schema_pb.Value_StringValue{StringValue: `a"b\c`}},
		"raw":   {Kind: &schema_pb.Value_BytesValue{BytesValue: []byte("x\ny")}},
	}})
	var decoded map[string]string
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("record returned as %q, which is not valid JSON: %v", got, err)
	}
	if decoded[`na"me`] != `a"b\c` || decoded["raw"] != "x\ny" {
		t.Errorf("record returned as %q, want the stored strings", got)
	}
}

// A gateway that has not seen a produce frames a stored key with the topic's latest key schema.
func TestFetchFramesKeysAfterRestart(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	const keySchema = `{"type":"record","name":"K","fields":[{"name":"name","type":"string"}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/events-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/subjects/events-key/versions/latest", "/subjects/ids-key/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 3, "schema": keySchema})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		case "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": keySchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&offlineMock{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	stored, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: "a"}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	want := []byte{0, 0, 0, 0, 3, 2, 'a'}
	for _, topic := range []string{"events", "ids"} {
		h.isSchematizedTopic(topic)
		if got := h.decodeRecordValueToKafkaMessage(topic, stored, true, nil); !bytes.Equal(got, want) {
			t.Errorf("%s: key fetched as %q, want %q", topic, got, want)
		}
	}
}

// A Fetch frames a topic named like a subject with that subject's schemas, but never configures the
// topic on the broker.
func TestFetchLeavesSubjectNamedTopicsUnconfigured(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	const keySchema = `{"type":"record","name":"K","fields":[{"name":"name","type":"string"}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/total-value-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/subjects/total-value-key/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 3, "schema": keySchema})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		case "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": keySchema})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	broker := &offlineMock{}
	h := NewTestHandlerWithMock(broker)
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	stored, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: "a"}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	if !h.isSchematizedTopic("total-value") {
		t.Fatal("total-value not taken as schematized")
	}
	if got, want := h.decodeRecordValueToKafkaMessage("total-value", stored, false, nil), []byte{0, 0, 0, 0, 2, 2, 'a'}; !bytes.Equal(got, want) {
		t.Errorf("value fetched as %q, want %q", got, want)
	}
	if got, want := h.decodeRecordValueToKafkaMessage("total-value", stored, true, nil), []byte{0, 0, 0, 0, 3, 2, 'a'}; !bytes.Equal(got, want) {
		t.Errorf("key fetched as %q, want %q", got, want)
	}
	if got := broker.brokerLookups.Load(); got != 0 {
		t.Errorf("fetch went to the broker %d times to configure the topic", got)
	}

	// the first produce after a restart still tries to register its key and value schemas
	h.produceToSeaweedMQ(context.Background(), "total-value", 0, []struct{ Key, Value []byte }{{Key: []byte{0, 0, 0, 0, 3, 2, 'a'}, Value: []byte{0, 0, 0, 0, 2, 2, 'a'}}})
	if got := broker.brokerLookups.Load(); got != 2 {
		t.Errorf("produce made %d attempts to register the key and value schemas, want 2", got)
	}
}

// Fetch asks the registry for a key subject only while the topic has no key schema recorded.
func TestFetchSkipsTheKeySubjectOnceAKeySchemaIsRecorded(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	var keyLookups atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/events-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		case "/subjects/events-key/versions/latest":
			keyLookups.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&offlineMock{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}

	h.storeTopicKeySchemaConfig("events", 3, schema.FormatAvro) // a keyed produce
	h.isSchematizedTopic("events")
	if got := keyLookups.Load(); got != 0 {
		t.Errorf("fetch looked up the key subject %d times with a key schema recorded", got)
	}
}

// Fetch registers the value schema it looked up before it asks for the key subject, so a slow key lookup
// does not hold an older schema back while a produce registers a newer one.
func TestFetchRegistersTheValueSchemaBeforeTheKeyLookup(t *testing.T) {
	const valueSchema = `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`
	broker := &offlineMock{}
	var registeredBefore atomic.Int32
	registeredBefore.Store(-1)
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/subjects/events-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]any{"id": 2, "schema": valueSchema})
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]string{"schema": valueSchema})
		case "/subjects/events-key/versions/latest":
			registeredBefore.Store(broker.brokerLookups.Load())
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(broker)
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}

	h.isSchematizedTopic("events")
	if got := registeredBefore.Load(); got != 1 {
		t.Errorf("%d registration attempts before the key subject lookup, want 1", got)
	}
}
