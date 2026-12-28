package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/linkedin/goavro/v2"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

type recordValueHandler struct {
	FastMockHandler
	stored []byte
}

func (h *recordValueHandler) ProduceRecords(_ context.Context, _ string, _ int32, records []*mq_pb.DataMessage) (int64, error) {
	h.stored = records[len(records)-1].Value
	return 0, nil
}

func (h *recordValueHandler) GetBrokerAddresses() []string { return nil }

// Protobuf of the client's own can parse as a record with an unset value: here a message whose
// first field is a message with a string. A topic without a schema keeps its bytes.
func TestFetchKeepsProtobufThatParsesAsARecord(t *testing.T) {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/subjects" {
			w.Write([]byte("[]"))
		} else {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	// {1: {1: "bob"}}
	message := []byte{0x0a, 0x05, 0x0a, 0x03, 'b', 'o', 'b'}
	if got := h.decodeRecordValueToKafkaMessage("raw", message, false, func() bool { return h.hasValueSchema("raw") }); !bytes.Equal(got, message) {
		t.Errorf("fetched %q, want %x", got, message)
	}
}

// storedRecord is a record as the broker hands it to Fetch
type storedRecord struct{ value []byte }

func (r storedRecord) GetKey() []byte      { return nil }
func (r storedRecord) GetValue() []byte    { return r.value }
func (r storedRecord) GetTimestamp() int64 { return 0 }
func (r storedRecord) GetOffset() int64    { return 0 }

// Whether a topic has a schema is asked once for a batch of such messages: a registry that does not
// answer costs its timeout each time, and its errors are not cached.
func TestFetchAsksOncePerBatchForASchema(t *testing.T) {
	var asked atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/subjects" {
			w.Write([]byte("[]"))
			return
		}
		asked.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	message := []byte{0x0a, 0x05, 0x0a, 0x03, 'b', 'o', 'b'}
	records := []integration.SMQRecord{storedRecord{message}, storedRecord{message}, storedRecord{message}}
	for name, batch := range map[string]func() []byte{
		"batch":       func() []byte { return h.constructRecordBatchFromSMQ("raw", 0, records) },
		"multi-batch": func() []byte { return NewMultiBatchFetcher(h).constructSingleRecordBatch("raw", 0, records) },
	} {
		asked.Store(0)
		if got := bytes.Count(batch(), message); got != len(records) || asked.Load() != 1 {
			t.Errorf("%s: %d of %d messages as produced, registry asked %d times, want once", name, got, len(records), asked.Load())
		}
	}
}

// A record with a null field is stored with an unset value, which fetch must still recognize as
// a stored record and encode again.
func TestFetchEncodesRecordsWithNulls(t *testing.T) {
	const avro = `{"type":"record","name":"R","fields":[{"name":"note","type":["null","string"]}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte("[]"))
		case "/schemas/ids/1":
			json.NewEncoder(w).Encode(map[string]string{"schema": avro})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)

	stored := &recordValueHandler{}
	h := NewTestHandlerWithMock(stored)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}

	codec, err := goavro.NewCodec(avro)
	if err != nil {
		t.Fatal(err)
	}
	// Confluent framing: magic byte, schema ID 1, then the Avro record
	message, err := codec.BinaryFromNative([]byte{0, 0, 0, 0, 1}, map[string]interface{}{"note": nil})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.produceToSeaweedMQ(context.Background(), "events", 0, []struct{ Key, Value []byte }{{Value: message}}); err != nil {
		t.Fatal(err)
	}
	if got := h.decodeRecordValueToKafkaMessage("events", stored.stored, false, func() bool { return h.hasValueSchema("events") }); !bytes.Equal(got, message) {
		t.Fatalf("fetched %q, produced %q", got, message)
	}
}

type keyedRecord struct {
	storedRecord
	key []byte
}

func (r keyedRecord) GetKey() []byte { return r.key }

// A topic whose values have a schema can still have keys of the client's own: such a key that
// parses as a record with an unset value keeps its bytes.
func TestFetchKeepsProtobufKeysOfATopicWithAValueSchema(t *testing.T) {
	const avro = `{"type":"record","name":"R","fields":[{"name":"note","type":["null","string"]}]}`
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects":
			w.Write([]byte(`["events-value"]`))
		case "/subjects/events-value/versions/latest":
			json.NewEncoder(w).Encode(map[string]interface{}{"subject": "events-value", "id": 1, "version": 1, "schema": avro})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
		t.Fatal(err)
	}
	key := []byte{0x0a, 0x05, 0x0a, 0x03, 'b', 'o', 'b'}
	records := []integration.SMQRecord{keyedRecord{storedRecord{[]byte("v")}, key}}
	for name, batch := range map[string]func() []byte{
		"batch":       func() []byte { return h.constructRecordBatchFromSMQ("events", 0, records) },
		"multi-batch": func() []byte { return NewMultiBatchFetcher(h).constructSingleRecordBatch("events", 0, records) },
	} {
		if !bytes.Contains(batch(), key) {
			t.Errorf("%s: key %x not fetched as produced", name, key)
		}
	}
}
