package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/linkedin/goavro/v2"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
)

type recordValueHandler struct {
	FastMockHandler
	stored []byte
}

func (h *recordValueHandler) ProduceRecordValue(_ context.Context, _ string, _ int32, _, value []byte) (int64, error) {
	h.stored = value
	return 0, nil
}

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
	if got := h.decodeRecordValueToKafkaMessage("raw", message); !bytes.Equal(got, message) {
		t.Errorf("fetched %q, want %x", got, message)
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
	if _, err := h.produceSchemaBasedRecord(context.Background(), "events", 0, nil, message); err != nil {
		t.Fatal(err)
	}
	if got := h.decodeRecordValueToKafkaMessage("events", stored.stored); !bytes.Equal(got, message) {
		t.Fatalf("fetched %q, produced %q", got, message)
	}
}
