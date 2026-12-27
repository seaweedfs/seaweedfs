package protocol

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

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
	h := NewTestHandlerWithMock(&FastMockHandler{})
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
		if got := h.decodeRecordValueToKafkaMessage(topic, stored); !bytes.Equal(got, want) {
			t.Errorf("%s: fetched %q, want %q", topic, got, want)
		}
	}
}
