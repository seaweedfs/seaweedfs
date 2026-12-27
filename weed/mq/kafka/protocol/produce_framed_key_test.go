package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// keyCapture keeps the last record produced
type keyCapture struct {
	FastMockHandler
	key, data []byte
}

// no broker address: the gateway registers topic schemas with brokers, which a test must not reach
func (c *keyCapture) GetBrokerAddresses() []string { return nil }

func (c *keyCapture) ProduceRecord(_ context.Context, _ string, _ int32, key, value []byte) (int64, error) {
	c.key, c.data = key, value
	return 0, nil
}

func (c *keyCapture) ProduceRecordValue(_ context.Context, _ string, _ int32, key, value []byte) (int64, error) {
	c.key, c.data = key, value
	return 0, nil
}

// A framed key is stored as it was produced, so Fetch returns its bytes, also from a gateway that
// has not seen its schema. A record key's fields are columns of the record; a "string" key has none.
// A tombstone stays a null value.
func TestProduceKeepsFramedKeys(t *testing.T) {
	schemas := map[string]string{
		"1": `{"type":"record","name":"K","fields":[{"name":"id","type":"int"}]}`,
		"2": `{"type":"record","name":"V","fields":[{"name":"name","type":"string"}]}`,
		"3": `"string"`,
		"4": `"long"`,
	}
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/subjects" {
			w.Write([]byte("[]"))
		} else if schema, found := schemas[strings.TrimPrefix(r.URL.Path, "/schemas/ids/")]; found {
			json.NewEncoder(w).Encode(map[string]string{"schema": schema})
		} else {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	gateway := func(mq *keyCapture) *Handler {
		h := NewTestHandlerWithMock(mq)
		t.Cleanup(h.groupCoordinator.Close)
		if err := h.EnableSchemaManagement(schema.ManagerConfig{RegistryURL: registry.URL}); err != nil {
			t.Fatal(err)
		}
		return h
	}

	// Confluent framing: magic byte, schema ID, Avro
	recordKey := []byte{0, 0, 0, 0, 1, 14}     // K{id: 7}
	value := []byte{0, 0, 0, 0, 2, 2, 'a'}     // V{name: "a"}
	stringKey := []byte{0, 0, 0, 0, 3, 2, 'k'} // "k"
	longKey := []byte{0, 0, 0, 0, 4, 14}       // 7
	for _, tc := range []struct {
		name       string
		key, value []byte
		columns    []string
	}{
		{"record key", recordKey, value, []string{"key_id", "name"}},
		{"string key", stringKey, value, []string{"name"}},
		{"long key", longKey, value, []string{"name"}},
		{"record key of a tombstone", recordKey, nil, nil},
	} {
		stored := &keyCapture{}
		if _, err := gateway(stored).produceSchemaBasedRecord(context.Background(), "events", 0, tc.key, tc.value); err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		restarted := gateway(stored)
		restarted.isSchematizedTopic("events") // as Fetch does first
		if got := restarted.decodeRecordValueToKafkaMessage("events", stored.key); !bytes.Equal(got, tc.key) {
			t.Errorf("%s: fetched key %q, produced %q", tc.name, got, tc.key)
		}
		if (stored.data == nil) != (tc.value == nil) {
			t.Errorf("%s: stored value %q, produced %q", tc.name, stored.data, tc.value)
		}
		record := &schema_pb.RecordValue{}
		if err := proto.Unmarshal(stored.data, record); err != nil {
			t.Fatalf("%s: stored record: %v", tc.name, err)
		}
		if columns := slices.Sorted(maps.Keys(record.Fields)); !slices.Equal(columns, tc.columns) {
			t.Errorf("%s: columns %v, want %v", tc.name, columns, tc.columns)
		}
	}
}
