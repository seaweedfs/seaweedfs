package engine

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

type unflushedEntriesBroker struct {
	BrokerClientInterface
	entries []*filer_pb.LogEntry
}

func (b *unflushedEntriesBroker) GetUnflushedMessages(context.Context, string, string, topic.Partition, int64) ([]*filer_pb.LogEntry, error) {
	return b.entries, nil
}

// A query sees the messages compaction keeps: only a close marker, an entry
// with neither key nor value, is left out.
func TestScanSkipsOnlyCloseMarkers(t *testing.T) {
	// a JSON string whose bytes parse as a DataMessage carrying a Ctrl
	jsonString := []byte(`" ` + strings.Repeat("h1", 15) + `h"`)
	hms := &HybridMessageScanner{
		brokerClient: &unflushedEntriesBroker{entries: []*filer_pb.LogEntry{
			{TsNs: 1, Data: []byte("keyless")},
			{TsNs: 2, Key: []byte("tombstone")},
			{TsNs: 3, Key: []byte("json"), Data: jsonString},
			{TsNs: 4},
			{TsNs: 5, Key: []byte("k"), Data: []byte("v")},
		}},
		topic: topic.Topic{Namespace: "ns", Name: "t"},
		recordSchema: &schema_pb.RecordType{Fields: []*schema_pb.Field{
			{Name: SW_COLUMN_NAME_VALUE, Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_BYTES}}},
		}},
	}
	results, _, err := hms.scanUnflushedDataWithStats(context.Background(), topic.Partition{}, HybridScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, r := range results {
		got = append(got, r.Timestamp)
	}
	if want := []int64{1, 2, 3, 5}; !slices.Equal(got, want) {
		t.Errorf("scanned messages at %v, want %v", got, want)
	}
}
