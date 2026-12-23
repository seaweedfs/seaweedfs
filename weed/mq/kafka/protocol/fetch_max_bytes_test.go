package protocol

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
)

// largeRecordMQHandler holds one record of recordSize bytes at offset 0 of every partition.
type largeRecordMQHandler struct {
	FastMockHandler
	recordSize int
}

func (h *largeRecordMQHandler) GetLatestOffset(topic string, partition int32) (int64, error) {
	return 1, nil
}

func (h *largeRecordMQHandler) GetStoredRecords(ctx context.Context, topic string, partition int32, fromOffset int64, maxRecords int) ([]integration.SMQRecord, error) {
	if fromOffset > 0 {
		return nil, nil
	}
	return []integration.SMQRecord{&mockSMQRecord{value: make([]byte, h.recordSize), offset: 0}}, nil
}

// fetchRecordSizes sends a Fetch v4 for partitions 0 and 1 of "events" and returns the records size of each.
func fetchRecordSizes(t *testing.T, recordSize int, maxBytes uint32) []int {
	h := &Handler{seaweedMQHandler: &largeRecordMQHandler{FastMockHandler: FastMockHandler{topics: []string{"events"}}, recordSize: recordSize}}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), connContextKey, &ConnectionContext{ConnectionID: "test"}))
	defer cancel()

	// replica, max wait, min bytes, max bytes, isolation, one topic with partitions 0 and 1 at offset 0
	req := binary.BigEndian.AppendUint32(nil, 0xFFFFFFFF)
	req = binary.BigEndian.AppendUint32(req, 500)
	req = binary.BigEndian.AppendUint32(req, 1)
	req = binary.BigEndian.AppendUint32(req, maxBytes)
	req = append(req, 0)
	req = binary.BigEndian.AppendUint32(req, 1)
	req = binary.BigEndian.AppendUint16(req, uint16(len("events")))
	req = append(req, "events"...)
	req = binary.BigEndian.AppendUint32(req, 2)
	for partition := range uint32(2) {
		req = binary.BigEndian.AppendUint32(req, partition)
		req = binary.BigEndian.AppendUint64(req, 0)
		req = binary.BigEndian.AppendUint32(req, 8<<20)
	}

	resp, err := h.handleFetch(ctx, 1, 4, req)
	if err != nil {
		t.Fatal(err)
	}
	// throttle, topic count, topic name, partition count
	pos := 4 + 4 + 2 + len("events") + 4
	var sizes []int
	for range 2 {
		// partition id, error code, high water mark, last stable offset, log start offset, aborted transactions
		pos += 4 + 2 + 8 + 8 + 8 + 4
		if len(resp) < pos+4 {
			t.Fatalf("short fetch response: %d bytes", len(resp))
		}
		size := int(binary.BigEndian.Uint32(resp[pos:]))
		pos += 4 + size
		sizes = append(sizes, size)
	}
	if pos != len(resp) {
		t.Fatalf("response has %d bytes after the partitions", len(resp)-pos)
	}
	return sizes
}

// A fetch answers with at most the request's max bytes of records, except for the first record batch.
func TestFetchKeepsRecordsWithinRequestMaxBytes(t *testing.T) {
	if sizes := fetchRecordSizes(t, 600<<10, 1<<20); sizes[0] == 0 || sizes[1] != 0 {
		t.Errorf("two 600 KB records under a 1 MB max: records sizes %v, want only the first partition's", sizes)
	}
	if sizes := fetchRecordSizes(t, 2<<20, 1<<20); sizes[0] <= 2<<20 || sizes[1] != 0 {
		t.Errorf("two 2 MB records under a 1 MB max: records sizes %v, want only the first partition's", sizes)
	}
	if sizes := fetchRecordSizes(t, 600<<10, 4<<20); sizes[0] == 0 || sizes[1] == 0 {
		t.Errorf("two 600 KB records under a 4 MB max: records sizes %v, want both", sizes)
	}
}

func TestRecordBatchesWithin(t *testing.T) {
	batch := func(n int) []byte {
		b := binary.BigEndian.AppendUint64(nil, 0)
		b = binary.BigEndian.AppendUint32(b, uint32(n))
		return append(b, make([]byte, n)...)
	}
	three := append(append(batch(100), batch(50)...), batch(200)...)
	for _, tc := range []struct {
		budget int
		first  bool
		want   int
	}{
		{1000, false, len(three)},
		{200, false, 112 + 62},
		{173, false, 112},
		{100, false, 0},
		{-5, false, 0},
		{100, true, 112},
		{-5, true, 112},
	} {
		if got := len(recordBatchesWithin(three, tc.budget, tc.first)); got != tc.want {
			t.Errorf("budget %d first %v: kept %d bytes, want %d", tc.budget, tc.first, got, tc.want)
		}
	}
}
