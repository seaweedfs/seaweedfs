package protocol

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
)

// gappedMQHandler stores offsets 10, 11 and 13, leaving a hole at 12.
type gappedMQHandler struct {
	FastMockHandler
	// fails the first read, sending the partition reader to its fallback
	failFirst bool
	reads     int
}

func (h *gappedMQHandler) GetStoredRecords(ctx context.Context, topic string, partition int32, fromOffset int64, maxRecords int) ([]integration.SMQRecord, error) {
	h.reads++
	if h.failFirst && h.reads == 1 {
		return nil, fmt.Errorf("broker unavailable")
	}
	var records []integration.SMQRecord
	for _, offset := range []int64{10, 11, 13} {
		if offset >= fromOffset && len(records) < maxRecords {
			records = append(records, &mockSMQRecord{value: []byte{byte(offset)}, offset: offset})
		}
	}
	return records, nil
}

// batchOffsets returns the offset of each record in a single uncompressed record batch.
func batchOffsets(t *testing.T, batch []byte) []int64 {
	t.Helper()
	if len(batch) < 61 {
		t.Fatalf("short record batch: %d bytes", len(batch))
	}
	base := int64(binary.BigEndian.Uint64(batch[0:8]))
	lastDelta := int64(int32(binary.BigEndian.Uint32(batch[23:27])))
	count := int(binary.BigEndian.Uint32(batch[57:61]))
	var offsets []int64
	pos := 61
	for range count {
		length, n := decodeVarint(batch[pos:])
		pos += n
		record := batch[pos : pos+int(length)]
		pos += int(length)
		// attributes, timestamp delta, offset delta
		_, n = decodeVarint(record[1:])
		delta, _ := decodeVarint(record[1+n:])
		offsets = append(offsets, base+delta)
	}
	if len(offsets) > 0 && base+lastDelta != offsets[len(offsets)-1] {
		t.Errorf("last offset delta points at %d, last record is at %d", base+lastDelta, offsets[len(offsets)-1])
	}
	return offsets
}

// Records go out under the offsets they were stored at, and the next fetch starts past the last one.
func TestFetchKeepsStoredRecordOffsets(t *testing.T) {
	t.Run("multi batch", func(t *testing.T) {
		h := &Handler{seaweedMQHandler: &gappedMQHandler{}}
		result, err := NewMultiBatchFetcher(h).FetchMultipleBatches(context.Background(), "events", 0, 10, 14, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if got := batchOffsets(t, result.RecordBatches); !slices.Equal(got, []int64{10, 11, 13}) || result.NextOffset != 14 {
			t.Errorf("offsets %v next %d, want [10 11 13] next 14", got, result.NextOffset)
		}
	})
	t.Run("single batch fallback", func(t *testing.T) {
		h := &Handler{seaweedMQHandler: &gappedMQHandler{failFirst: true}}
		pr := &partitionReader{topicName: "events", handler: h, connCtx: &ConnectionContext{ConnectionID: "test"}}
		batch, next, err := pr.readRecords(context.Background(), 10, 1<<20, 500, 14)
		if err != nil {
			t.Fatal(err)
		}
		if got := batchOffsets(t, batch); !slices.Equal(got, []int64{10, 11, 13}) || next != 14 {
			t.Errorf("offsets %v next %d, want [10 11 13] next 14", got, next)
		}
	})
}
