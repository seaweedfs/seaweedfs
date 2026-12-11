package logstore

import (
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func rangedLogFile(minOffset, maxOffset int64) *filer_pb.Entry {
	return &filer_pb.Entry{Extended: map[string][]byte{
		mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
		mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(maxOffset)),
	}}
}

// A parquet file records its sources' offset range, also one starting at offset 0,
// and none when a source records no range.
func TestParquetOffsetRangeFromSources(t *testing.T) {
	if minOffset, maxOffset, ok := sourcesOffsetRange([]*filer_pb.Entry{rangedLogFile(0, 99), rangedLogFile(100, 199)}); !ok || minOffset != 0 || maxOffset != 199 {
		t.Errorf("range %d..%d ok=%v, want 0..199", minOffset, maxOffset, ok)
	}
	if minOffset, maxOffset, ok := sourcesOffsetRange([]*filer_pb.Entry{rangedLogFile(300, 399), rangedLogFile(200, 299)}); !ok || minOffset != 200 || maxOffset != 399 {
		t.Errorf("range %d..%d ok=%v, want 200..399", minOffset, maxOffset, ok)
	}
	if _, _, ok := sourcesOffsetRange([]*filer_pb.Entry{rangedLogFile(0, 99), {Name: "legacy"}}); ok {
		t.Error("recorded a range for sources one of which records none")
	}
}
