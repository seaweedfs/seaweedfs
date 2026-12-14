package logstore

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// timeOrderedLogs reads log files holding offsets from..to, each at time 100+offset.
func timeOrderedLogs(from, to int64) logReader {
	return logReader{
		list: func(log_buffer.MessagePosition, int64) ([]*filer_pb.Entry, error) { return nil, nil },
		read: func(_ []*filer_pb.Entry, start log_buffer.MessagePosition, _ int64, each log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			var lastTs int64
			for offset := from; offset <= to; offset++ {
				if ts := 100 + offset; ts > start.Time.UnixNano() {
					lastTs = ts
					if done, err := each(&filer_pb.LogEntry{Offset: offset, TsNs: ts}); err != nil || done {
						return log_buffer.NewMessagePosition(ts, -2), done, err
					}
				}
			}
			// as the log reader does, the newest time delivered, none being zero
			return log_buffer.NewMessagePosition(lastTs, -2), false, nil
		},
	}
}

// noParquet is a partition without compacted parquet, read as the parquet reader does.
func noParquet(log_buffer.MessagePosition, int64, int64, log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
	return log_buffer.NewMessagePosition(0, -2), false, nil
}

// A time read with nothing on disk after its position keeps the position.
// Moved back to time zero, a reader looping over an empty memory buffer, as
// the broker's unflushed-message query does, read every flushed message again.
func TestTimeReadWithNothingNewKeepsItsPosition(t *testing.T) {
	read := mergeReadFuncs(timeOrderedLogs(0, 5), noParquet)

	// a batch index, the "after this time" sentinel, its eviction-gated form, and "earliest"
	for _, offset := range []int64{7, -2, log_buffer.EvictionGatedOffset, -3} {
		start := log_buffer.NewMessagePosition(500, offset)
		pos, _, err := read(start, 0, func(entry *filer_pb.LogEntry) (bool, error) {
			t.Errorf("delivered offset %d, which is before the position", entry.Offset)
			return false, nil
		})
		if err != nil || pos != start {
			t.Errorf("from %+v moved to %+v %v", start, pos, err)
		}
	}

	lb := log_buffer.NewLogBuffer("test", time.Hour, nil, read, func() {})
	defer lb.ShutdownLogBuffer()
	var delivered []int64
	if _, _, err := lb.LoopProcessLogDataWithOffset("test", log_buffer.NewMessagePosition(1, -2), 0, func() bool { return false }, func(entry *filer_pb.LogEntry, _ int64) (bool, error) {
		delivered = append(delivered, entry.Offset)
		return len(delivered) > 100, nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []int64{0, 1, 2, 3, 4, 5}; !slices.Equal(delivered, want) {
		t.Errorf("delivered %v, want each offset once: %v", delivered, want)
	}
}
