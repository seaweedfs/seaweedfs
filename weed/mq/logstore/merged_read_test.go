package logstore

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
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

// A time read returns the rows an offset read does when compacted rows have lost their log file and
// newer logs exist, each once, the rows still in a log included
func TestTimeReadKeepsCompactedHistory(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(minutes int) int64 { return base.Add(time.Duration(minutes) * time.Minute).UnixNano() }
	removeLog := func(name string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.entries, topic.PartitionDir(compactionTopic, compactionPartition)+"/"+name)
	}
	f.putLogFile(t, base, 0, at(0), at(1))
	f.putLogFile(t, base.Add(2*time.Minute), 2, at(2))
	compactSchemaless(t, client)
	removeLog(topic.LogFileName(base, 0))
	f.putLogFile(t, base.Add(3*time.Minute), 3, at(3))

	read := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)
	// rows reads from start to stopTsNs, and no more than most rows
	rows := func(start log_buffer.MessagePosition, stopTsNs int64, most int) (keys []string, next log_buffer.MessagePosition) {
		t.Helper()
		next, _, err := read(start, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
			keys = append(keys, string(entry.Key))
			return len(keys) == most, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return keys, next
	}
	all := []string{"k0", "k1", "k2", "k3"}
	for _, c := range []struct {
		name     string
		start    log_buffer.MessagePosition
		stopTsNs int64
		want     []string
	}{
		{"by offset", log_buffer.NewMessagePositionFromOffset(0), 0, all},
		{"from the earliest", log_buffer.NewMessagePosition(1, -3), 0, all},
		{"after the first row's time", log_buffer.NewMessagePosition(at(0), -2), 0, all[1:]},
		{"up to the second row's time", log_buffer.NewMessagePosition(1, -2), at(1), all[:2]},
	} {
		if got, _ := rows(c.start, c.stopTsNs, 100); !slices.Equal(got, c.want) {
			t.Errorf("%s: read %v, want %v", c.name, got, c.want)
		}
	}

	var got []string
	for next := log_buffer.NewMessagePosition(1, -2); len(got) <= len(all); {
		keys, position := rows(next, 0, 1)
		if len(keys) == 0 {
			break
		}
		got, next = append(got, keys...), position
	}
	if !slices.Equal(got, all) {
		t.Errorf("one row at a time, each read from where the last ended: %v, want %v", got, all)
	}

	// rows of a file without offsets are still read after the logs
	f.putLegacyLogFile(t, base.Add(time.Hour), 100, at(60))
	compactSchemaless(t, client)
	removeLog(base.Add(time.Hour).Format(topic.TIME_FORMAT))
	if got, _ := rows(log_buffer.NewMessagePosition(1, -2), 0, 100); !slices.Equal(got, append(all, "k100")) {
		t.Errorf("with a file without offsets: read %v", got)
	}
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
