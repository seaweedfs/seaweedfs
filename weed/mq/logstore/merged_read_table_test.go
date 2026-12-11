package logstore

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// fakeTable holds offsets 0..mark-1, a gap at 3, each at time 100+offset.
type fakeTable struct {
	mark  int64
	reads int
}

func (f *fakeTable) Mark() int64 { return f.mark }

func (f *fakeTable) Read(start log_buffer.MessagePosition, endOffset, stopTsNs int64, each log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
	f.reads++
	next := int64(-1)
	var lastTs int64
	for offset := int64(0); offset < endOffset; offset++ {
		ts := 100 + offset
		if offset == 3 || (start.IsOffsetBased && offset < start.Offset) || (!start.IsOffsetBased && ts <= start.Time.UnixNano()) {
			continue
		}
		next, lastTs = offset+1, ts
		if done, err := each(&filer_pb.LogEntry{Offset: offset, TsNs: ts}); err != nil || done {
			return log_buffer.NewMessagePositionFromOffset(next), done, err
		}
	}
	if !start.IsOffsetBased {
		return log_buffer.NewMessagePosition(lastTs, -2), false, nil
	}
	if next < 0 {
		return start, false, nil
	}
	return log_buffer.NewMessagePositionFromOffset(next), false, nil
}

// logFiles holds offsets from..to, including leftovers a crash left below the mark.
func logFiles(from, to int64) log_buffer.LogReadFromDiskFuncType {
	return func(start log_buffer.MessagePosition, stopTsNs int64, each log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		var lastTs int64
		for offset := from; offset <= to; offset++ {
			ts := 100 + offset
			if (start.IsOffsetBased && offset < start.Offset) || (!start.IsOffsetBased && ts <= start.Time.UnixNano()) {
				continue
			}
			lastTs = ts
			if done, err := each(&filer_pb.LogEntry{Offset: offset, TsNs: ts}); err != nil || done {
				return log_buffer.NewMessagePositionFromOffset(offset + 1), done, err
			}
		}
		if !start.IsOffsetBased {
			return log_buffer.NewMessagePosition(lastTs, -2), false, nil
		}
		return log_buffer.NewMessagePositionFromOffset(to + 1), false, nil
	}
}

func readTiered(t *testing.T, read log_buffer.LogReadFromDiskFuncType, start log_buffer.MessagePosition, limit int) (offsets []int64, pos log_buffer.MessagePosition) {
	t.Helper()
	pos, _, err := read(start, 0, func(entry *filer_pb.LogEntry) (bool, error) {
		offsets = append(offsets, entry.Offset)
		return limit > 0 && len(offsets) >= limit, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return offsets, pos
}

// A reader slow over the table's rows, while the writer commits past the mark
// it started with and the logs below the new mark are deleted, still gets
// every offset, once.
func TestSlowTableReadFollowsTheMarkTheWriterMoved(t *testing.T) {
	for name, start := range map[string]log_buffer.MessagePosition{
		"by offset": log_buffer.NewMessagePositionFromOffset(1),
		"by time":   log_buffer.NewMessagePosition(100, -2),
	} {
		table := &fakeTable{mark: 6}
		logsFrom := int64(4)
		files := func(start log_buffer.MessagePosition, stopTsNs int64, each log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return logFiles(logsFrom, 12)(start, stopTsNs, each)
		}
		read := tierReadFuncs(func() (TableReader, error) { return table, nil }, files)
		var got []int64
		if _, _, err := read(start, 0, func(entry *filer_pb.LogEntry) (bool, error) {
			got = append(got, entry.Offset)
			if entry.Offset == 2 {
				// the writer commits up to 10, and the logs below it go
				table.mark, logsFrom = 10, 10
			}
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := []int64{1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12}; !slices.Equal(got, want) {
			t.Errorf("%s: read %v, want %v", name, got, want)
		}
	}
}

// Logs that start past where the read leaves the table, at a gap the table
// has taken since, are read only after the table's rows for it.
func TestReadLeavingTheTableAtAGapReadsTheTableFirst(t *testing.T) {
	table := &fakeTable{mark: 6}
	stale := &fakeTable{mark: 6}
	calls := 0
	read := tierReadFuncs(func() (TableReader, error) {
		// the view the read starts with is a few seconds old
		if calls++; calls <= 2 {
			return stale, nil
		}
		return table, nil
	}, logFiles(10, 12))
	table.mark = 10
	got, _ := readTiered(t, read, log_buffer.NewMessagePositionFromOffset(4), 0)
	if want := []int64{4, 5, 6, 7, 8, 9, 10, 11, 12}; !slices.Equal(got, want) {
		t.Errorf("read %v, want %v", got, want)
	}
}

// A time read whose table view moves on after the read last looked, with
// the logs below the new mark deleted before the files are listed, takes the
// rows between the marks from the table, whether the files hold anything
// past the new mark or not.
func TestTimeReadLeavingTheTableRechecksTheMark(t *testing.T) {
	for name, logsTo := range map[string]int64{"logs past the mark": 12, "no logs past the mark": 9} {
		table := &fakeTable{mark: 10}
		stale := &fakeTable{mark: 6}
		calls := 0
		read := tierReadFuncs(func() (TableReader, error) {
			// the view the read starts and leaves the table with is a few seconds old
			if calls++; calls <= 2 {
				return stale, nil
			}
			return table, nil
		}, logFiles(10, logsTo))
		got, _ := readTiered(t, read, log_buffer.NewMessagePosition(100, -2), 0)
		want := []int64{1, 2, 4, 5, 6, 7, 8, 9}
		for offset := int64(10); offset <= logsTo; offset++ {
			want = append(want, offset)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: read %v, want %v", name, got, want)
		}
	}
}

func TestTieredReadTakesOffsetsBelowTheMarkFromTheTableOnly(t *testing.T) {
	table := &fakeTable{mark: 6}
	read := tierReadFuncs(func() (TableReader, error) { return table, nil }, logFiles(4, 9))

	got, pos := readTiered(t, read, log_buffer.NewMessagePositionFromOffset(1), 0)
	if want := []int64{1, 2, 4, 5, 6, 7, 8, 9}; !slices.Equal(got, want) {
		t.Errorf("offsets %v, want %v: leftovers 4 and 5 once, from the table", got, want)
	}
	if pos.Offset != 10 {
		t.Errorf("position %d, want 10", pos.Offset)
	}

	got, _ = readTiered(t, read, log_buffer.NewMessagePositionFromOffset(1), 3)
	if want := []int64{1, 2, 4}; !slices.Equal(got, want) {
		t.Errorf("a read stopping in the table got %v, want %v", got, want)
	}

	reads := table.reads
	got, _ = readTiered(t, read, log_buffer.NewMessagePositionFromOffset(7), 0)
	if want := []int64{7, 8, 9}; !slices.Equal(got, want) || table.reads != reads {
		t.Errorf("a read at or above the mark got %v and read the table %d times", got, table.reads-reads)
	}
}

func TestTieredReadByTimeSkipsLeftoversBelowTheMark(t *testing.T) {
	table := &fakeTable{mark: 6}
	read := tierReadFuncs(func() (TableReader, error) { return table, nil }, logFiles(4, 9))
	got, pos := readTiered(t, read, log_buffer.NewMessagePosition(101, -2), 0)
	if want := []int64{2, 4, 5, 6, 7, 8, 9}; !slices.Equal(got, want) {
		t.Errorf("offsets %v, want %v", got, want)
	}
	if pos.Time.UnixNano() != 109 {
		t.Errorf("position %v, want time 109", pos.Time.UnixNano())
	}
}

// A time read with nothing on disk after its position keeps the position, so
// a reader looping over an empty memory buffer settles instead of rereading
// everything from time zero again and again.
func TestTieredTimeReadWithNothingNewKeepsItsPosition(t *testing.T) {
	emptyParquet := func(start log_buffer.MessagePosition, _, _ int64, _ log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		return log_buffer.NewMessagePosition(0, -2), false, nil
	}
	files := logReader{
		list: func(log_buffer.MessagePosition, int64) ([]*filer_pb.Entry, error) { return nil, nil },
		read: func(_ []*filer_pb.Entry, start log_buffer.MessagePosition, stopTsNs int64, each log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return logFiles(4, 9)(start, stopTsNs, each)
		},
	}
	table := &fakeTable{mark: 6}
	for name, read := range map[string]log_buffer.LogReadFromDiskFuncType{
		"files":  mergeReadFuncs(files, emptyParquet),
		"tiered": tierReadFuncs(func() (TableReader, error) { return table, nil }, mergeReadFuncs(files, emptyParquet)),
	} {
		start := log_buffer.NewMessagePosition(500, 7)
		got, pos := readTiered(t, read, start, 0)
		if len(got) != 0 || pos != start {
			t.Errorf("%s: read %v and moved to %+v, want nothing and %+v", name, got, pos, start)
		}

		lb := log_buffer.NewLogBuffer("test", time.Hour, nil, read, func() {})
		delivered := 0
		if _, _, err := lb.LoopProcessLogDataWithOffset("test", log_buffer.NewMessagePosition(1, -2), 0, func() bool { return false }, func(*filer_pb.LogEntry, int64) (bool, error) {
			if delivered++; delivered > 100 {
				return true, fmt.Errorf("delivered %d entries from a partition holding 10", delivered)
			}
			return false, nil
		}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		lb.ShutdownLogBuffer()
	}
}

func TestTieredReadWithoutATableReadsTheFiles(t *testing.T) {
	read := tierReadFuncs(func() (TableReader, error) { return nil, nil }, logFiles(0, 3))
	if got, _ := readTiered(t, read, log_buffer.NewMessagePositionFromOffset(0), 0); !slices.Equal(got, []int64{0, 1, 2, 3}) {
		t.Errorf("offsets %v", got)
	}
}
