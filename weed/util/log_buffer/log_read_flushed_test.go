package log_buffer

import (
	"errors"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// storedAt serves the entries at offsets from the files of a sealed partition.
func storedAt(offsets ...int64) LogReadFromDiskFuncType {
	return func(startPosition MessagePosition, stopTsNs int64, eachLogEntryFn EachLogEntryFuncType) (MessagePosition, bool, error) {
		for _, offset := range offsets {
			if offset < startPosition.Offset {
				continue
			}
			if done, err := eachLogEntryFn(&filer_pb.LogEntry{Offset: offset, TsNs: offset, Data: []byte{1}}); done || err != nil {
				return startPosition, done, err
			}
		}
		return startPosition, true, nil
	}
}

func offsetsOf(messages []*filer_pb.LogEntry) (offsets []int64) {
	for _, m := range messages {
		offsets = append(offsets, m.Offset)
	}
	return offsets
}

// A read that lands in a stretch of offsets no stored entry holds goes on to
// the next offset that holds one, past the chunk it started in, rather than
// answering nothing at the same offset again.
func TestFlushedReadSkipsAGapToTheNextStoredOffset(t *testing.T) {
	read := storedAt(0, 1, 2500, 2501)
	messages, next, end, err := ReadFlushedMessagesAtOffset(read, NewDiskChunkCache(), 0, 2502, 2, 10, 1<<20)
	if err != nil || !slices.Equal(offsetsOf(messages), []int64{2500, 2501}) || next != 2502 || !end {
		t.Fatalf("read at 2: %v next %d end %v, %v; want 2500, 2501, next 2502, the end", offsetsOf(messages), next, end, err)
	}
}

// Offsets below the high-water mark that no stored entry holds, at the end of
// the partition, cannot be read; the read moves to the high-water mark and ends.
func TestFlushedReadPastTheLastStoredOffsetEnds(t *testing.T) {
	read := storedAt(0, 1)
	messages, next, end, err := ReadFlushedMessagesAtOffset(read, NewDiskChunkCache(), 0, 10, 2, 10, 1<<20)
	if err != nil || len(messages) != 0 || next != 10 || !end {
		t.Fatalf("read at 2: %v next %d end %v, %v; want nothing, next 10, the end", offsetsOf(messages), next, end, err)
	}
}

func TestFlushedReadBoundaries(t *testing.T) {
	read := storedAt(5, 6, 7)
	if _, next, _, err := ReadFlushedMessagesAtOffset(read, NewDiskChunkCache(), 5, 8, 3, 10, 1<<20); !errors.Is(err, ErrOffsetOutOfRange) || next != 3 {
		t.Fatalf("read below the log start: next %d, %v; want out of range at 3", next, err)
	}
	if messages, next, end, err := ReadFlushedMessagesAtOffset(read, NewDiskChunkCache(), 5, 8, 8, 10, 1<<20); err != nil || len(messages) != 0 || next != 8 || !end {
		t.Fatalf("read at the high-water mark: %v next %d end %v, %v", offsetsOf(messages), next, end, err)
	}
	if messages, next, end, err := ReadFlushedMessagesAtOffset(read, NewDiskChunkCache(), 5, 8, 5, 2, 1<<20); err != nil || !slices.Equal(offsetsOf(messages), []int64{5, 6}) || next != 7 || end {
		t.Fatalf("read of two from 5: %v next %d end %v, %v", offsetsOf(messages), next, end, err)
	}
}
