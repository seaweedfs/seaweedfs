package logstore

import (
	"errors"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// TableReader reads what a topic's Iceberg table holds of one partition: the
// offsets below its Mark, which the partition's own files no longer serve.
type TableReader interface {
	Mark() int64
	// Read is a parquetReadFunc over the table.
	Read(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error)
}

// PartitionTable is the partition's table as it is now, nil for a topic without one.
type PartitionTable func() (TableReader, error)

// GenMergedReadFunc reads a partition's log files and compacted parquet, and,
// when table is set, its topic's table below the table's high-water mark. Log
// chunks are found through locator.
func GenMergedReadFunc(filerClient filer_pb.FilerClient, locator filer.LogChunkLocator, t topic.Topic, p topic.Partition, table PartitionTable) log_buffer.LogReadFromDiskFuncType {
	return tierReadFuncs(table, mergeReadFuncs(newLogReader(filerClient, locator, t, p), newParquetReader(filerClient, t, p)))
}

// errTableMoved stops a read of the files that found a gap the table took
// while the read was crossing over to them.
var errTableMoved = errors.New("table high-water mark moved")

// tierReadFuncs puts the table under readFiles: offsets below the mark come
// from the table only, so files a crash left below it are never read twice.
// The mark is looked up again each time the read leaves the table: a read
// that spent long on the table may find it moved, and the log files below the
// new mark deleted, so it reads on in the table up to the mark it finds.
func tierReadFuncs(table PartitionTable, readFiles log_buffer.LogReadFromDiskFuncType) log_buffer.LogReadFromDiskFuncType {
	if table == nil {
		return readFiles
	}
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		tableReader, err := table()
		if err != nil {
			return startPosition, false, err
		}
		if startPosition.IsOffsetBased {
			return readTieredByOffset(table, tableReader, readFiles, startPosition, stopTsNs, eachLogEntryFn)
		}
		return readTieredByTime(table, tableReader, readFiles, startPosition, stopTsNs, eachLogEntryFn)
	}
}

func readTieredByOffset(table PartitionTable, tableReader TableReader, readFiles log_buffer.LogReadFromDiskFuncType, next log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
	for {
		if tableReader == nil {
			return readFiles(next, stopTsNs, eachLogEntryFn)
		}
		var err error
		if mark := tableReader.Mark(); next.Offset < mark {
			position, isDone, err := tableReader.Read(next, mark, stopTsNs, eachLogEntryFn)
			if err != nil || isDone {
				return position, isDone, err
			}
			next = log_buffer.NewMessagePositionFromOffset(mark)
			if tableReader, err = table(); err != nil {
				return next, false, err
			}
			continue
		}
		crossed, first := next.Offset, true
		position, isDone, err := readFiles(next, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
			if first && entry.Offset > crossed {
				// a gap the table may have taken since: its files below its mark go
				if fresh, err := table(); err != nil {
					return true, err
				} else if fresh != nil && fresh.Mark() > crossed {
					return true, errTableMoved
				}
			}
			first = false
			return eachLogEntryFn(entry)
		})
		if !errors.Is(err, errTableMoved) {
			return position, isDone, err
		}
		if tableReader, err = table(); err != nil {
			return next, false, err
		}
	}
}

func readTieredByTime(table PartitionTable, tableReader TableReader, readFiles log_buffer.LogReadFromDiskFuncType, startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
	if tableReader == nil {
		return readFiles(startPosition, stopTsNs, eachLogEntryFn)
	}
	startTsNs := startPosition.Time.UnixNano()
	var tableTsNs int64
	deliverTableRow := func(entry *filer_pb.LogEntry) (bool, error) {
		if entry.TsNs <= startTsNs || (stopTsNs != 0 && entry.TsNs > stopTsNs) {
			return false, nil
		}
		tableTsNs = max(tableTsNs, entry.TsNs)
		return eachLogEntryFn(entry)
	}
	mark := tableReader.Mark()
	if position, isDone, err := tableReader.Read(startPosition, mark, stopTsNs, deliverTableRow); err != nil || isDone {
		return position, isDone, err
	}
	var position log_buffer.MessagePosition
	var isDone bool
	var err error
	for {
		fresh, tableErr := table()
		if tableErr != nil {
			return startPosition, false, tableErr
		}
		if fresh != nil && fresh.Mark() > mark {
			// the rows the table took while it was read, by offset, as they lie between the marks
			next := fresh.Mark()
			if position, isDone, err := fresh.Read(log_buffer.NewMessagePositionFromOffset(mark), next, 0, deliverTableRow); err != nil || isDone {
				return position, isDone, err
			}
			mark = next
			continue
		}
		// the files' listing may have missed those the table took since: checked at their first entry, or after none
		checked, moved := false, false
		check := func() error {
			checked = true
			fresh, err := table()
			if err == nil && fresh != nil && fresh.Mark() > mark {
				moved = true
				return errTableMoved
			}
			return err
		}
		position, isDone, err = readFiles(startPosition, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
			if entry.Offset < mark {
				return false, nil
			}
			if !checked {
				if err := check(); err != nil {
					return true, err
				}
			}
			return eachLogEntryFn(entry)
		})
		if err == nil && !isDone && !checked {
			err = check()
		}
		if !moved {
			break
		}
	}
	if err == nil && !isDone && tableTsNs > position.Time.UnixNano() {
		position = log_buffer.NewMessagePosition(tableTsNs, -2)
	}
	if err == nil && !isDone && position.Time.Before(startPosition.Time) {
		position = startPosition
	}
	return position, isDone, err
}

func mergeReadFuncs(logs logReader, readParquet parquetReadFunc) log_buffer.LogReadFromDiskFuncType {
	// CRITICAL FIX: Removed stateful closure variables (exhaustedLiveLogs, lastProcessedPosition)
	// These caused the function to skip disk reads on subsequent calls, leading to
	// Schema Registry timeout when data was flushed after the first read attempt.
	// The function must be stateless and check for data on EVERY call.
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (lastReadPosition log_buffer.MessagePosition, isDone bool, err error) {
		logFiles, err := logs.list(startPosition, stopTsNs)
		if err != nil {
			return startPosition, false, err
		}

		if startPosition.IsOffsetBased {
			// compaction keeps the source logs until retention removes them, and drops some
			// messages, so parquet serves only the offsets below every log file
			var parquetPosition log_buffer.MessagePosition
			if end := earliestLogOffset(logFiles); startPosition.Offset < end {
				parquetPosition, isDone, err = readParquet(startPosition, end, stopTsNs, eachLogEntryFn)
				if err != nil || isDone {
					return parquetPosition, isDone, err
				}
			}
			lastReadPosition, isDone, err = logs.read(logFiles, startPosition, stopTsNs, eachLogEntryFn)
			if err == nil && !isDone && parquetPosition.Offset > lastReadPosition.Offset {
				lastReadPosition = parquetPosition
			}
			return lastReadPosition, isDone, err
		}

		// as above, the offsets below every log file are only in parquet: those rows come first
		var compactedEnd, compactedTsNs int64
		if end := earliestLogOffset(logFiles); end > 0 && end < math.MaxInt64 {
			compactedEnd = end
			from := log_buffer.MessagePosition{Time: startPosition.Time, IsOffsetBased: true}
			_, isDone, err = readParquet(from, end, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
				compactedTsNs = max(compactedTsNs, entry.TsNs)
				return eachLogEntryFn(entry)
			})
			if err != nil || isDone {
				return log_buffer.NewMessagePosition(compactedTsNs, -2), isDone, err
			}
		}

		// then the live logs
		lastReadPosition, isDone, err = logs.read(logFiles, startPosition, stopTsNs, eachLogEntryFn)
		if err != nil || isDone {
			return
		}

		// a time position's offset is a sentinel or a batch index, so only its time says it moved
		if lastReadPosition.Time.After(startPosition.Time) {
			startPosition = lastReadPosition
		}

		// then parquet from there on, for files without offsets, without the rows already read
		lastReadPosition, isDone, err = readParquet(startPosition, math.MaxInt64, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
			if entry.Offset >= 0 && entry.Offset < compactedEnd {
				return false, nil
			}
			return eachLogEntryFn(entry)
		})
		if err == nil && !isDone {
			// nothing after it: a position moved back would have the caller read everything again
			if lastReadPosition.Time.Before(startPosition.Time) {
				lastReadPosition = startPosition
			}
			if compactedTsNs > lastReadPosition.Time.UnixNano() {
				lastReadPosition = log_buffer.NewMessagePosition(compactedTsNs, -2)
			}
		}
		return
	}
}

// earliestLogOffset is the lowest offset the log files record, or MaxInt64 when none records one.
func earliestLogOffset(logFiles []*filer_pb.Entry) int64 {
	earliest := int64(math.MaxInt64)
	for _, file := range logFiles {
		if minOffset, _, ok := LogFileOffsets(file); ok {
			earliest = min(earliest, minOffset)
		}
	}
	return earliest
}
