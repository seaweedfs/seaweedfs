package logstore

import (
	"math"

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
// when table is set, its topic's table below the table's high-water mark.
func GenMergedReadFunc(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition, table PartitionTable) log_buffer.LogReadFromDiskFuncType {
	return tierReadFuncs(table, mergeReadFuncs(newLogReader(filerClient, t, p), newParquetReader(filerClient, t, p)))
}

// tierReadFuncs puts the table under readFiles: offsets below the mark come
// from the table only, so files a crash left below it are never read twice.
func tierReadFuncs(table PartitionTable, readFiles log_buffer.LogReadFromDiskFuncType) log_buffer.LogReadFromDiskFuncType {
	if table == nil {
		return readFiles
	}
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		tableReader, err := table()
		if err != nil {
			return startPosition, false, err
		}
		if tableReader == nil {
			return readFiles(startPosition, stopTsNs, eachLogEntryFn)
		}
		mark := tableReader.Mark()
		if startPosition.IsOffsetBased {
			if startPosition.Offset < mark {
				position, isDone, err := tableReader.Read(startPosition, mark, stopTsNs, eachLogEntryFn)
				if err != nil || isDone {
					return position, isDone, err
				}
				startPosition = log_buffer.NewMessagePositionFromOffset(mark)
			}
			return readFiles(startPosition, stopTsNs, eachLogEntryFn)
		}
		tablePosition, isDone, err := tableReader.Read(startPosition, mark, stopTsNs, eachLogEntryFn)
		if err != nil || isDone {
			return tablePosition, isDone, err
		}
		position, isDone, err := readFiles(startPosition, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
			if entry.Offset < mark {
				return false, nil
			}
			return eachLogEntryFn(entry)
		})
		if err == nil && !isDone && tablePosition.Time.After(position.Time) {
			position = tablePosition
		}
		if err == nil && !isDone && position.Time.Before(startPosition.Time) {
			position = startPosition
		}
		return position, isDone, err
	}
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

		// Always try reading from live logs first (recent data)
		lastReadPosition, isDone, err = logs.read(logFiles, startPosition, stopTsNs, eachLogEntryFn)
		if err != nil || isDone {
			return
		}

		// If live logs returned data, update startPosition for parquet read
		if lastReadPosition.Offset > startPosition.Offset || lastReadPosition.Time.After(startPosition.Time) {
			startPosition = lastReadPosition
		}

		// Then try reading from Parquet files (historical data)
		lastReadPosition, isDone, err = readParquet(startPosition, math.MaxInt64, stopTsNs, eachLogEntryFn)
		if err == nil && !isDone && lastReadPosition.Time.Before(startPosition.Time) {
			// nothing after it: a position moved back would have the caller read everything again
			lastReadPosition = startPosition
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
