package logstore

import (
	"math"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

func GenMergedReadFunc(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) log_buffer.LogReadFromDiskFuncType {
	return mergeReadFuncs(newLogReader(filerClient, t, p), newParquetReader(filerClient, t, p))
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

		// compaction keeps the source logs until retention removes them, and drops some
		// messages, so parquet serves only the offsets below every log file
		end := earliestLogOffset(logFiles)
		if startPosition.IsOffsetBased {
			var parquetPosition log_buffer.MessagePosition
			if startPosition.Offset < end {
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

		// both sources read from the start, so neither skips what the other holds earlier
		parquetPosition, isDone, err := readParquet(startPosition, end, stopTsNs, eachLogEntryFn)
		if err != nil || isDone {
			// the log files are unread, and may hold messages before where parquet stopped
			resumeTsNs := stoppedReadTsNs(startPosition.Time.UnixNano(), parquetPosition.Time.UnixNano(), logFiles)
			return log_buffer.NewMessagePosition(resumeTsNs, -2), isDone, err
		}
		lastReadPosition, isDone, err = logs.read(logFiles, startPosition, stopTsNs, eachLogEntryFn)
		if err == nil && !isDone && parquetPosition.Time.After(lastReadPosition.Time) {
			lastReadPosition = parquetPosition
		}
		return lastReadPosition, isDone, err
	}
}

// earliestLogOffset is the lowest offset the log files record, or MaxInt64 when none records one.
func earliestLogOffset(logFiles []*filer_pb.Entry) int64 {
	earliest := int64(math.MaxInt64)
	for _, file := range logFiles {
		if minOffset, _, ok := logFileOffsets(file); ok {
			earliest = min(earliest, minOffset)
		}
	}
	return earliest
}
