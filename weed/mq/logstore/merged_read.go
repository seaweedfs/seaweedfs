package logstore

import (
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

func GenMergedReadFunc(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) log_buffer.LogReadFromDiskFuncType {
	fromParquetFn := GenParquetReadFunc(filerClient, t, p)
	readLogDirectFn := GenLogOnDiskReadFunc(filerClient, t, p)
	// Reversed order: live logs first (recent), then Parquet files (historical)
	// This provides better performance for real-time analytics queries
	return mergeReadFuncs(readLogDirectFn, fromParquetFn)
}

func mergeReadFuncs(readLogDirectFn, fromParquetFn log_buffer.LogReadFromDiskFuncType) log_buffer.LogReadFromDiskFuncType {
	// CRITICAL FIX: Removed stateful closure variables (exhaustedLiveLogs, lastProcessedPosition)
	// These caused the function to skip disk reads on subsequent calls, leading to
	// Schema Registry timeout when data was flushed after the first read attempt.
	// The function must be stateless and check for data on EVERY call.
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (lastReadPosition log_buffer.MessagePosition, isDone bool, err error) {
		if startPosition.IsOffsetBased {
			// compaction turns the oldest windows into parquet, so reading it first meets
			// the lower offsets before a caller bounding what it reads can stop
			parquetPosition, isDone, err := fromParquetFn(startPosition, stopTsNs, eachLogEntryFn)
			if err != nil || isDone {
				return parquetPosition, isDone, err
			}
			// compacted sources stay until retention removes them; their offsets are delivered
			if parquetPosition.IsOffsetBased && parquetPosition.Offset > startPosition.Offset {
				startPosition = parquetPosition
			}
			return readLogDirectFn(startPosition, stopTsNs, eachLogEntryFn)
		}

		// Always try reading from live logs first (recent data)
		lastReadPosition, isDone, err = readLogDirectFn(startPosition, stopTsNs, eachLogEntryFn)
		if err != nil || isDone {
			return
		}

		// If live logs returned data, update startPosition for parquet read
		if lastReadPosition.Offset > startPosition.Offset || lastReadPosition.Time.After(startPosition.Time) {
			startPosition = lastReadPosition
		}

		// Then try reading from Parquet files (historical data)
		return fromParquetFn(startPosition, stopTsNs, eachLogEntryFn)
	}
}
