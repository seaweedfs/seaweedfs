package logstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/protobuf/proto"
)

var (
	chunkCache = chunk_cache.NewChunkCacheInMemory(256) // 256 entries, 8MB max per entry
)

// IsControlMarker reports a publisher's control message as the broker logs it.
// Only a DataMessage's key, value and time reach the log, not its Ctrl, so a
// close marker is an entry with neither key nor value, and it takes an offset.
func IsControlMarker(logEntry *filer_pb.LogEntry) bool {
	return len(logEntry.Key) == 0 && len(logEntry.Data) == 0
}

// IsControlEntry checks if a log entry is a control entry without actual data
// Based on MQ system analysis, control entries are:
// 1. DataMessages with populated Ctrl field (publisher close signals)
// 2. Entries with empty keys (as filtered by subscriber)
// 3. Entries with no data
// Beyond IsControlMarker this also drops keyless messages and messages without
// a value, which are data.
func IsControlEntry(logEntry *filer_pb.LogEntry) bool {
	if IsControlMarker(logEntry) {
		return true
	}
	// Skip entries with no data
	if len(logEntry.Data) == 0 {
		return true
	}

	// Skip entries with empty keys (same logic as subscriber)
	if len(logEntry.Key) == 0 {
		return true
	}

	// Check if this is a DataMessage with control field populated
	dataMessage := &mq_pb.DataMessage{}
	if err := proto.Unmarshal(logEntry.Data, dataMessage); err == nil {
		// If it has a control field, it's a control message
		if dataMessage.Ctrl != nil {
			return true
		}
	}

	return false
}

// parquetReadFunc reads a partition's parquet files; an offset read takes the offsets
// from startPosition up to, not including, endOffset.
type parquetReadFunc func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error)

func GenParquetReadFunc(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) log_buffer.LogReadFromDiskFuncType {
	readParquet := newParquetReader(filerClient, t, p)
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		return readParquet(startPosition, math.MaxInt64, stopTsNs, eachLogEntryFn)
	}
}

// newParquetReader sets the reader up on its first read, and again on the next
// read for as long as topic.conf cannot be read: one that found no compacted
// rows because the filer failed would have its readers skip them.
func newParquetReader(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) parquetReadFunc {
	var mu sync.Mutex
	var readParquet parquetReadFunc
	return func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		mu.Lock()
		if readParquet == nil {
			var err error
			if readParquet, err = setUpParquetReader(filerClient, t, p); err != nil {
				mu.Unlock()
				return startPosition, false, err
			}
		}
		read := readParquet
		mu.Unlock()
		return read(startPosition, endOffset, stopTsNs, eachLogEntryFn)
	}
}

func setUpParquetReader(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) (parquetReadFunc, error) {
	partitionDir := topic.PartitionDir(t, p)

	lookupFileIdFn := filer.LookupFn(filerClient)

	// read topic conf from filer
	var topicConf *mq_pb.ConfigureTopicResponse
	var err error
	if err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		topicConf, err = t.ReadConfFile(client)
		return err
	}); err != nil {
		if !errors.Is(err, filer_pb.ErrNotFound) {
			return nil, fmt.Errorf("parquet reader of %s: %w", t, err)
		}
		// a topic without topic.conf has no schema to have compacted with
		return func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return startPosition, false, nil
		}, nil
	}
	// Get schema - prefer flat schema if available
	var recordType *schema_pb.RecordType
	if topicConf.GetMessageRecordType() != nil {
		// New flat schema format - use directly
		recordType = topicConf.GetMessageRecordType()
	}

	if recordType == nil || len(recordType.Fields) == 0 {
		// Return a no-op function if no schema is available
		return func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return startPosition, false, nil
		}, nil
	}
	// compaction keeps a schemaless message's bytes as they were in _value
	isSchemaless := isSchemalessRecordType(recordType)
	// files compacted before the _offset column existed lack it, and a row is read by column position
	recordTypeWithoutOffset := schema.NewRecordTypeBuilder(proto.Clone(recordType).(*schema_pb.RecordType)).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	recordType = schema.NewRecordTypeBuilder(proto.Clone(recordTypeWithoutOffset).(*schema_pb.RecordType)).
		WithField(SW_COLUMN_NAME_OFFSET, schema.TypeInt64).
		RecordTypeEnd()

	parquetLevels, err := schema.ToParquetLevels(recordType)
	var parquetLevelsWithoutOffset *schema.ParquetLevels
	if err == nil {
		parquetLevelsWithoutOffset, err = schema.ToParquetLevels(recordTypeWithoutOffset)
	}
	if err != nil {
		// a read that needs these rows fails rather than skipping them
		setupErr := fmt.Errorf("parquet schema of %s: %w", t, err)
		return func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return startPosition, false, setupErr
		}, nil
	}

	// eachFileFn reads a parquet file and calls eachLogEntryFn for each log entry
	eachFileFn := func(entry *filer_pb.Entry, eachLogEntryFn log_buffer.EachLogEntryFuncType, starTsNs, stopTsNs int64, startOffset, endOffset int64, isOffsetBased bool) (processedTsNs int64, isDone bool, err error) {
		// create readerAt for the parquet file
		fileSize := filer.FileSize(entry)
		visibleIntervals, err := filer.NonOverlappingVisibleIntervals(context.Background(), lookupFileIdFn, entry.Chunks, 0, int64(fileSize))
		if err != nil {
			return 0, false, fmt.Errorf("resolve chunks of %s: %w", entry.Name, err)
		}
		chunkViews := filer.ViewFromVisibleIntervals(visibleIntervals, 0, int64(fileSize))
		readerCache := filer.NewReaderCache(32, chunkCache, lookupFileIdFn, nil)
		readerAt := filer.NewChunkReaderAtFromClient(context.Background(), readerCache, chunkViews, int64(fileSize), filer.DefaultPrefetchCount)

		// create parquet reader
		parquetReader := parquet.NewReader(readerAt)
		fileRecordType, fileLevels := recordTypeWithoutOffset, parquetLevelsWithoutOffset
		_, hasOffsetColumn := parquetReader.Schema().Lookup(SW_COLUMN_NAME_OFFSET)
		if hasOffsetColumn {
			fileRecordType, fileLevels = recordType, parquetLevels
		}
		// a row's offset is real only where the file records its range; -1 keeps it out of offset reads
		hasOffsets := hasOffsetColumn && len(entry.Extended[mq.ExtendedAttrOffsetMin]) == 8
		rows := make([]parquet.Row, 128)
		for {
			rowCount, readErr := parquetReader.ReadRows(rows)

			// Process the rows first, even if EOF is returned
			for i := 0; i < rowCount; i++ {
				row := rows[i]
				// convert parquet row to schema_pb.RecordValue
				recordValue, err := schema.ToRecordValue(fileRecordType, fileLevels, row)
				if err != nil {
					return processedTsNs, false, fmt.Errorf("ToRecordValue failed: %w", err)
				}
				// rows of windows flushed across a reload are not in time order
				tsNs := recordValue.Fields[SW_COLUMN_NAME_TS].GetInt64Value()
				if tsNs <= starTsNs || (stopTsNs != 0 && tsNs > stopTsNs) {
					continue
				}

				offset := int64(-1)
				if offsetValue := recordValue.Fields[SW_COLUMN_NAME_OFFSET]; hasOffsets && offsetValue != nil {
					offset = offsetValue.GetInt64Value()
				}
				// rows below the offset must not reach a callback that stops after so many it cannot use
				if isOffsetBased && (offset < startOffset || offset >= endOffset) {
					continue
				}

				var data []byte
				if isSchemaless {
					data = recordValue.Fields[SW_COLUMN_NAME_VALUE].GetBytesValue()
				} else if data, err = proto.Marshal(recordValue); err != nil {
					return processedTsNs, false, fmt.Errorf("marshal record value: %w", err)
				}

				logEntry := &filer_pb.LogEntry{
					Key:    recordValue.Fields[SW_COLUMN_NAME_KEY].GetBytesValue(),
					TsNs:   tsNs,
					Data:   data,
					Offset: offset,
				}

				// Skip control entries without actual data
				if IsControlEntry(logEntry) {
					continue
				}

				// fmt.Printf(" parquet entry %s ts %v\n", string(logEntry.Key), time.Unix(0, logEntry.TsNs).UTC())

				if isDone, err = eachLogEntryFn(logEntry); err != nil {
					return processedTsNs, false, fmt.Errorf("process log entry %v: %w", logEntry, err)
				}
				processedTsNs = max(processedTsNs, tsNs)
				if isDone {
					return processedTsNs, true, nil
				}
			}

			// Check for end conditions after processing rows
			if readErr != nil {
				if readErr == io.EOF {
					return processedTsNs, false, nil
				}
				return processedTsNs, false, readErr
			}
			if rowCount == 0 {
				return processedTsNs, false, nil
			}
		}
	}

	index := &logFileIndex{}
	return func(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (lastReadPosition log_buffer.MessagePosition, isDone bool, err error) {
		startTsNs := startPosition.Time.UnixNano()
		isOffsetBased, startOffset := startPosition.IsOffsetBased, startPosition.Offset
		var processedTsNs int64
		var candidateFiles, listed []*filer_pb.Entry

		// a file is named after its first source log, so one named before the resume
		// second can still hold later rows; list from where every earlier file ends before it
		err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.SeaweedList(context.Background(), client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {
				if entry.IsDirectory {
					return nil
				}
				if !strings.HasSuffix(entry.Name, ".parquet") {
					return nil
				}
				listed = append(listed, entry)
				minTsNs, hasMin := logFileTsNs(entry, mq.ExtendedAttrTimestampMin)
				maxTsNs, hasMax := logFileTsNs(entry, mq.ExtendedAttrTimestampMax)
				if !hasMin || !hasMax {
					return nil
				}

				if stopTsNs != 0 && stopTsNs < minTsNs {
					return nil
				}

				if maxTsNs < startTsNs {
					return nil
				}
				if minOffset, maxOffset, ok := LogFileOffsets(entry); isOffsetBased && (!ok || maxOffset < startOffset || minOffset >= endOffset) {
					return nil
				}

				candidateFiles = append(candidateFiles, entry)
				return nil

			}, index.markBefore(startTsNs), true, math.MaxInt32)
		})
		if err != nil {
			return startPosition, false, err
		}
		index.add(listed)
		if isOffsetBased {
			sortByOffset(candidateFiles)
		}
		nextOffset := int64(-1)
		deliver := func(logEntry *filer_pb.LogEntry) (bool, error) {
			nextOffset = max(nextOffset, logEntry.Offset+1)
			return eachLogEntryFn(logEntry)
		}
		for _, entry := range candidateFiles {
			var fileTsNs int64
			fileTsNs, isDone, err = eachFileFn(entry, deliver, startTsNs, stopTsNs, startOffset, endOffset, isOffsetBased)
			processedTsNs = max(processedTsNs, fileTsNs)
			if err != nil || isDone {
				break
			}
		}
		if isOffsetBased {
			lastReadPosition = startPosition
			if nextOffset > startOffset {
				lastReadPosition = log_buffer.NewMessagePositionFromOffset(nextOffset)
			}
			return
		}
		lastReadPosition = log_buffer.NewMessagePosition(processedTsNs, -2)
		return
	}, nil
}
