package logstore

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	SW_COLUMN_NAME_TS     = "_ts_ns"
	SW_COLUMN_NAME_KEY    = "_key"
	SW_COLUMN_NAME_OFFSET = "_offset"
	SW_COLUMN_NAME_VALUE  = "_value"
)

func CompactTopicPartitions(filerClient filer_pb.FilerClient, t topic.Topic, timeAgo time.Duration, recordType *schema_pb.RecordType, preference *operation.StoragePreference) error {
	// list the topic partition versions
	topicVersions, err := collectTopicVersions(filerClient, t, timeAgo)
	if err != nil {
		return fmt.Errorf("list topic files: %w", err)
	}

	// compact the partitions; one that fails does not stop the others
	var failed []error
	for _, topicVersion := range topicVersions {
		partitions, err := collectTopicVersionsPartitions(filerClient, t, topicVersion)
		if err != nil {
			failed = append(failed, fmt.Errorf("list partitions %s/%s/%s: %v", t.Namespace, t.Name, topicVersion, err))
			continue
		}
		for _, partition := range partitions {
			err := compactTopicPartition(filerClient, t, timeAgo, recordType, partition, preference)
			if err != nil {
				failed = append(failed, fmt.Errorf("compact partition %s/%s/%s/%s: %w", t.Namespace, t.Name, topicVersion, partition, err))
			}
		}
	}
	return errors.Join(failed...)
}

func collectTopicVersions(filerClient filer_pb.FilerClient, t topic.Topic, timeAgo time.Duration) (partitionVersions []time.Time, err error) {
	err = filer_pb.ReadDirAllEntries(context.Background(), filerClient, util.FullPath(t.Dir()), "", func(entry *filer_pb.Entry, isLast bool) error {
		t, err := topic.ParseTopicVersion(entry.Name)
		if err != nil {
			// skip non-partition directories
			return nil
		}
		if t.Unix() < time.Now().Unix()-int64(timeAgo/time.Second) {
			partitionVersions = append(partitionVersions, t)
		}
		return nil
	})
	return
}

func collectTopicVersionsPartitions(filerClient filer_pb.FilerClient, t topic.Topic, topicVersion time.Time) (partitions []topic.Partition, err error) {
	version := topicVersion.Format(topic.PartitionGenerationFormat)
	err = filer_pb.ReadDirAllEntries(context.Background(), filerClient, util.FullPath(t.Dir()).Child(version), "", func(entry *filer_pb.Entry, isLast bool) error {
		if !entry.IsDirectory {
			return nil
		}
		start, stop := topic.ParsePartitionBoundary(entry.Name)
		if start != stop {
			partitions = append(partitions, topic.Partition{
				RangeStart: start,
				RangeStop:  stop,
				RingSize:   topic.PartitionCount,
				UnixTimeNs: topicVersion.UnixNano(),
			})
		}
		return nil
	})
	return
}

func compactTopicPartition(filerClient filer_pb.FilerClient, t topic.Topic, timeAgo time.Duration, recordType *schema_pb.RecordType, partition topic.Partition, preference *operation.StoragePreference) error {
	partitionDir := topic.PartitionDir(t, partition)

	// compact the partition directory
	return compactTopicPartitionDir(filerClient, t.Name, partitionDir, timeAgo, recordType, preference)
}

func compactTopicPartitionDir(filerClient filer_pb.FilerClient, topicName, partitionDir string, timeAgo time.Duration, recordType *schema_pb.RecordType, preference *operation.StoragePreference) error {
	// read all existing parquet files
	maxTsNs, compacted, err := readAllParquetFiles(filerClient, partitionDir)
	if err != nil {
		return err
	}

	// read all log files
	logFiles, err := readAllLogFiles(filerClient, partitionDir, timeAgo, maxTsNs, compacted)
	if err != nil {
		return err
	}
	if len(logFiles) == 0 {
		return nil
	}

	// offset reads deliver a file's rows as stored, and names sort out of offset order under clock skew.
	// Sorted before grouping, no file above one that ends the run is written first
	sortByOffset(logFiles)

	// divide log files into groups of 128MB
	logFileGroups := groupFilesBySize(logFiles, 128*1024*1024)

	// readers place each row by its offset, so every file keeps the column
	if !slices.ContainsFunc(recordType.Fields, func(field *schema_pb.Field) bool { return field.Name == SW_COLUMN_NAME_OFFSET }) {
		recordType = schema.NewRecordTypeBuilder(proto.Clone(recordType).(*schema_pb.RecordType)).
			WithField(SW_COLUMN_NAME_OFFSET, schema.TypeInt64).
			RecordTypeEnd()
	}

	// write to parquet file
	parquetLevels, err := schema.ToParquetLevels(recordType)
	if err != nil {
		return fmt.Errorf("ToParquetLevels failed %+v: %v", recordType, err)
	}

	// create a parquet schema
	parquetSchema, err := schema.ToParquetSchema(topicName, recordType)
	if err != nil {
		return fmt.Errorf("ToParquetSchema failed: %w", err)
	}

	// TODO parallelize the writing
	for _, logFileGroup := range logFileGroups {
		if err = writeLogFilesToParquet(filerClient, partitionDir, recordType, logFileGroup, parquetSchema, parquetLevels, preference); err != nil {
			return err
		}
	}

	return nil
}

// lostInParquet is why a log file is not compacted: a message of it would not come back from parquet
type lostInParquet string

func (reason lostInParquet) Error() string { return string(reason) }

// isRecordOf reports whether record is a record of recordType that parquet keeps in full. Other bytes
// can unmarshal too, as unknown fields or as fields the topic does not have, and would be lost.
func isRecordOf(record *schema_pb.RecordValue, recordType *schema_pb.RecordType, key []byte) bool {
	// the key's fields, decoded at the first field that copies one
	var keyRecord *schema_pb.RecordValue
	// isKeyCopy reports whether a field repeats part of the key, which has a column of its own: the
	// Kafka gateway adds the fields of a schematized key to the record as key_<field>
	isKeyCopy := func(name string, value *schema_pb.Value) bool {
		field, found := strings.CutPrefix(name, "key_")
		if !found {
			return false
		}
		// the gateway stores such a key as the record of its fields
		if keyRecord == nil {
			keyRecord = &schema_pb.RecordValue{}
			if proto.Unmarshal(key, keyRecord) != nil {
				keyRecord.Reset()
			}
		}
		return proto.Equal(keyRecord.Fields[field], value)
	}

	declared := 0
	for name, value := range record.Fields {
		field := fieldNamed(recordType, name)
		if field == nil {
			if !isKeyCopy(name, value) {
				return false
			}
			continue
		}
		if !hasColumns(field.Type, value) {
			return false
		}
		declared++
	}
	return declared > 0 && !omitsComposite(recordType, record.Fields) && len(record.ProtoReflect().GetUnknown()) == 0
}

// omitsComposite reports whether fields leave out a record or list of recordType, which parquet gives
// back as an empty record or a list of one empty element, as it does a null one.
func omitsComposite(recordType *schema_pb.RecordType, fields map[string]*schema_pb.Value) bool {
	for _, field := range recordType.GetFields() {
		switch field.GetType().GetKind().(type) {
		case *schema_pb.Type_RecordType, *schema_pb.Type_ListType:
			if _, found := fields[field.Name]; !found {
				return true
			}
		}
	}
	return false
}

func fieldNamed(recordType *schema_pb.RecordType, name string) *schema_pb.Field {
	for _, field := range recordType.GetFields() {
		if field.Name == name {
			return field
		}
	}
	return nil
}

// hasColumns reports whether parquet gives value back as it is. It has no column for a nested field
// the type lacks or for a list of records, reads a null or empty list back as one empty element and a
// null record as an empty one, and drops unknown bytes. Scalars are checked as they are written.
func hasColumns(fieldType *schema_pb.Type, value *schema_pb.Value) bool {
	if len(value.ProtoReflect().GetUnknown()) > 0 {
		return false
	}
	switch t := fieldType.GetKind().(type) {
	case *schema_pb.Type_RecordType:
		record := value.GetRecordValue()
		for name, v := range record.GetFields() {
			if field := fieldNamed(t.RecordType, name); field == nil || !hasColumns(field.Type, v) {
				return false
			}
		}
		return record != nil && !omitsComposite(t.RecordType, record.Fields) && len(record.ProtoReflect().GetUnknown()) == 0
	case *schema_pb.Type_ListType:
		elementType := t.ListType.GetElementType()
		if _, scalar := elementType.GetKind().(*schema_pb.Type_ScalarType); !scalar {
			return false
		}
		list := value.GetListValue()
		for _, element := range list.GetValues() {
			if element.GetKind() == nil || !hasColumns(elementType, element) {
				return false
			}
		}
		return len(list.GetValues()) > 0 && len(list.ProtoReflect().GetUnknown()) == 0
	}
	// a timestamp, date, time or decimal is written without its own unknown bytes
	kept := true
	value.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		kept = field.Message() == nil || len(v.Message().GetUnknown()) == 0
		return kept
	})
	return kept
}

// groupFilesBySize also keeps files that record no offsets apart from those that do,
// as a parquet file keeps its rows' offsets only when every source records them.
func groupFilesBySize(logFiles []*filer_pb.Entry, maxGroupSize int64) (logFileGroups [][]*filer_pb.Entry) {
	var logFileGroup []*filer_pb.Entry
	var groupSize int64
	for _, logFile := range logFiles {
		if len(logFileGroup) > 0 && (groupSize+int64(logFile.Attributes.FileSize) > maxGroupSize || recordsOffsetRange(logFile) != recordsOffsetRange(logFileGroup[0])) {
			logFileGroups = append(logFileGroups, logFileGroup)
			logFileGroup = nil
			groupSize = 0
		}
		logFileGroup = append(logFileGroup, logFile)
		groupSize += int64(logFile.Attributes.FileSize)
	}
	if len(logFileGroup) > 0 {
		logFileGroups = append(logFileGroups, logFileGroup)
	}
	return
}

// readAllLogFiles lists the log files no parquet file holds yet. A compacted file is
// known by name from the parquet sources; a log file named by its start second only
// is also taken as compacted when that second is not after maxTsNs.
func readAllLogFiles(filerClient filer_pb.FilerClient, partitionDir string, timeAgo time.Duration, maxTsNs int64, compacted map[string]bool) (logFiles []*filer_pb.Entry, err error) {
	err = filer_pb.ReadDirAllEntries(context.Background(), filerClient, util.FullPath(partitionDir), "", func(entry *filer_pb.Entry, isLast bool) error {
		if strings.HasSuffix(entry.Name, ".parquet") {
			return nil
		}
		if entry.Attributes.Crtime > time.Now().Unix()-int64(timeAgo/time.Second) {
			return nil
		}
		logTime, err := topic.ParseLogFileTime(entry.Name)
		if err != nil {
			// glog.Warningf("parse log time %s: %v", entry.Name, err)
			return nil
		}
		if compacted[entry.Name] {
			return nil
		}
		if entry.Name == topic.LogFileTimePrefix(entry.Name) && maxTsNs > 0 && logTime.UnixNano() <= maxTsNs {
			return nil
		}
		logFiles = append(logFiles, entry)
		return nil
	})
	return
}

// readAllParquetFiles reports the log files the parquet files name as their sources, and
// maxTsNs, up to which a file named by its second alone is taken as compacted: the newest
// row of the parquet files that name no source, and of those made from such files, which
// record no offsets, up to the first one they name.
func readAllParquetFiles(filerClient filer_pb.FilerClient, partitionDir string) (maxTsNs int64, compacted map[string]bool, err error) {
	compacted = make(map[string]bool)
	err = filer_pb.ReadDirAllEntries(context.Background(), filerClient, util.FullPath(partitionDir), "", func(entry *filer_pb.Entry, isLast bool) error {
		if !strings.HasSuffix(entry.Name, ".parquet") {
			return nil
		}
		if len(entry.Extended) == 0 {
			return nil
		}
		var sources []string
		named := json.Unmarshal(entry.Extended[mq.ExtendedAttrSources], &sources) == nil
		for _, source := range sources {
			compacted[source] = true
		}
		// offset order can compact a file named later than one left behind, so one that names its
		// sources and records offsets bounds nothing by time
		if named && recordsOffsetRange(entry) {
			return nil
		}

		// read max ts
		maxTsBytes := entry.Extended[mq.ExtendedAttrTimestampMax]
		if len(maxTsBytes) != 8 {
			return nil
		}
		maxTs := int64(binary.BigEndian.Uint64(maxTsBytes))
		// a run that stopped left the files named after its sources, whatever the times of its rows
		for _, source := range sources {
			if named, err := topic.ParseLogFileTime(source); err == nil {
				maxTs = min(maxTs, named.UnixNano()-1)
			}
		}
		if maxTsNs == 0 || maxTs > maxTsNs {
			maxTsNs = maxTs
		}
		return nil
	})
	return
}

// isSchemalessRecordType checks if the recordType represents a schema-less topic
// Schema-less topics only have system fields: _ts_ns, _key, and _value
func isSchemalessRecordType(recordType *schema_pb.RecordType) bool {
	if recordType == nil {
		return false
	}

	// Count only non-system data fields (exclude _ts_ns and _key which are always present)
	// Schema-less topics should only have _value as the data field
	hasValue := false
	dataFieldCount := 0

	for _, field := range recordType.Fields {
		switch field.Name {
		case SW_COLUMN_NAME_TS, SW_COLUMN_NAME_KEY, SW_COLUMN_NAME_OFFSET:
			// System fields - ignore
			continue
		case SW_COLUMN_NAME_VALUE:
			hasValue = true
			dataFieldCount++
		default:
			// Any other field means it's not schema-less
			dataFieldCount++
		}
	}

	// Schema-less = only has _value field as the data field (plus system fields)
	return hasValue && dataFieldCount == 1
}

func writeLogFilesToParquet(filerClient filer_pb.FilerClient, partitionDir string, recordType *schema_pb.RecordType, logFileGroups []*filer_pb.Entry, parquetSchema *parquet.Schema, parquetLevels *schema.ParquetLevels, preference *operation.StoragePreference) (err error) {

	tempFile, err := os.CreateTemp(".", "t*.parquet")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer func() {
		tempFile.Close()
		os.Remove(tempFile.Name())
	}()

	// Enable column statistics for fast aggregation queries
	writer := parquet.NewWriter(tempFile, parquetSchema,
		parquet.Compression(&zstd.Codec{Level: zstd.DefaultLevel}),
		parquet.DataPageStatistics(true), // Enable column statistics
	)
	rowBuilder := parquet.NewRowBuilder(parquetSchema)

	var startTsNs, stopTsNs int64
	minOffset, maxOffset, hasOffsets := sourcesOffsetRange(logFileGroups)
	isSchemaless := isSchemalessRecordType(recordType)

	var left error
	converted := make(map[*filer_pb.Entry]bool)
	for _, logFile := range logFileGroups {
		var rows []parquet.Row
		var fileStartTsNs, fileStopTsNs int64
		err := IterateLogEntries(filerClient, logFile, func(entry *filer_pb.LogEntry) error {

			// Skip control entries without actual data (same logic as read operations)
			if IsControlEntry(entry) {
				return nil
			}
			// a schematized row cannot tell a deletion, and without it the key's older value would stand
			if !isSchemaless && len(entry.Data) == 0 {
				return lostInParquet(fmt.Sprintf("offset %d is a deletion", entry.Offset))
			}

			// timestamps are not ordered across reloads, so take the extremes, not the ends
			if fileStartTsNs == 0 || entry.TsNs < fileStartTsNs {
				fileStartTsNs = entry.TsNs
			}
			fileStopTsNs = max(fileStopTsNs, entry.TsNs)

			// write to parquet file
			rowBuilder.Reset()

			record := &schema_pb.RecordValue{}

			if isSchemaless {
				// For schema-less topics, put raw entry.Data into _value field
				record.Fields = make(map[string]*schema_pb.Value)
				record.Fields[SW_COLUMN_NAME_VALUE] = &schema_pb.Value{
					Kind: &schema_pb.Value_BytesValue{
						BytesValue: entry.Data,
					},
				}
			} else {
				// For schematized topics, unmarshal entry.Data as RecordValue
				if err := proto.Unmarshal(entry.Data, record); err != nil || !isRecordOf(record, recordType, entry.Key) {
					return lostInParquet(fmt.Sprintf("offset %d is not a record of the topic's schema", entry.Offset))
				}
			}

			// an entry's offset is only real when its file records a range; otherwise the column stays null
			if hasOffsets {
				record.Fields[SW_COLUMN_NAME_OFFSET] = &schema_pb.Value{
					Kind: &schema_pb.Value_Int64Value{
						Int64Value: entry.Offset,
					},
				}
			}

			// Add system columns (for both schematized and schema-less topics)
			record.Fields[SW_COLUMN_NAME_TS] = &schema_pb.Value{
				Kind: &schema_pb.Value_Int64Value{
					Int64Value: entry.TsNs,
				},
			}

			// Handle nil key bytes to prevent growslice panic in parquet-go
			keyBytes := entry.Key
			if keyBytes == nil {
				keyBytes = []byte{} // Use empty slice instead of nil
			}
			record.Fields[SW_COLUMN_NAME_KEY] = &schema_pb.Value{
				Kind: &schema_pb.Value_BytesValue{
					BytesValue: keyBytes,
				},
			}

			if err := schema.AddRecordValue(rowBuilder, recordType, parquetLevels, record); err != nil {
				return lostInParquet(fmt.Sprintf("offset %d: %v", entry.Offset, err))
			}

			// Build row and normalize any nil ByteArray values to empty slices
			row := rowBuilder.Row()
			for i, value := range row {
				if value.Kind() == parquet.ByteArray {
					if value.ByteArray() == nil {
						row[i] = parquet.ByteArrayValue([]byte{})
					}
				}
			}

			rows = append(rows, row)

			return nil

		})
		var reason lostInParquet
		if errors.As(err, &reason) {
			// the later files stay logs too: reads take parquet only below the first log file
			left = fmt.Errorf("left %s and the files after it as logs: %w", logFile.Name, reason)
			break
		}
		if err != nil {
			return fmt.Errorf("iterate log entry %v/%v: %w", partitionDir, logFile.Name, err)
		}

		// Nil ByteArray handling is done during row creation

		// Write all rows in a single call
		if _, err := writer.WriteRows(rows); err != nil {
			return fmt.Errorf("write rows: %w", err)
		}
		converted[logFile] = true
		if startTsNs == 0 || fileStartTsNs != 0 && fileStartTsNs < startTsNs {
			startTsNs = fileStartTsNs
		}
		stopTsNs = max(stopTsNs, fileStopTsNs)
	}

	// the parquet file stands for the converted files alone
	logFileGroups = slices.DeleteFunc(slices.Clone(logFileGroups), func(logFile *filer_pb.Entry) bool { return !converted[logFile] })
	if len(logFileGroups) == 0 {
		return left
	}
	minOffset, maxOffset, hasOffsets = sourcesOffsetRange(logFileGroups)

	if err := writer.Close(); err != nil {
		return fmt.Errorf("close writer: %w", err)
	}

	// write to parquet file to partitionDir
	// log file names are unique, so groups that start in one second keep apart
	parquetFileName := logFileGroups[0].Name + ".parquet"

	// Collect source log file names and buffer_start metadata for deduplication
	var sourceLogFiles []string
	var earliestBufferStart int64
	for _, logFile := range logFileGroups {
		sourceLogFiles = append(sourceLogFiles, logFile.Name)

		// Extract buffer_start from log file metadata
		if bufferStart := getBufferStartFromLogFile(logFile); bufferStart > 0 {
			if earliestBufferStart == 0 || bufferStart < earliestBufferStart {
				earliestBufferStart = bufferStart
			}
		}
	}

	if err := saveParquetFileToPartitionDir(filerClient, tempFile, partitionDir, parquetFileName, preference, startTsNs, stopTsNs, sourceLogFiles, earliestBufferStart, minOffset, maxOffset, hasOffsets); err != nil {
		return fmt.Errorf("save parquet file %s: %v", parquetFileName, err)
	}

	return left

}

// sourcesOffsetRange is the offset range the source log files record, which may
// start at offset 0; ok is false unless every source records its range.
func sourcesOffsetRange(logFiles []*filer_pb.Entry) (minOffset, maxOffset int64, ok bool) {
	var r mq.OffsetRange
	for _, logFile := range logFiles {
		if !recordsOffsetRange(logFile) {
			return 0, 0, false
		}
		r.Add(logFile)
	}
	minOffset, highWaterMark := r.Bounds()
	return minOffset, highWaterMark - 1, len(logFiles) > 0
}

func recordsOffsetRange(logFile *filer_pb.Entry) bool {
	return len(logFile.Extended[mq.ExtendedAttrOffsetMin]) == 8 && len(logFile.Extended[mq.ExtendedAttrOffsetMax]) == 8
}

func saveParquetFileToPartitionDir(filerClient filer_pb.FilerClient, sourceFile *os.File, partitionDir, parquetFileName string, preference *operation.StoragePreference, startTsNs, stopTsNs int64, sourceLogFiles []string, earliestBufferStart int64, minOffset, maxOffset int64, hasOffsets bool) error {
	var conf *filer_pb.GetFilerConfigurationResponse
	if err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		conf, err = client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
		return err
	}); err != nil {
		return fmt.Errorf("read filer configuration: %w", err)
	}

	uploader, err := operation.NewUploader()
	if err != nil {
		return fmt.Errorf("new uploader: %w", err)
	}

	// get file size
	fileInfo, err := sourceFile.Stat()
	if err != nil {
		return fmt.Errorf("stat source file: %w", err)
	}

	// upload file in chunks
	chunkSize := int64(4 * 1024 * 1024)
	chunkCount := (fileInfo.Size() + chunkSize - 1) / chunkSize
	entry := &filer_pb.Entry{
		Name: parquetFileName,
		Attributes: &filer_pb.FuseAttributes{
			Crtime:   time.Now().Unix(),
			Mtime:    time.Now().Unix(),
			FileMode: uint32(os.FileMode(0644)),
			FileSize: uint64(fileInfo.Size()),
			Mime:     "application/vnd.apache.parquet",
		},
	}
	entry.Extended = make(map[string][]byte)
	minTsBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(minTsBytes, uint64(startTsNs))
	entry.Extended[mq.ExtendedAttrTimestampMin] = minTsBytes
	maxTsBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(maxTsBytes, uint64(stopTsNs))
	entry.Extended[mq.ExtendedAttrTimestampMax] = maxTsBytes

	// Add offset range metadata for Kafka integration (same as regular log files)
	if hasOffsets && maxOffset >= minOffset {
		minOffsetBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(minOffsetBytes, uint64(minOffset))
		entry.Extended[mq.ExtendedAttrOffsetMin] = minOffsetBytes

		maxOffsetBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(maxOffsetBytes, uint64(maxOffset))
		entry.Extended[mq.ExtendedAttrOffsetMax] = maxOffsetBytes
	}

	// Store source log files for deduplication (JSON-encoded list)
	if len(sourceLogFiles) > 0 {
		sourceLogFilesJson, _ := json.Marshal(sourceLogFiles)
		entry.Extended[mq.ExtendedAttrSources] = sourceLogFilesJson
	}

	// Store earliest buffer_start for precise broker deduplication
	if earliestBufferStart > 0 {
		bufferStartBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(bufferStartBytes, uint64(earliestBufferStart))
		entry.Extended[mq.ExtendedAttrBufferStart] = bufferStartBytes
	}

	for i := int64(0); i < chunkCount; i++ {
		fileId, uploadResult, err, _ := uploader.UploadWithRetry(
			filerClient,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: preference.Replication,
				Collection:  preference.Collection,
				TtlSec:      0, // TODO set ttl
				DiskType:    preference.DiskType,
				Path:        partitionDir + "/" + parquetFileName,
			},
			&operation.UploadOption{
				Filename:          parquetFileName,
				Cipher:            conf.Cipher,
				IsInputCompressed: false,
				MimeType:          "application/vnd.apache.parquet",
				PairMap:           nil,
			},
			io.NewSectionReader(sourceFile, i*chunkSize, chunkSize),
		)
		if err != nil {
			return fmt.Errorf("upload chunk %d: %v", i, err)
		}
		if uploadResult.Error != "" {
			return fmt.Errorf("upload result: %v", uploadResult.Error)
		}
		entry.Chunks = append(entry.Chunks, uploadResult.ToPbFileChunk(fileId, i*chunkSize, time.Now().UnixNano()))
	}

	// write the entry to partitionDir
	if err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(context.Background(), client, &filer_pb.CreateEntryRequest{
			Directory: partitionDir,
			Entry:     entry,
		})
	}); err != nil {
		return fmt.Errorf("create entry: %w", err)
	}

	return nil
}

// IterateLogEntries reads every message of a log file, failing rather than
// leaving out any it cannot read: compaction deletes the file afterwards, and
// a query must not come up short.
func IterateLogEntries(filerClient filer_pb.FilerClient, logFile *filer_pb.Entry, eachLogEntryFn func(entry *filer_pb.LogEntry) error) error {
	if len(logFile.Content) > 0 {
		// skip .offset files
		return nil
	}
	for _, chunk := range logFile.Chunks {
		if chunk.IsChunkManifest {
			return fmt.Errorf("%s: unexpected chunk manifest", logFile.Name)
		}
	}
	iter := filer.NewLogFileIterator(filer.NewFilerChunkLocator(filerClient), logFile.Name, logFile.Chunks, 0, 0)
	defer iter.Close()
	for {
		logEntry, err := iter.Next()
		if err == io.EOF {
			if iter.Skipped() {
				return fmt.Errorf("%s could not be read to its end", logFile.Name)
			}
			return nil
		}
		if err != nil {
			return err
		}
		if err := eachLogEntryFn(logEntry); err != nil {
			return err
		}
	}
}

// getBufferStartFromLogFile extracts the buffer_start index from log file extended metadata
func getBufferStartFromLogFile(logFile *filer_pb.Entry) int64 {
	if logFile.Extended == nil {
		return 0
	}

	// Parse buffer_start binary format
	if startData, exists := logFile.Extended["buffer_start"]; exists {
		if len(startData) == 8 {
			startIndex := int64(binary.BigEndian.Uint64(startData))
			if startIndex > 0 {
				return startIndex
			}
		}
	}

	return 0
}
