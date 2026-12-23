package topictable

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math/big"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/protobuf/proto"
)

// readBatchRows is how many rows a data file is read in at a time.
const readBatchRows = 1024

var dataFileChunkCache = chunk_cache.NewChunkCacheInMemory(256 * 8 << 20)

// PartitionView is what a view of a table holds of one partition.
type PartitionView struct {
	view *View
	name string
}

// Partition is what v holds of partition name, a _partition value.
func (v *View) Partition(name string) *PartitionView {
	return &PartitionView{view: v, name: name}
}

// Mark is the partition's table high-water mark.
func (p *PartitionView) Mark() int64 {
	return p.view.Mark(p.name)
}

// Read delivers the partition's rows as log entries in offset order: from
// startPosition's offset up to, not including, endOffset for an offset read;
// those after its time and up to stopTsNs, if set, below endOffset for a time
// read. Data files and their row groups are skipped by their offset and time
// bounds. It returns the position after the last row delivered.
func (p *PartitionView) Read(startPosition log_buffer.MessagePosition, endOffset, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
	r := rowRange{offsetBased: startPosition.IsOffsetBased, endOffset: endOffset, stopTsNs: stopTsNs}
	if r.offsetBased {
		r.startOffset = startPosition.Offset
	} else {
		r.startTsNs = startPosition.Time.UnixNano()
	}
	nextOffset := int64(-1)
	var processedTsNs int64
	deliver := func(entry *filer_pb.LogEntry) (bool, error) {
		nextOffset = entry.Offset + 1
		processedTsNs = max(processedTsNs, entry.TsNs)
		return eachLogEntryFn(entry)
	}
	var files []DataFile
	for _, f := range p.view.Files(p.name) {
		if r.overlaps(f.MinOffset, f.MaxOffset, f.MinTsNs, f.MaxTsNs) {
			files = append(files, f)
		}
	}
	done, err := p.view.readMerged(context.Background(), files, r, deliver)
	if err != nil {
		return startPosition, false, err
	}
	if r.offsetBased {
		if nextOffset > r.startOffset {
			return log_buffer.NewMessagePositionFromOffset(nextOffset), done, nil
		}
		return startPosition, done, nil
	}
	return log_buffer.NewMessagePosition(processedTsNs, -2), done, nil
}

// readMerged delivers the rows of files r wants in offset order, merging
// those of files whose offset ranges overlap, as a rewrite can leave them,
// and passing over an offset a second file holds again. A file is opened
// only once no row before its lowest possible offset is left to deliver, so
// a short read opens the files it reads and no more.
func (v *View) readMerged(ctx context.Context, files []DataFile, r rowRange, deliver log_buffer.EachLogEntryFuncType) (bool, error) {
	pending := &mergeHeap{}
	for _, f := range files {
		key := f.MinOffset
		if r.offsetBased {
			key = max(key, r.startOffset)
		}
		heap.Push(pending, &mergeStream{file: f, key: key})
	}
	defer func() {
		for _, s := range *pending {
			if s.stop != nil {
				s.stop()
			}
		}
	}()
	delivered := int64(-1)
	for pending.Len() > 0 {
		s := heap.Pop(pending).(*mergeStream)
		if s.next == nil {
			s.open(ctx, v, r)
		} else {
			entry := s.head
			if entry.Offset != delivered {
				delivered = entry.Offset
				if done, err := deliver(entry); err != nil || done {
					s.stop()
					return done, err
				}
			}
		}
		if s.head, s.ok = s.next(); !s.ok {
			s.stop()
			if s.err != nil {
				return false, fmt.Errorf("read %s: %w", s.file.Path, s.err)
			}
			continue
		}
		s.key = s.head.Offset
		heap.Push(pending, s)
	}
	return false, nil
}

// mergeStream is one data file in a merged read: unopened, keyed by the
// lowest offset it can hold, then keyed by the offset of its next row.
type mergeStream struct {
	file DataFile
	key  int64
	next func() (*filer_pb.LogEntry, bool)
	stop func()
	head *filer_pb.LogEntry
	ok   bool
	err  error
}

func (s *mergeStream) open(ctx context.Context, v *View, r rowRange) {
	s.next, s.stop = iter.Pull(func(yield func(*filer_pb.LogEntry) bool) {
		_, s.err = v.readDataFile(ctx, s.file, r, func(entry *filer_pb.LogEntry) (bool, error) {
			return !yield(entry), nil
		})
	})
}

type mergeHeap []*mergeStream

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	// an unopened file goes first on a tie: it may hold that offset too
	return h[i].key < h[j].key || (h[i].key == h[j].key && h[i].next == nil && h[j].next != nil)
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(*mergeStream)) }
func (h *mergeHeap) Pop() any {
	old := *h
	s := old[len(old)-1]
	*h = old[:len(old)-1]
	return s
}

// rowRange is the rows a read wants.
type rowRange struct {
	offsetBased bool
	startOffset int64 // offset reads take offsets from it
	startTsNs   int64 // time reads take rows after it
	stopTsNs    int64 // and up to it, when set
	endOffset   int64
}

func (r rowRange) overlaps(minOffset, maxOffset, minTsNs, maxTsNs int64) bool {
	if minOffset >= r.endOffset {
		return false
	}
	if r.offsetBased {
		return maxOffset >= r.startOffset
	}
	return maxTsNs > r.startTsNs && (r.stopTsNs == 0 || minTsNs <= r.stopTsNs)
}

func (r rowRange) wants(offset, tsNs int64) bool {
	if offset >= r.endOffset {
		return false
	}
	if r.offsetBased {
		return offset >= r.startOffset
	}
	return tsNs > r.startTsNs && (r.stopTsNs == 0 || tsNs <= r.stopTsNs)
}

func (v *View) openDataFile(ctx context.Context, f DataFile) (parquet.ReaderAtSeeker, error) {
	entry, err := lookupFile(ctx, v.filers, f.Path)
	if err != nil {
		return nil, err
	}
	if len(entry.Content) > 0 {
		return bytes.NewReader(entry.Content), nil
	}
	lookupFileIdFn := filer.LookupFn(v.filers)
	size := int64(filer.FileSize(entry))
	visibleIntervals, err := filer.NonOverlappingVisibleIntervals(ctx, lookupFileIdFn, entry.Chunks, 0, size)
	if err != nil {
		return nil, fmt.Errorf("resolve chunks: %w", err)
	}
	chunkViews := filer.ViewFromVisibleIntervals(visibleIntervals, 0, size)
	readerCache := filer.NewReaderCache(32, dataFileChunkCache, lookupFileIdFn, nil)
	readerAt := filer.NewChunkReaderAtFromClient(ctx, readerCache, chunkViews, size, filer.DefaultPrefetchCount)
	return io.NewSectionReader(readerAt, 0, size), nil
}

// readDataFile delivers the rows of f that r wants, reading only the row
// groups whose _offset and _ts_ns statistics overlap r.
func (v *View) readDataFile(ctx context.Context, f DataFile, r rowRange, deliver log_buffer.EachLogEntryFuncType) (bool, error) {
	src, err := v.openDataFile(ctx, f)
	if err != nil {
		return false, err
	}
	pf, err := file.NewParquetReader(src)
	if err != nil {
		return false, err
	}
	defer pf.Close()
	md := pf.MetaData()
	offsetColumn, tsColumn := md.Schema.ColumnIndexByName(OffsetColumn), md.Schema.ColumnIndexByName(TsNsColumn)
	var rowGroups []int
	for i := 0; i < pf.NumRowGroups(); i++ {
		rg := md.RowGroup(i)
		minOffset, maxOffset, ok := int64Stats(rg, offsetColumn)
		if !ok {
			minOffset, maxOffset = f.MinOffset, f.MaxOffset
		}
		minTsNs, maxTsNs, ok := int64Stats(rg, tsColumn)
		if !ok {
			minTsNs, maxTsNs = f.MinTsNs, f.MaxTsNs
		}
		if r.overlaps(minOffset, maxOffset, minTsNs, maxTsNs) {
			rowGroups = append(rowGroups, i)
		}
	}
	if len(rowGroups) == 0 {
		return false, nil
	}
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: readBatchRows}, memory.DefaultAllocator)
	if err != nil {
		return false, err
	}
	rr, err := fr.GetRecordReader(ctx, nil, rowGroups)
	if err != nil {
		return false, err
	}
	defer rr.Release()
	rows, err := v.newRowReader(rr.Schema())
	if err != nil {
		return false, err
	}
	for rr.Next() {
		batch := rr.RecordBatch()
		for i := 0; i < int(batch.NumRows()); i++ {
			entry, err := rows.entry(batch, i, r)
			if err != nil {
				return false, err
			}
			if entry == nil {
				continue
			}
			if done, err := deliver(entry); err != nil || done {
				return done, err
			}
		}
	}
	if err := rr.Err(); err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	return false, nil
}

func int64Stats(rg *metadata.RowGroupMetaData, column int) (int64, int64, bool) {
	if column < 0 {
		return 0, 0, false
	}
	chunk, err := rg.ColumnChunk(column)
	if err != nil {
		return 0, 0, false
	}
	if set, err := chunk.StatsSet(); err != nil || !set {
		return 0, 0, false
	}
	stats, err := chunk.Statistics()
	if err != nil || stats == nil || !stats.HasMinMax() {
		return 0, 0, false
	}
	typed, ok := stats.(*metadata.Int64Statistics)
	if !ok {
		return 0, 0, false
	}
	return typed.Min(), typed.Max(), true
}

// rowReader turns rows of a data file back into the log entries they were
// copied from, its columns matched to the table's by field id, else by name.
type rowReader struct {
	offset, tsNs, key, value int
	fields                   []recordColumn
}

type recordColumn struct {
	index int
	name  string
	t     iceberg.Type
}

func (v *View) newRowReader(schema *arrow.Schema) (*rowReader, error) {
	r := &rowReader{offset: -1, tsNs: -1, key: -1, value: -1}
	for i, af := range schema.Fields() {
		field, ok := v.tableField(af)
		if !ok {
			continue
		}
		switch field.Name {
		case OffsetColumn:
			r.offset = i
		case TsNsColumn:
			r.tsNs = i
		case KeyColumn:
			r.key = i
		case ValueColumn:
			r.value = i
		case PartitionColumn, TsColumn:
		default:
			r.fields = append(r.fields, recordColumn{index: i, name: field.Name, t: field.Type})
		}
	}
	if r.offset < 0 || r.tsNs < 0 {
		return nil, fmt.Errorf("data file has no %s or %s column", OffsetColumn, TsNsColumn)
	}
	return r, nil
}

func (v *View) tableField(af arrow.Field) (iceberg.NestedField, bool) {
	if id, ok := arrowFieldID(af); ok {
		return v.schema.FindFieldByID(id)
	}
	return v.schema.FindFieldByName(af.Name)
}

func arrowFieldID(af arrow.Field) (int, bool) {
	if !af.HasMetadata() {
		return 0, false
	}
	raw, ok := af.Metadata.GetValue("PARQUET:field_id")
	if !ok {
		return 0, false
	}
	id, err := strconv.Atoi(raw)
	return id, err == nil
}

// entry is row i of batch as a log entry, nil when r does not want it.
func (r *rowReader) entry(batch arrow.RecordBatch, i int, want rowRange) (*filer_pb.LogEntry, error) {
	offset := batch.Column(r.offset).(*array.Int64).Value(i)
	tsNs := batch.Column(r.tsNs).(*array.Int64).Value(i)
	if !want.wants(offset, tsNs) {
		return nil, nil
	}
	entry := &filer_pb.LogEntry{Offset: offset, TsNs: tsNs}
	if r.key >= 0 {
		key, err := valueOf(batch.Column(r.key), i, iceberg.PrimitiveTypes.Binary)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", KeyColumn, err)
		}
		entry.Key = key.GetBytesValue()
	}
	// a schemaless topic's message, or one a schematized topic kept raw, is its _value
	if r.value >= 0 {
		value, err := valueOf(batch.Column(r.value), i, iceberg.PrimitiveTypes.Binary)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", ValueColumn, err)
		}
		if value != nil || len(r.fields) == 0 {
			entry.Data = value.GetBytesValue()
			return entry, nil
		}
	}
	record := &schema_pb.RecordValue{Fields: make(map[string]*schema_pb.Value, len(r.fields))}
	for _, column := range r.fields {
		value, err := valueOf(batch.Column(column.index), i, column.t)
		if err != nil {
			return nil, fmt.Errorf("offset %d column %s: %w", offset, column.name, err)
		}
		if value != nil {
			record.Fields[column.name] = value
		}
	}
	data, err := proto.Marshal(record)
	if err != nil {
		return nil, err
	}
	entry.Data = data
	return entry, nil
}

// valueOf is element i of arr as the value a topic's record holds for a
// column of type t, nil for null. t, the table's type, carries the widenings
// a data file written before a schema change does not.
func valueOf(arr arrow.Array, i int, t iceberg.Type) (*schema_pb.Value, error) {
	if arr.IsNull(i) {
		return nil, nil
	}
	switch a := arr.(type) {
	case *array.Boolean:
		return &schema_pb.Value{Kind: &schema_pb.Value_BoolValue{BoolValue: a.Value(i)}}, nil
	case *array.Int32:
		if _, long := t.(iceberg.Int64Type); long {
			return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: int64(a.Value(i))}}, nil
		}
		return &schema_pb.Value{Kind: &schema_pb.Value_Int32Value{Int32Value: a.Value(i)}}, nil
	case *array.Int64:
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: a.Value(i)}}, nil
	case *array.Float32:
		if _, double := t.(iceberg.Float64Type); double {
			return &schema_pb.Value{Kind: &schema_pb.Value_DoubleValue{DoubleValue: float64(a.Value(i))}}, nil
		}
		return &schema_pb.Value{Kind: &schema_pb.Value_FloatValue{FloatValue: a.Value(i)}}, nil
	case *array.Float64:
		return &schema_pb.Value{Kind: &schema_pb.Value_DoubleValue{DoubleValue: a.Value(i)}}, nil
	case *array.String:
		return stringOrBytes(t, []byte(a.Value(i))), nil
	case *array.LargeString:
		return stringOrBytes(t, []byte(a.Value(i))), nil
	case *array.Binary:
		return stringOrBytes(t, bytes.Clone(a.Value(i))), nil
	case *array.LargeBinary:
		return stringOrBytes(t, bytes.Clone(a.Value(i))), nil
	case *array.Timestamp:
		micros := unitMicros(int64(a.Value(i)), a.DataType().(*arrow.TimestampType).Unit)
		return &schema_pb.Value{Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: micros, IsUtc: true}}}, nil
	case *array.Date32:
		return &schema_pb.Value{Kind: &schema_pb.Value_DateValue{DateValue: &schema_pb.DateValue{DaysSinceEpoch: int32(a.Value(i))}}}, nil
	case *array.Time64:
		micros := unitMicros(int64(a.Value(i)), a.DataType().(*arrow.Time64Type).Unit)
		return &schema_pb.Value{Kind: &schema_pb.Value_TimeValue{TimeValue: &schema_pb.TimeValue{TimeMicros: micros}}}, nil
	case *array.Decimal128:
		decimalType := a.DataType().(*arrow.Decimal128Type)
		// MQ keeps a decimal as its magnitude's big-endian bytes
		n := a.Value(i).BigInt()
		return &schema_pb.Value{Kind: &schema_pb.Value_DecimalValue{DecimalValue: &schema_pb.DecimalValue{
			Value: new(big.Int).Abs(n).Bytes(), Precision: decimalType.Precision, Scale: decimalType.Scale,
		}}}, nil
	case *array.Struct:
		structType, _ := t.(*iceberg.StructType)
		fields := a.DataType().(*arrow.StructType).Fields()
		record := &schema_pb.RecordValue{Fields: make(map[string]*schema_pb.Value, len(fields))}
		for k, af := range fields {
			var childType iceberg.Type
			if structType != nil {
				for _, f := range structType.FieldList {
					if f.Name == af.Name {
						childType = f.Type
					}
				}
			}
			value, err := valueOf(a.Field(k), i, childType)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", af.Name, err)
			}
			if value != nil {
				record.Fields[af.Name] = value
			}
		}
		return &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: record}}, nil
	case array.ListLike:
		var elementType iceberg.Type
		if listType, ok := t.(*iceberg.ListType); ok {
			elementType = listType.Element
		}
		start, end := a.ValueOffsets(i)
		values := a.ListValues()
		list := &schema_pb.ListValue{Values: make([]*schema_pb.Value, 0, end-start)}
		for k := start; k < end; k++ {
			value, err := valueOf(values, int(k), elementType)
			if err != nil {
				return nil, err
			}
			list.Values = append(list.Values, value)
		}
		return &schema_pb.Value{Kind: &schema_pb.Value_ListValue{ListValue: list}}, nil
	}
	return nil, fmt.Errorf("unsupported column type %s", arr.DataType())
}

// unitMicros is v, in unit, as micros, never through nanoseconds, which
// hold no date before 1678 or after 2261.
func unitMicros(v int64, unit arrow.TimeUnit) int64 {
	switch unit {
	case arrow.Second:
		return v * 1_000_000
	case arrow.Millisecond:
		return v * 1_000
	case arrow.Nanosecond:
		return TsMicros(v)
	}
	return v
}

func stringOrBytes(t iceberg.Type, b []byte) *schema_pb.Value {
	if _, isString := t.(iceberg.StringType); isString {
		return &schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: string(b)}}
	}
	return &schema_pb.Value{Kind: &schema_pb.Value_BytesValue{BytesValue: b}}
}
