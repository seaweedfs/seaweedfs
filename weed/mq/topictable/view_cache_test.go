package topictable

import (
	"bytes"
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

type countingCatalog struct {
	loads    atomic.Int32
	location atomic.Value
	meta     table.Metadata
}

func (c *countingCatalog) LoadTable(context.Context, string, []string, string, string) (string, table.Metadata, error) {
	c.loads.Add(1)
	return c.location.Load().(string), c.meta, nil
}

func emptyTableMetadata(t *testing.T) table.Metadata {
	t.Helper()
	meta, err := table.NewMetadata(mustSchema(t, nil), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://history/mq/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

var cacheTestTable = &mq_pb.TopicTable{TableBucketArn: "arn:aws:s3tables:us-east-1:000000000000:bucket/history", Namespace: "mq", Name: "events"}

func TestTablesRecheckAfterTheRefreshAndKeepAnUnmovedView(t *testing.T) {
	catalog := &countingCatalog{meta: emptyTableMetadata(t)}
	catalog.location.Store("s3://history/mq/events/metadata/v1.metadata.json")
	tables := NewTables(catalog, nil)
	tp := topic.NewTopic("test", "events")

	first, err := tables.View(t.Context(), tp, cacheTestTable)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := tables.View(t.Context(), tp, cacheTestTable); again != first || catalog.loads.Load() != 1 {
		t.Fatalf("a fresh view was loaded again: %d loads", catalog.loads.Load())
	}

	tables.views[tp.String()].checkedAt = time.Now().Add(-ViewRefresh)
	if again, _ := tables.View(t.Context(), tp, cacheTestTable); again != first || catalog.loads.Load() != 2 {
		t.Fatalf("a view whose location did not move was rebuilt, or not rechecked: %d loads", catalog.loads.Load())
	}

	catalog.location.Store("s3://history/mq/events/metadata/v2.metadata.json")
	tables.views[tp.String()].checkedAt = time.Now().Add(-ViewRefresh)
	moved, _ := tables.View(t.Context(), tp, cacheTestTable)
	if moved == first || moved.MetadataLocation != "s3://history/mq/events/metadata/v2.metadata.json" {
		t.Fatalf("a moved table kept its old view")
	}
}

func TestTablesEvictTheLeastRecentlyUsedViews(t *testing.T) {
	tables := NewTables(nil, nil)
	half := func() *View {
		return &View{files: map[string][]DataFile{"p": make([]DataFile, maxCachedFiles/2+1)}}
	}
	now := time.Now()
	tables.views["old"] = &cachedView{view: half(), usedAt: now.Add(-time.Minute)}
	tables.views["new"] = &cachedView{view: half(), usedAt: now}
	tables.views["kept"] = &cachedView{view: half(), usedAt: now.Add(-time.Hour)}
	tables.evict("kept")
	if _, ok := tables.views["old"]; ok {
		t.Error("the least recently used view was kept")
	}
	if _, ok := tables.views["kept"]; !ok {
		t.Error("the view just loaded was evicted")
	}
}

type memFilerClient struct{ *s3tablestest.MemFiler }

func (c memFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.Client)
}
func (c memFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c memFilerClient) GetDataCenter() string                          { return "" }

// A file's row groups are chosen by their own _offset and _ts_ns statistics.
func TestReadAcrossRowGroups(t *testing.T) {
	schema := mustSchema(t, nil)
	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	for offset := int64(0); offset < 10; offset++ {
		builder.Field(0).(*array.StringBuilder).Append("p")
		builder.Field(1).(*array.Int64Builder).Append(offset)
		builder.Field(2).(*array.Int64Builder).Append(1000 + offset)
		builder.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(1))
		builder.Field(4).AppendNull()
		builder.Field(5).(*array.BinaryBuilder).Append([]byte{byte(offset)})
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(arrowSchema, &buf, parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(3), parquet.WithStats(true)), pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(record); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	filer := s3tablestest.Start(t)
	if _, err := filer.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/history/mq/events/data/p", Entry: &filer_pb.Entry{Name: "0-9.parquet", Content: buf.Bytes()}}); err != nil {
		t.Fatal(err)
	}
	view := &View{schema: schema, marks: map[string]int64{"p": 10}, filers: memFilerClient{filer}, files: map[string][]DataFile{
		"p": {{Path: "/buckets/history/mq/events/data/p/0-9.parquet", MinOffset: 0, MaxOffset: 9, MinTsNs: 1000, MaxTsNs: 1009}},
	}}
	read := func(start log_buffer.MessagePosition, end int64) (offsets []int64) {
		if _, _, err := view.Partition("p").Read(start, end, 0, func(entry *filer_pb.LogEntry) (bool, error) {
			if entry.Data[0] != byte(entry.Offset) {
				t.Errorf("offset %d holds %v", entry.Offset, entry.Data)
			}
			offsets = append(offsets, entry.Offset)
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		return offsets
	}
	if got := read(log_buffer.NewMessagePositionFromOffset(4), 8); !slices.Equal(got, []int64{4, 5, 6, 7}) {
		t.Errorf("offsets 4 to 8: %v", got)
	}
	if got := read(log_buffer.NewMessagePosition(1006, -2), 10); !slices.Equal(got, []int64{7, 8, 9}) {
		t.Errorf("after time 1006: %v", got)
	}
}
