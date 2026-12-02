package topictable

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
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
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/protobuf/proto"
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

	first, err := tables.View(t.Context(), tp, cacheTestTable, ViewRefresh)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := tables.View(t.Context(), tp, cacheTestTable, ViewRefresh); again != first || catalog.loads.Load() != 1 {
		t.Fatalf("a fresh view was loaded again: %d loads", catalog.loads.Load())
	}

	tables.views[tp.String()].checkedAt = time.Now().Add(-ViewRefresh)
	if again, _ := tables.View(t.Context(), tp, cacheTestTable, ViewRefresh); again != first || catalog.loads.Load() != 2 {
		t.Fatalf("a view whose location did not move was rebuilt, or not rechecked: %d loads", catalog.loads.Load())
	}

	catalog.location.Store("s3://history/mq/events/metadata/v2.metadata.json")
	tables.views[tp.String()].checkedAt = time.Now().Add(-ViewRefresh)
	moved, _ := tables.View(t.Context(), tp, cacheTestTable, ViewRefresh)
	if moved == first || moved.MetadataLocation != "s3://history/mq/events/metadata/v2.metadata.json" {
		t.Fatalf("a moved table kept its old view")
	}
}

// Views of several topics loaded at once publish and evict without racing.
func TestTablesLoadAndEvictConcurrently(t *testing.T) {
	catalog := &countingCatalog{meta: emptyTableMetadata(t)}
	catalog.location.Store("s3://history/mq/events/metadata/v1.metadata.json")
	tables := NewTables(catalog, nil)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tp := topic.NewTopic("test", fmt.Sprintf("events%d", i))
			for round := range 50 {
				// another UUID each round, so every call loads and publishes a view
				tt := proto.Clone(cacheTestTable).(*mq_pb.TopicTable)
				tt.TableUuid = fmt.Sprintf("uuid-%d", round)
				if _, err := tables.View(context.Background(), tp, tt, ViewRefresh); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestTablesEvictTheLeastRecentlyUsedViews(t *testing.T) {
	tables := NewTables(nil, nil)
	// any two fit, all three do not: one eviction makes room
	third := func() *View {
		return &View{files: map[string][]DataFile{"p": make([]DataFile, maxCachedFiles/3+1)}}
	}
	now := time.Now()
	tables.views["old"] = &cachedView{view: third(), usedAt: now.Add(-time.Minute)}
	tables.views["new"] = &cachedView{view: third(), usedAt: now}
	// the view just loaded, its caller still holding it
	tables.views["kept"] = &cachedView{view: third(), usedAt: now.Add(-time.Hour), users: 1}
	tables.evictLocked()
	if _, ok := tables.views["old"]; ok {
		t.Error("the least recently used view was kept")
	}
	if _, ok := tables.views["new"]; !ok {
		t.Error("evicted a view the cache had room for once the oldest went")
	}
	if _, ok := tables.views["kept"]; !ok {
		t.Error("the view just loaded was evicted")
	}
}

// A view a caller is still loading or waiting on is never evicted, so no
// second caller loads it again meanwhile.
func TestTablesNeverEvictAViewInUse(t *testing.T) {
	tables := NewTables(nil, nil)
	third := func() *View {
		return &View{files: map[string][]DataFile{"p": make([]DataFile, maxCachedFiles/3+1)}}
	}
	now := time.Now()
	tables.views["loading"] = &cachedView{view: third(), usedAt: now.Add(-time.Hour), users: 1}
	tables.views["old"] = &cachedView{view: third(), usedAt: now.Add(-time.Minute)}
	tables.views["kept"] = &cachedView{view: third(), usedAt: now, users: 1}
	tables.evictLocked()
	if _, ok := tables.views["loading"]; !ok {
		t.Error("evicted a view whose load is in progress")
	}
	if _, ok := tables.views["old"]; ok {
		t.Error("kept the least recently used view not in use")
	}
}

type stalledCatalog struct{ release chan struct{} }

func (c stalledCatalog) LoadTable(context.Context, string, []string, string, string) (string, table.Metadata, error) {
	<-c.release
	return "", nil, fmt.Errorf("released")
}

// A caller waiting on another's stalled load of the same table gives up at
// its own deadline, and leaves the entry to the load still holding it.
func TestTablesWaiterGivesUpAtItsDeadline(t *testing.T) {
	catalog := stalledCatalog{release: make(chan struct{})}
	tables := NewTables(catalog, nil)
	tp := topic.NewTopic("test", "events")
	first := make(chan struct{})
	go func() {
		defer close(first)
		_, _ = tables.View(context.Background(), tp, cacheTestTable, ViewRefresh)
	}()
	for {
		tables.mu.Lock()
		entry := tables.views[tp.String()]
		loading := entry != nil && len(entry.loading) == 1
		tables.mu.Unlock()
		if loading {
			break
		}
		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := tables.View(ctx, tp, cacheTestTable, ViewRefresh)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a waiter got a view the stalled load never made")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a waiter outlived its deadline behind a stalled load")
	}
	tables.mu.Lock()
	users := tables.views[tp.String()].users
	tables.mu.Unlock()
	if users != 1 {
		t.Errorf("%d callers hold the entry, want only the stalled load", users)
	}
	close(catalog.release)
	<-first
}

type failingCatalog struct{}

func (failingCatalog) LoadTable(context.Context, string, []string, string, string) (string, table.Metadata, error) {
	return "", nil, fmt.Errorf("catalog unavailable")
}

// Topics whose tables hold no data files, and loads that fail, are bounded
// too: a broker reading many topics keeps at most maxCachedTopics of them.
func TestTablesBoundTheTopicsTheyKeep(t *testing.T) {
	catalog := &countingCatalog{meta: emptyTableMetadata(t)}
	catalog.location.Store("s3://history/mq/events/metadata/v1.metadata.json")
	tables := NewTables(catalog, nil)
	for i := range maxCachedTopics + 10 {
		if _, err := tables.View(t.Context(), topic.NewTopic("test", fmt.Sprintf("events%d", i)), cacheTestTable, ViewRefresh); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(tables.views); n > maxCachedTopics {
		t.Errorf("%d topics cached, want at most %d", n, maxCachedTopics)
	}

	failing := NewTables(failingCatalog{}, nil)
	if _, err := failing.View(t.Context(), topic.NewTopic("test", "events"), cacheTestTable, ViewRefresh); err == nil {
		t.Fatal("a failed load answered")
	}
	if n := len(failing.views); n != 0 {
		t.Errorf("a failed load left %d entries", n)
	}
}

// A view holding more data files than the whole cache may is shared by the
// callers holding it, so none loads it again meanwhile, goes with the last of
// them, and leaves the others cached.
func TestTablesDoNotKeepAnOversizedView(t *testing.T) {
	tables := NewTables(nil, nil)
	small := &cachedView{view: &View{files: map[string][]DataFile{"p": make([]DataFile, 3)}}, usedAt: time.Now().Add(-time.Hour)}
	big := &cachedView{view: &View{files: map[string][]DataFile{"p": make([]DataFile, maxCachedFiles+1)}}, usedAt: time.Now(), users: 2, drop: true}
	tables.views["small"], tables.views["big"] = small, big
	tables.evictLocked()
	tables.release("big", big)
	if tables.views["big"] != big {
		t.Error("dropped an oversized view another caller still holds")
	}
	tables.release("big", big)
	if _, ok := tables.views["big"]; ok {
		t.Error("kept a view larger than the cache past its last caller")
	}
	if _, ok := tables.views["small"]; !ok {
		t.Error("evicted a view the cache had room for")
	}
}

// An entry no load filled goes with the last caller holding it, however many
// of them failed or gave up before.
func TestTablesDropAnEmptyEntryWithItsLastCaller(t *testing.T) {
	tables := NewTables(nil, nil)
	entry := &cachedView{users: 3}
	tables.views["events"] = entry
	tables.release("events", entry)
	tables.release("events", entry)
	if tables.views["events"] != entry {
		t.Fatal("dropped an entry a caller still holds")
	}
	tables.release("events", entry)
	if _, ok := tables.views["events"]; ok {
		t.Error("an entry no load filled outlived its callers")
	}
}

// Topics held past the bound when eviction ran are evicted once released.
func TestTablesEvictWhatWasHeldOnceReleased(t *testing.T) {
	tables := NewTables(nil, nil)
	var held []*cachedView
	for i := range maxCachedTopics + 2 {
		entry := &cachedView{view: &View{}, usedAt: time.Now().Add(time.Duration(i) * time.Millisecond), users: 1}
		tables.views[fmt.Sprintf("events%d", i)] = entry
		held = append(held, entry)
	}
	tables.evictLocked()
	if n := len(tables.views); n != maxCachedTopics+2 {
		t.Fatalf("%d views after evicting only held ones, want all %d", n, maxCachedTopics+2)
	}
	for i, entry := range held {
		tables.release(fmt.Sprintf("events%d", i), entry)
	}
	if n := len(tables.views); n != maxCachedTopics {
		t.Errorf("%d views once released, want %d", n, maxCachedTopics)
	}
	if _, ok := tables.views["events0"]; ok {
		t.Error("kept the least recently used view")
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

// A schematized topic's row that kept its message raw in _value reads back as
// that message; the others read back as their record.
func TestARawValueOfASchematizedRowIsItsMessage(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: PartitionColumn, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: OffsetColumn, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: TsNsColumn, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 4, Name: TsColumn, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 5, Name: KeyColumn, Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 6, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 7, Name: ValueColumn, Type: iceberg.PrimitiveTypes.Binary},
	)
	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	for offset := int64(0); offset < 2; offset++ {
		builder.Field(0).(*array.StringBuilder).Append("p")
		builder.Field(1).(*array.Int64Builder).Append(offset)
		builder.Field(2).(*array.Int64Builder).Append(1000 + offset)
		builder.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(1))
		builder.Field(4).(*array.BinaryBuilder).Append([]byte("k"))
		if offset == 0 {
			builder.Field(5).(*array.Int64Builder).Append(42)
			builder.Field(6).AppendNull()
		} else {
			builder.Field(5).AppendNull()
			builder.Field(6).(*array.BinaryBuilder).Append([]byte("not a record"))
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(arrowSchema, &buf, parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps())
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
	if _, err := filer.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/history/mq/events/data/p", Entry: &filer_pb.Entry{Name: "0-1.parquet", Content: buf.Bytes()}}); err != nil {
		t.Fatal(err)
	}
	view := &View{schema: schema, marks: map[string]int64{"p": 2}, filers: memFilerClient{filer}, files: map[string][]DataFile{
		"p": {{Path: "/buckets/history/mq/events/data/p/0-1.parquet", MinOffset: 0, MaxOffset: 1, MinTsNs: 1000, MaxTsNs: 1001}},
	}}
	var got []*filer_pb.LogEntry
	if _, _, err := view.Partition("p").Read(log_buffer.NewMessagePositionFromOffset(0), 2, 0, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, entry)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("read %d rows", len(got))
	}
	var first schema_pb.RecordValue
	if err := proto.Unmarshal(got[0].Data, &first); err != nil || first.Fields["id"].GetInt64Value() != 42 || len(first.Fields) != 1 {
		t.Errorf("record row read back as %v %v", &first, err)
	}
	if string(got[1].Data) != "not a record" {
		t.Errorf("raw row read back as %q", got[1].Data)
	}
}
