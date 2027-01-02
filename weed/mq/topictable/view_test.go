package topictable_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable/topictabletest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/protobuf/proto"
)

var (
	viewTopic  = topic.NewTopic("test", "events")
	partitionA = topic.Partition{RangeStart: 0, RangeStop: 2048, RingSize: topic.PartitionCount, UnixTimeNs: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC).UnixNano()}
	partitionB = topic.Partition{RangeStart: 2048, RangeStop: 4096, RingSize: topic.PartitionCount, UnixTimeNs: partitionA.UnixTimeNs}
	day1       = time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)
	day2       = time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	recordType = schema.RecordTypeBegin().WithField("id", schema.TypeInt64).WithField("body", schema.TypeString).RecordTypeEnd()
)

func message(t *testing.T, offset int64, at time.Time) *filer_pb.LogEntry {
	t.Helper()
	data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"id":   {Kind: &schema_pb.Value_Int64Value{Int64Value: offset * 10}},
		"body": {Kind: &schema_pb.Value_StringValue{StringValue: "m" + time.Duration(offset).String()}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return &filer_pb.LogEntry{Offset: offset, TsNs: at.Add(time.Duration(offset) * time.Second).UnixNano(), Key: []byte{byte(offset)}, Data: data}
}

func messages(t *testing.T, at time.Time, offsets ...int64) (entries []*filer_pb.LogEntry) {
	for _, offset := range offsets {
		entries = append(entries, message(t, offset, at))
	}
	return entries
}

// a table holding partition A's offsets 0..9 over two days, with 5 a control
// entry the writer left out, and partition B's 0..3
func twoPartitionTable(t *testing.T) (*topictabletest.Table, string, string) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a, b := topictable.PartitionName(viewTopic, partitionA), topictable.PartitionName(viewTopic, partitionB)
	tb.Append(t, map[string]int64{a: 5, b: 4},
		topictabletest.File{Partition: a, Entries: messages(t, day1, 0, 1, 2, 3, 4)},
		topictabletest.File{Partition: b, Entries: messages(t, day1, 0, 1, 2, 3)})
	tb.Append(t, map[string]int64{a: 10, b: 4},
		topictabletest.File{Partition: a, Entries: messages(t, day2, 6, 7, 8, 9)})
	return tb, a, b
}

func loadView(t *testing.T, tb *topictabletest.Table) *topictable.View {
	t.Helper()
	view, err := topictable.NewTables(tb.Catalog, tb.Filer.FilerClient()).View(t.Context(), tb.Topic, tb.Ref, topictable.ViewRefresh)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func readAll(t *testing.T, p *topictable.PartitionView, start log_buffer.MessagePosition, endOffset, stopTsNs int64) (got []*filer_pb.LogEntry, pos log_buffer.MessagePosition) {
	t.Helper()
	pos, _, err := p.Read(start, endOffset, stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, entry)
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, pos
}

func offsetsOf(entries []*filer_pb.LogEntry) (offsets []int64) {
	for _, entry := range entries {
		offsets = append(offsets, entry.Offset)
	}
	return offsets
}

func TestViewLocatesEachPartitionsFiles(t *testing.T) {
	tb, a, b := twoPartitionTable(t)
	view := loadView(t, tb)
	if view.Mark(a) != 10 || view.Mark(b) != 4 || view.Mark("v2026-01-01-00-00-00/0000-4096") != 0 {
		t.Fatalf("marks %d %d", view.Mark(a), view.Mark(b))
	}
	files := view.Files(a)
	if len(files) != 2 || files[0].MinOffset != 0 || files[0].MaxOffset != 4 || files[1].MinOffset != 6 || files[1].MaxOffset != 9 {
		t.Fatalf("partition %s files %+v", a, files)
	}
	if files[1].MinTsNs != message(t, 6, day2).TsNs {
		t.Errorf("min ts %d", files[1].MinTsNs)
	}
	if got := view.LogStart(a, 10); got != 0 {
		t.Errorf("log start %d, want the table's lowest offset 0", got)
	}
	if got := view.LogStart("v2026-01-01-00-00-00/0000-4096", 3); got != 3 {
		t.Errorf("log start %d of a partition the table holds nothing of, want the log floor 3", got)
	}
}

func TestReadByOffsetFromTheTable(t *testing.T) {
	tb, a, b := twoPartitionTable(t)
	view := loadView(t, tb)

	got, pos := readAll(t, view.Partition(a), log_buffer.NewMessagePositionFromOffset(3), view.Mark(a), 0)
	if want := []int64{3, 4, 6, 7, 8, 9}; !slices.Equal(offsetsOf(got), want) {
		t.Fatalf("offsets %v, want %v across the gap and the day boundary", offsetsOf(got), want)
	}
	if !pos.IsOffsetBased || pos.Offset != 10 {
		t.Errorf("position %+v, want offset 10", pos)
	}
	want := message(t, 7, day2)
	if g := got[3]; g.TsNs != want.TsNs || string(g.Key) != string(want.Key) || g.Offset != 7 {
		t.Errorf("entry %+v, want %+v", g, want)
	}
	var gotRecord, wantRecord schema_pb.RecordValue
	if err := proto.Unmarshal(got[3].Data, &gotRecord); err != nil {
		t.Fatal(err)
	}
	_ = proto.Unmarshal(want.Data, &wantRecord)
	if !proto.Equal(&gotRecord, &wantRecord) {
		t.Errorf("record %v, want %v", &gotRecord, &wantRecord)
	}

	got, _ = readAll(t, view.Partition(a), log_buffer.NewMessagePositionFromOffset(5), 8, 0)
	if want := []int64{6, 7}; !slices.Equal(offsetsOf(got), want) {
		t.Errorf("offsets %v up to 8 from the gap, want %v", offsetsOf(got), want)
	}
	got, _ = readAll(t, view.Partition(b), log_buffer.NewMessagePositionFromOffset(0), view.Mark(b), 0)
	if want := []int64{0, 1, 2, 3}; !slices.Equal(offsetsOf(got), want) {
		t.Errorf("partition %s offsets %v, want %v", b, offsetsOf(got), want)
	}

	var n int
	pos, done, err := view.Partition(a).Read(log_buffer.NewMessagePositionFromOffset(0), 10, 0, func(*filer_pb.LogEntry) (bool, error) {
		n++
		return n == 2, nil
	})
	if err != nil || !done || pos.Offset != 2 {
		t.Errorf("stopped read: position %+v done %v err %v, want offset 2", pos, done, err)
	}
}

func TestReadByTimeFromTheTable(t *testing.T) {
	tb, a, _ := twoPartitionTable(t)
	view := loadView(t, tb)
	start := log_buffer.NewMessagePosition(message(t, 2, day1).TsNs, -2)
	got, pos := readAll(t, view.Partition(a), start, view.Mark(a), message(t, 7, day2).TsNs)
	if want := []int64{3, 4, 6, 7}; !slices.Equal(offsetsOf(got), want) {
		t.Fatalf("offsets %v, want %v", offsetsOf(got), want)
	}
	if pos.Time.UnixNano() != message(t, 7, day2).TsNs {
		t.Errorf("position %v, want the last delivered time", pos.Time)
	}
	got, _ = readAll(t, view.Partition(a), log_buffer.NewMessagePosition(day2.UnixNano(), -2), view.Mark(a), 0)
	if want := []int64{6, 7, 8, 9}; !slices.Equal(offsetsOf(got), want) {
		t.Errorf("offsets %v from day 2, want %v", offsetsOf(got), want)
	}
}

func TestSchemalessRowsReadBackAsTheirMessage(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, nil)
	a := topictable.PartitionName(viewTopic, partitionA)
	tb.Append(t, map[string]int64{a: 2}, topictabletest.File{Partition: a, Entries: []*filer_pb.LogEntry{
		{Offset: 0, TsNs: day1.UnixNano(), Key: []byte("k"), Data: []byte("raw bytes")},
		{Offset: 1, TsNs: day1.UnixNano() + 1, Data: []byte("no key")},
	}})
	view := loadView(t, tb)
	got, _ := readAll(t, view.Partition(a), log_buffer.NewMessagePositionFromOffset(0), 2, 0)
	if len(got) != 2 || string(got[0].Data) != "raw bytes" || string(got[0].Key) != "k" || string(got[1].Data) != "no key" || got[1].Key != nil {
		t.Fatalf("got %v", got)
	}
}

func TestViewOfAReplacedOrMissingTableIsEmpty(t *testing.T) {
	tb, a, _ := twoPartitionTable(t)
	tables := topictable.NewTables(tb.Catalog, tb.Filer.FilerClient())

	other := proto.Clone(tb.Ref).(*mq_pb.TopicTable)
	other.TableUuid = "00000000-0000-0000-0000-000000000001"
	view, err := tables.View(t.Context(), tb.Topic, other, topictable.ViewRefresh)
	if err != nil || view.Mark(a) != 0 || len(view.Files(a)) != 0 {
		t.Fatalf("a table that is not the topic's: %v %v", view, err)
	}

	missing := proto.Clone(tb.Ref).(*mq_pb.TopicTable)
	missing.Name = "dropped"
	view, err = tables.View(context.Background(), topic.NewTopic("test", "other"), missing, topictable.ViewRefresh)
	if err != nil || view.Mark(a) != 0 {
		t.Fatalf("a dropped table: %v %v", view, err)
	}
}

// Rows the writer kept raw, a tombstone and a value that is no record, read
// back as written; a record reads back as its record.
// Timestamps and times read back as written across the whole range a topic's
// record holds, beyond what nanoseconds since 1970 can.
func TestTimestampsReadBackAcrossTheirRange(t *testing.T) {
	f := topictabletest.StartFiler(t)
	timed := schema.RecordTypeBegin().WithField("at", schema.TypeTimestamp).WithField("clock", schema.TypeTime).RecordTypeEnd()
	tb := topictabletest.NewTable(t, f, viewTopic, timed)
	a := topictable.PartitionName(viewTopic, partitionA)
	var written []*schema_pb.RecordValue
	var entries []*filer_pb.LogEntry
	for i, at := range []time.Time{
		time.Date(1, 1, 1, 0, 0, 0, 1000, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC),
	} {
		record := &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
			"at":    {Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: at.UnixMicro(), IsUtc: true}}},
			"clock": {Kind: &schema_pb.Value_TimeValue{TimeValue: &schema_pb.TimeValue{TimeMicros: int64(86399999999)}}},
		}}
		data, err := proto.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		written = append(written, record)
		entries = append(entries, &filer_pb.LogEntry{Offset: int64(i), TsNs: day1.UnixNano() + int64(i), Key: []byte("k"), Data: data})
	}
	tb.Append(t, map[string]int64{a: 3}, topictabletest.File{Partition: a, Entries: entries})
	got, _ := readAll(t, loadView(t, tb).Partition(a), log_buffer.NewMessagePositionFromOffset(0), 3, 0)
	if len(got) != 3 {
		t.Fatalf("read %d rows", len(got))
	}
	for i, entry := range got {
		var record schema_pb.RecordValue
		if err := proto.Unmarshal(entry.Data, &record); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(&record, written[i]) {
			t.Errorf("row %d read back as %v, want %v", i, &record, written[i])
		}
	}
}

// A table rewritten into data files whose offset ranges overlap, one holding
// 0-999 and 2000-2999 and another 1000-1999, still reads in offset order from
// inside the overlap, each offset once, a read that stops early included.
func TestReadAcrossFilesWhoseOffsetRangesOverlap(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a := topictable.PartitionName(viewTopic, partitionA)
	at := func(from, to int64) (entries []*filer_pb.LogEntry) {
		for offset := from; offset <= to; offset++ {
			entries = append(entries, message(t, offset, day1))
		}
		return entries
	}
	tb.Append(t, map[string]int64{a: 3000},
		topictabletest.File{Partition: a, Entries: append(at(0, 999), at(2000, 2999)...)},
		topictabletest.File{Partition: a, Entries: at(1000, 1999)})
	view := loadView(t, tb)
	if files := view.Files(a); len(files) != 2 || files[0].MaxOffset != 2999 {
		t.Fatalf("files %+v, want one spanning 0-2999", files)
	}

	got, pos := readAll(t, view.Partition(a), log_buffer.NewMessagePositionFromOffset(1000), 3000, 0)
	want := make([]int64, 0, 2000)
	for offset := int64(1000); offset < 3000; offset++ {
		want = append(want, offset)
	}
	if !slices.Equal(offsetsOf(got), want) || pos.Offset != 3000 {
		t.Fatalf("read %d offsets from 1000, first %v, position %d; want 1000..2999 in order", len(got), offsetsOf(got)[:min(5, len(got))], pos.Offset)
	}

	var first []int64
	pos, done, err := view.Partition(a).Read(log_buffer.NewMessagePositionFromOffset(1500), 3000, 0, func(entry *filer_pb.LogEntry) (bool, error) {
		first = append(first, entry.Offset)
		return len(first) == 3, nil
	})
	if err != nil || !done || !slices.Equal(first, []int64{1500, 1501, 1502}) || pos.Offset != 1503 {
		t.Fatalf("a read of 3 from 1500: %v, position %d, done %v, %v", first, pos.Offset, done, err)
	}
}

// A short read opens the data files it reads from and no others, even with
// a file whose manifest records no offset bounds overlapping all of them.
func TestShortReadOpensOnlyTheFilesItNeeds(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a := topictable.PartitionName(viewTopic, partitionA)
	at := func(from, to int64) (entries []*filer_pb.LogEntry) {
		for offset := from; offset <= to; offset++ {
			entries = append(entries, message(t, offset, day1))
		}
		return entries
	}
	files := []topictabletest.File{{Partition: a, Entries: at(0, 9), NoBounds: true}}
	for first := int64(10); first < 100; first += 10 {
		files = append(files, topictabletest.File{Partition: a, Entries: at(first, first+9)})
	}
	tb.Append(t, map[string]int64{a: 100}, files...)
	view := loadView(t, tb)

	var opened atomic.Int32
	f.OnLookup = func(dir, name string) {
		if strings.HasSuffix(name, ".parquet") {
			opened.Add(1)
		}
	}
	read3 := func(from int64) []int64 {
		var got []int64
		if _, _, err := view.Partition(a).Read(log_buffer.NewMessagePositionFromOffset(from), 100, 0, func(entry *filer_pb.LogEntry) (bool, error) {
			got = append(got, entry.Offset)
			return len(got) == 3, nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := read3(0); !slices.Equal(got, []int64{0, 1, 2}) || opened.Load() != 1 {
		t.Errorf("3 rows from 0: %v, opening %d of 10 files, want only the unbounded one", got, opened.Load())
	}
	opened.Store(0)
	// the unbounded file cannot be ruled out, the one holding 50 is read
	if got := read3(50); !slices.Equal(got, []int64{50, 51, 52}) || opened.Load() != 2 {
		t.Errorf("3 rows from 50: %v, opening %d of 10 files, want 2", got, opened.Load())
	}
	opened.Store(0)
	if got := read3(58); !slices.Equal(got, []int64{58, 59, 60}) || opened.Load() != 3 {
		t.Errorf("3 rows from 58: %v, opening %d of 10 files, want 3", got, opened.Load())
	}
}

// A view load reading a chunk-backed manifest from a stalled volume server
// gives up at its caller's deadline.
func TestViewLoadGivesUpOnAStalledChunk(t *testing.T) {
	tb, _, _ := twoPartitionTable(t)
	_, meta := tb.Load(t)
	listPath := path.Join(s3tables.TablesPath, strings.TrimPrefix(meta.CurrentSnapshot().ManifestList, "s3://"))
	dir, name := path.Split(listPath)
	list := tb.Filer.Get(path.Clean(dir), name).Content
	tb.Filer.PutChunked(t, listPath, list)

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	tb.Filer.OnChunk = func(string) { <-release }
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := topictable.NewTables(tb.Catalog, tb.Filer.FilerClient()).View(ctx, tb.Topic, tb.Ref, topictable.ViewRefresh)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("loaded a view whose manifest list never arrived")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a view load outlived its deadline on a stalled chunk")
	}
}

// A table whose catalog record holds only the location of chunk-backed
// metadata loads it, and a view load stalled on that file's volume server
// gives up at its caller's deadline.
func TestViewLoadGivesUpOnStalledCatalogMetadata(t *testing.T) {
	tb, a, _ := twoPartitionTable(t)
	tb.TrackByLocation(t)
	if view := loadView(t, tb); view.Mark(a) != 10 {
		t.Fatalf("a table tracked by location reads mark %d, want 10", view.Mark(a))
	}

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	tb.Filer.OnChunk = func(string) { <-release }
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := topictable.NewTables(tb.Catalog, tb.Filer.FilerClient()).View(ctx, tb.Topic, tb.Ref, topictable.ViewRefresh)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("loaded a view whose metadata never arrived")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a view load outlived its deadline on stalled catalog metadata")
	}
}

func TestRawAndTombstoneRowsReadBackAsWritten(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a := topictable.PartitionName(viewTopic, partitionA)
	record := message(t, 0, day1)
	tombstone := &filer_pb.LogEntry{Offset: 1, TsNs: day1.UnixNano() + 1, Key: []byte("gone")}
	raw := &filer_pb.LogEntry{Offset: 2, TsNs: day1.UnixNano() + 2, Key: []byte("k"), Data: []byte{0xff, 0xfe}}
	tb.Append(t, map[string]int64{a: 3}, topictabletest.File{Partition: a, Entries: []*filer_pb.LogEntry{record, tombstone, raw}})
	got, _ := readAll(t, loadView(t, tb).Partition(a), log_buffer.NewMessagePositionFromOffset(0), 3, 0)
	if len(got) != 3 {
		t.Fatalf("read %d rows", len(got))
	}
	var gotRecord, wantRecord schema_pb.RecordValue
	if err := proto.Unmarshal(got[0].Data, &gotRecord); err != nil {
		t.Fatal(err)
	}
	_ = proto.Unmarshal(record.Data, &wantRecord)
	if !proto.Equal(&gotRecord, &wantRecord) {
		t.Errorf("record %v, want %v", &gotRecord, &wantRecord)
	}
	if len(got[1].Data) != 0 || string(got[1].Key) != "gone" {
		t.Errorf("tombstone read back as %+v", got[1])
	}
	if string(got[2].Data) != string(raw.Data) {
		t.Errorf("raw value read back as %v", got[2].Data)
	}
}

// A view is read from files that are encrypted, as the catalog writes them for
// a bucket with a default encryption, by a process that has no key at first.
func TestViewOfEncryptedFiles(t *testing.T) {
	tb, a, _ := twoPartitionTable(t)
	tb.TrackByLocation(t)
	want := loadView(t, tb).Files(a)
	location, meta := tb.Load(t)
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "")
	previous := s3_sse.SetGlobalSSES3KeyManagerForTest(s3_sse.NewSSES3KeyManager())
	t.Cleanup(func() { s3_sse.SetGlobalSSES3KeyManagerForTest(previous) })
	kek := ssetest.Random(t, 32)
	s3_sse.GetSSES3KeyManager().SetSuperKeyForTest(kek)
	dir := s3tables.TablesPath + "/" + strings.TrimPrefix(meta.Location(), "s3://") + "/metadata"
	var entries []*filer_pb.Entry
	if err := filer_pb.ReadDirAllEntries(t.Context(), tb.Filer.FilerClient(), util.FullPath(dir), "", func(entry *filer_pb.Entry, _ bool) error {
		entries = append(entries, entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	encrypted := 0
	for _, entry := range entries {
		content := entry.Content
		if entry.Name == path.Base(location) {
			content = full
		}
		if len(content) == 0 {
			continue
		}
		stored := ssetest.Inline(t, content)
		stored.Name = entry.Name
		if _, err := tb.Filer.Client.UpdateEntry(t.Context(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: stored}); err != nil {
			t.Fatal(err)
		}
		encrypted++
	}
	if encrypted < 5 {
		t.Fatalf("encrypted %d files, want the metadata, two manifest lists and two manifests", encrypted)
	}
	s3_sse.GetSSES3KeyManager().SetSuperKeyForTest(nil)
	tb.Filer.PutFile(t, s3_sse.SSES3KEKPath, []byte(hex.EncodeToString(kek)))

	if got := loadView(t, tb).Files(a); !slices.EqualFunc(got, want, func(x, y topictable.DataFile) bool { return x.Path == y.Path }) {
		t.Fatalf("files %+v, want %+v", got, want)
	}
}
