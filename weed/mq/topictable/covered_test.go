package topictable_test

import (
	"encoding/binary"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable/topictabletest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestDeletableOffsetsAreAGraceOldSnapshots(t *testing.T) {
	tb, a, b := twoPartitionTable(t)
	_, meta := tb.Load(t)
	offsets, err := topictable.DeletableOffsets(meta, time.Now())
	if err != nil || len(offsets) != 0 {
		t.Fatalf("snapshots just committed gave %v %v, want none", offsets, err)
	}

	f := topictabletest.StartFiler(t)
	tb = topictabletest.NewTable(t, f, viewTopic, recordType)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{a: 5, b: 4}, topictabletest.File{Partition: a, Entries: messages(t, day1, 0, 1, 2, 3, 4)})
	tb.AppendAt(t, now.Add(30*time.Second), map[string]int64{a: 10, b: 4}, topictabletest.File{Partition: a, Entries: messages(t, day2, 6, 7, 8, 9)})
	_, meta = tb.Load(t)
	offsets, err = topictable.DeletableOffsets(meta, now.Add(topictable.LogDeleteGrace+10*time.Second))
	if err != nil || !maps.Equal(offsets, map[string]int64{a: 5, b: 4}) {
		t.Fatalf("got %v %v, want the older snapshot's map", offsets, err)
	}
	if offsets, _ = topictable.DeletableOffsets(meta, now.Add(topictable.LogDeleteGrace+30*time.Second)); offsets[a] != 10 {
		t.Errorf("a grace after the newer snapshot got %v, want its map", offsets)
	}
}

func TestDeleteOnlyFilesWhollyBelowTheMark(t *testing.T) {
	f := topictabletest.StartFiler(t)
	at := func(offset int64) []*filer_pb.LogEntry { return messages(t, day1, offset) }
	below1 := f.PutLogFile(t, viewTopic, partitionA, slices.Concat(at(0), at(4))...)
	below2 := f.PutLogFile(t, viewTopic, partitionA, slices.Concat(at(5), at(9))...)
	straddling := f.PutLogFile(t, viewTopic, partitionA, slices.Concat(at(8), at(12))...)
	newest := f.PutLogFile(t, viewTopic, partitionA, slices.Concat(at(13), at(14))...)
	dir := topic.PartitionDir(viewTopic, partitionA)
	compacted := topic.LogFileName(day1, 0) + ".parquet"
	unranged := topic.LogFileName(day1.Add(-time.Hour), 0)
	for name, extended := range map[string]map[string][]byte{
		compacted: {mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, 0), mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, 4)},
		unranged:  nil,
	} {
		if err := filer_pb.CreateEntry(t.Context(), f.Client, &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{Name: name, Extended: extended}}); err != nil {
			t.Fatal(err)
		}
	}
	f.Put(dir, topic.PartitionFenceName, nil)

	deleted, err := topictable.DeleteCoveredLogFiles(t.Context(), f.Client, viewTopic, partitionA, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(deleted)
	if want := []string{below1, below2, compacted}; !slices.Equal(deleted, slices.Sorted(slices.Values(want))) {
		t.Errorf("deleted %v, want %v", deleted, want)
	}
	for _, kept := range []string{straddling, newest, unranged, topic.PartitionFenceName} {
		if f.Get(dir, kept) == nil {
			t.Errorf("deleted %s", kept)
		}
	}

	if deleted, err = topictable.DeleteCoveredLogFiles(t.Context(), f.Client, viewTopic, partitionA, 100, nil); err != nil || !slices.Equal(deleted, []string{straddling}) {
		t.Errorf("past every offset deleted %v %v, want all but the newest file", deleted, err)
	}
	if deleted, err = topictable.DeleteCoveredLogFiles(t.Context(), f.Client, viewTopic, partitionB, 100, nil); err != nil || len(deleted) != 0 {
		t.Errorf("a partition without files: %v %v", deleted, err)
	}
}
