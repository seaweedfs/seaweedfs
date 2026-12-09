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
	offsets, err := topictable.DeletableOffsets(meta, topictable.Sightings(nil).Sight(meta, time.Now()), time.Now())
	if err != nil || len(offsets) != 0 {
		t.Fatalf("snapshots just committed gave %v %v, want none", offsets, err)
	}

	f := topictabletest.StartFiler(t)
	tb = topictabletest.NewTable(t, f, viewTopic, recordType)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{a: 5, b: 4}, topictabletest.File{Partition: a, Entries: messages(t, day1, 0, 1, 2, 3, 4)})
	tb.AppendAt(t, now.Add(30*time.Second), map[string]int64{a: 10, b: 4}, topictabletest.File{Partition: a, Entries: messages(t, day2, 6, 7, 8, 9)})
	_, meta = tb.Load(t)
	seen := topictable.Sightings(nil).Sight(meta, now)
	offsets, err = topictable.DeletableOffsets(meta, seen, now.Add(topictable.LogDeleteGrace+10*time.Second))
	if err != nil || !maps.Equal(offsets, map[string]int64{a: 5, b: 4}) {
		t.Fatalf("got %v %v, want the older snapshot's map", offsets, err)
	}
	if offsets, _ = topictable.DeletableOffsets(meta, seen, now.Add(topictable.LogDeleteGrace+30*time.Second)); offsets[a] != 10 {
		t.Errorf("a grace after the newer snapshot got %v, want its map", offsets)
	}
}

// A table update can land long after its snapshot's timestamp, and readers
// see the snapshot only then: the grace runs from when a load first returned
// it, never from the timestamp alone.
func TestDeletableOffsetsWaitAGraceFromTheSighting(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a := topictable.PartitionName(viewTopic, partitionA)
	stamped := time.Now()
	tb.AppendAt(t, stamped, map[string]int64{a: 5}, topictabletest.File{Partition: a, Entries: messages(t, day1, 0, 1, 2, 3, 4)})
	// the update landed two graces after the stamp
	landed := stamped.Add(2 * topictable.LogDeleteGrace)
	_, meta := tb.Load(t)
	seen := topictable.Sightings(nil).Sight(meta, landed)
	for name, at := range map[string]struct {
		seen topictable.Sightings
		now  time.Time
	}{"just sighted": {seen, landed}, "never sighted": {nil, landed.Add(topictable.LogDeleteGrace)}} {
		if offsets, err := topictable.DeletableOffsets(meta, at.seen, at.now); err != nil || len(offsets) != 0 {
			t.Fatalf("%s: got %v %v, want none", name, offsets, err)
		}
	}
	if offsets, err := topictable.DeletableOffsets(meta, seen, landed.Add(topictable.LogDeleteGrace)); err != nil || offsets[a] != 5 {
		t.Fatalf("a grace after the sighting got %v %v, want its map", offsets, err)
	}

	// a later load keeps the first sighting and adds the new snapshot's
	tb.AppendAt(t, stamped.Add(time.Second), map[string]int64{a: 10}, topictabletest.File{Partition: a, Entries: messages(t, day1, 5, 6, 7, 8, 9)})
	_, meta = tb.Load(t)
	seen = seen.Sight(meta, landed.Add(10*time.Second))
	if offsets, _ := topictable.DeletableOffsets(meta, seen, landed.Add(topictable.LogDeleteGrace)); offsets[a] != 5 {
		t.Errorf("a grace after the first sighting got %v, want the first snapshot's map", offsets)
	}
	if offsets, _ := topictable.DeletableOffsets(meta, seen, landed.Add(topictable.LogDeleteGrace+10*time.Second)); offsets[a] != 10 {
		t.Errorf("a grace after the second sighting got %v, want its map", offsets)
	}
}

// A broker's views carry their sightings from load to load, and the first
// load of a table sights every snapshot it holds then, not when it was stamped.
func TestViewsMeasureTheGraceFromTheirFirstLoad(t *testing.T) {
	f := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, f, viewTopic, recordType)
	a := topictable.PartitionName(viewTopic, partitionA)
	tb.Append(t, map[string]int64{a: 5}, topictabletest.File{Partition: a, Entries: messages(t, day1, 0, 1, 2, 3, 4)})
	tables := topictable.NewTables(tb.Catalog, f.FilerClient())
	view := func() *topictable.View {
		view, err := tables.View(t.Context(), viewTopic, tb.Ref, 0)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	before := time.Now()
	view()
	after := time.Now()

	tb.Append(t, map[string]int64{a: 10}, topictabletest.File{Partition: a, Entries: messages(t, day1, 5, 6, 7, 8, 9)})
	reloaded := view()
	if mark, err := reloaded.DeletableMark(a, before.Add(topictable.LogDeleteGrace)); err != nil || mark != 0 {
		t.Fatalf("mark %d %v a grace after the snapshot's stamp, before its first load", mark, err)
	}
	if mark, _ := reloaded.DeletableMark(a, after.Add(topictable.LogDeleteGrace)); mark != 5 {
		t.Fatalf("mark %d a grace after the first load, want the first snapshot's 5", mark)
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
