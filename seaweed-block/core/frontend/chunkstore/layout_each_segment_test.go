package chunkstore

import (
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// EachSegment is GetHead one segment at a time: one call per segment HEAD's
// root names, each with its shard's range and exactly the references GetHead
// lists in that range, and HEAD's identity with no chunk listed. It reads the
// root once and each segment once, and holds one segment at a time.
func TestEachSegmentIsGetHeadOneSegmentAtATime(t *testing.T) {
	ctx, _, r, _ := threeShardVolume(t)
	full, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	type call struct{ first, end uint64 }
	var calls []call
	got := map[uint64]storage.ChunkRef{}
	octx, count := storage.ObserveCutWork(ctx)
	id, err := r.EachSegment(octx, func(first, end uint64, refs map[uint64]storage.ChunkRef) error {
		calls = append(calls, call{first, end})
		for i, ref := range refs {
			if i < first || i >= end {
				t.Errorf("chunk %d delivered outside its range [%d, %d)", i, first, end)
			}
			got[i] = ref
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []call{{0, layout.ShardSize}, {layout.ShardSize, 2 * layout.ShardSize}, {2 * layout.ShardSize, 3 * layout.ShardSize}}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls %v, want %v", calls, want)
	}
	if !reflect.DeepEqual(got, full.Chunks) {
		t.Fatalf("EachSegment's references differ from GetHead's: %d vs %d", len(got), len(full.Chunks))
	}
	if id.Chunks != nil || id.Gen != full.Gen || id.Epoch != full.Epoch || id.Holder != full.Holder || id.RemoteLSN != full.RemoteLSN {
		t.Fatalf("identity %+v, GetHead %+v", id, full)
	}
	if roots, segs := count(storage.CountRootReads), count(storage.CountSegmentReads); roots != 1 || segs != 3 {
		t.Fatalf("%d root reads, %d segment reads; want 1 and 3", roots, segs)
	}
}
