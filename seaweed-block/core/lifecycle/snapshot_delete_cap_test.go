package lifecycle

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// One snapshot delete stages its candidates (the snapshot's root, one segment
// per shard, one entry per chunk) in at most MaxListPages pages of
// MaxListPageEntries; past that the staging refuses ("snapshot-delete intent
// exceeds page limit") and the snapshot cannot be deleted. Every volume this
// code can create must fit: the largest size any build accepts (MaxVolumeBytes,
// the lab tag's limit, at or above a release's MaxNewVolumeBytes) at the only
// chunk size a volume spec takes. Shrinking the page limits or raising the
// size limit past the cap fails here.
func TestLargestCreatableVolumeFitsOneSnapshotDelete(t *testing.T) {
	chunkBytes := normalizeVolumeSpec(VolumeSpec{}).ChunkBytes
	if chunkBytes == 0 {
		t.Fatal("no default chunk size")
	}
	spec := VolumeSpec{VolumeID: "v1", SizeBytes: 1 << 30, ReplicationFactor: 1}
	if err := validateSpec(normalizeVolumeSpec(spec)); err != nil {
		t.Fatalf("the control spec is refused, so the chunk-size check below proves nothing: %v", err)
	}
	spec.ChunkBytes = chunkBytes / 2
	if err := validateSpec(normalizeVolumeSpec(spec)); err == nil {
		t.Fatal("a smaller chunk size is accepted: the largest chunk count is no longer at the default chunk size")
	}
	capacity := uint64(layout.MaxListPages) * uint64(layout.MaxListPageEntries)
	for _, size := range []uint64{geometry.MaxNewVolumeBytes, geometry.MaxVolumeBytes} {
		chunks := (size + uint64(chunkBytes) - 1) / uint64(chunkBytes)
		shards := (chunks + layout.ShardSize - 1) / layout.ShardSize
		candidates := 1 + shards + chunks
		t.Logf("size %d: %d chunks, %d shards, %d candidates of %d", size, chunks, shards, candidates, capacity)
		if candidates > capacity {
			t.Fatalf("a %d-byte volume stages %d snapshot-delete candidates, over the %d (%d pages x %d entries) one delete can hold",
				size, candidates, capacity, layout.MaxListPages, layout.MaxListPageEntries)
		}
	}
}
