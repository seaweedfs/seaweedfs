package storage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// This allocation bound is deliberately loose: one changed leaf and its
// bounded-fanout ancestors fit well below it, whereas copying the 1-TiB
// entry vector alone costs 6 MiB. It is a copy-cost control, not a CPU or
// whole-store stop qualification.
func TestChunkMapCheckpointOneChangedPageDoesNotCopyTheWholeMap(t *testing.T) {
	d := mapDescriptorV3(t)
	d.VolumeSize = 1 << 40
	d.MapFormatID = mapFormatIDCoverage
	const chunkBlocks = 1024
	m, err := createChunkLSNMapV3(filepath.Join(t.TempDir(), "map"), d, chunkBlocks)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	shape, err := mapShapeForV3(d, chunkBlocks)
	if err != nil {
		t.Fatal(err)
	}
	empty := &chunkLocalBits{}
	entries := make([]chunkLSNEntryV3, shape.chunks)
	for i := range entries {
		entries[i] = chunkLSNEntryV3{Unknown: true, Local: empty}
	}
	prior, err := m.Prepare(1, 0, entries, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries[0] = chunkLSNEntryV3{LSN: 1, Unknown: true, Local: empty.mark(0, chunkBlocks)}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	next, err := m.Prepare(2, 1, entries, prior)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if prior.entries[0].LSN != 0 || next.entries[0].LSN != 1 {
		t.Fatal("preparation changed the prior snapshot or lost the changed page")
	}
	const allocationBound = 2 << 20
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > allocationBound {
		t.Fatalf("one changed page allocated %d bytes at 1 TiB; bound %d excludes a whole-map copy", allocated, allocationBound)
	}
}

// Release creation must not bypass its geometry admission through the store
// API. Stop at ownership acquisition on a broken build: this red must never
// reserve or initialize a hundreds-of-GiB file on the test machine.
func TestReleaseStoreCreatorAppliesTheGeometryCapBeforeIO(t *testing.T) {
	if geometry.LabBigVolume {
		t.Skip("the lab size override is a separate format-creation contract")
	}
	t.Setenv("SWBLOCK_ALLOCATION", "sparse")
	t.Setenv("SWBLOCK_PREZERO", "0")
	t.Setenv("SWBLOCK_SYNC", "fsync")
	previous := testCreateOwnerV3
	testCreateOwnerV3 = func(fd *os.File, published bool) {
		if err := fd.Close(); err != nil {
			t.Error(err)
		}
		t.Fatalf("creation above the release geometry cap reached file ownership (published=%v); legacy-map admission is unbounded", published)
	}
	t.Cleanup(func() { testCreateOwnerV3 = previous })
	path := filepath.Join(t.TempDir(), "oversized")
	blocks := uint32(geometry.MaxNewVolumeBytes/4096 + 1)
	s, err := CreateWALStore(path, blocks, 4096)
	if s != nil {
		s.Close()
	}
	if !errors.Is(err, geometry.ErrVolumeTooLarge) {
		t.Fatalf("oversized release create: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused create left a store: %v", err)
	}
}
