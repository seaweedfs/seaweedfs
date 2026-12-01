package storage

import (
	"path/filepath"
	"runtime"
	"testing"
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
	if prior.entries.at(int(0)).LSN != 0 || next.entries.at(int(0)).LSN != 1 {
		t.Fatal("preparation changed the prior snapshot or lost the changed page")
	}
	const allocationBound = 2 << 20
	t.Logf("one changed page allocated %d bytes", after.TotalAlloc-before.TotalAlloc)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > allocationBound {
		t.Fatalf("one changed page allocated %d bytes at 1 TiB; bound %d excludes a whole-map copy", allocated, allocationBound)
	}
}

func TestChunkMapEntrySnapshotsKeepOldValuesAcrossPageBoundaries(t *testing.T) {
	d := mapDescriptorV3(t)
	d.VolumeSize = 513 * 4 * 4096
	d.MapFormatID = mapFormatIDCoverage
	d.W = 3
	m, err := createChunkLSNMapV3(filepath.Join(t.TempDir(), "map"), d, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	entries := make([]chunkLSNEntryV3, 513)
	for i := range entries {
		entries[i] = chunkLSNEntryV3{Unknown: true, Local: noChunkLocalBits}
	}
	prior, err := m.Prepare(1, 0, entries, nil)
	if err != nil {
		t.Fatal(err)
	}
	positions := map[int]uint64{127: 1, 128: 2, 512: 3}
	for index, position := range positions {
		entries[index] = chunkLSNEntryV3{LSN: position, Unknown: true, Local: noChunkLocalBits.mark(0, 4)}
	}
	next, err := m.Prepare(2, 3, entries, prior)
	if err != nil {
		t.Fatal(err)
	}
	// A caller retaining the mutable source must not be able to change any
	// prepared snapshot, including an unchanged shared entry page.
	for i := range entries {
		entries[i] = chunkLSNEntryV3{LSN: 99}
	}
	loaded, _, err := readChunkLSNMapV3(m.fd, next.descriptor(d), 4)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 513; i++ {
		want := positions[i]
		if e := prior.entries.at(i); e.LSN != 0 || !e.Unknown || len(e.Local.words) != 0 {
			t.Fatalf("prior entry %d changed: %+v", i, e)
		}
		if e := next.entries.at(i); e.LSN != want || !e.Unknown || loaded[i].LSN != want || !loaded[i].Unknown {
			t.Fatalf("snapshot/disk entry %d lost value %d: %+v/%+v", i, want, e, loaded[i])
		}
		if next.entries.at(i).Local.has(0) != (want != 0) || loaded[i].Local.has(0) != (want != 0) {
			t.Fatalf("snapshot/disk entry %d lost local bit", i)
		}
	}
}
