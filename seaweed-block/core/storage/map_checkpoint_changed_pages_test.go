package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"runtime"
	"testing"
)

func TestOwnedMapPreparationDoesNotCopyTheLiveEntryVector(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	// One 64-MiB store with one-block chunks gives a large entry vector
	// without allocating a TiB-sized data file on the test host.
	s, err := createMappedWALStoreV3ForTest(path, 16384, 4096, v3TestWAL, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { _ = s.Close() })
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, blk(0x51)); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	prepared, err := s.prepareOwnedMapCheckpointV3(0)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.abandonV3()
	if prepared.candidate.entries.at(0).LSN != 1 || !prepared.candidate.entries.at(0).Local.has(0) {
		t.Fatal("owned capture lost the appended entry")
	}
	const bound = 128 << 10
	t.Logf("owned preparation allocated %d bytes", after.TotalAlloc-before.TotalAlloc)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > bound {
		t.Fatalf("owned one-page preparation allocated %d bytes; %d excludes the full live entry vector", allocated, bound)
	}
	if prepared.entryCapturePages > 1 {
		t.Fatalf("one changed entry page visited %d live entry pages during capture", prepared.entryCapturePages)
	}
}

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

// Capture, abandon and publication must never retire a later memory version.
func TestOwnedMapCandidatesFreezeCapturedVersions(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	write := func(lba uint32, value byte) {
		t.Helper()
		if _, err := s.Write(lba, blk(value)); err != nil {
			t.Fatal(err)
		}
	}
	prepare := func() *preparedMapPublicationV3 {
		t.Helper()
		p, err := s.prepareOwnedMapCheckpointV3(0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.abandonV3)
		return p
	}
	check := func(p *preparedMapPublicationV3, position uint64, last uint64) {
		t.Helper()
		e := p.candidate.entries.at(0)
		if e.LSN != position || !e.Local.has(last) || e.Local.has(last+1) {
			t.Fatalf("candidate changed: pos=%d last=%d entry=%+v", position, last, e)
		}
	}
	write(0, 0x51)
	abandoned := prepare()
	write(1, 0x52)
	check(abandoned, 1, 0)
	abandoned.abandonV3()
	selected := prepare()
	check(selected, 2, 1)
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, selected, nil); err != nil {
		t.Fatal(err)
	}
	write(2, 0x53)
	held := prepare()
	write(3, 0x54)
	check(held, 3, 2)
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, held, nil); err != nil {
		t.Fatal(err)
	}
	latest := prepare()
	check(latest, 4, 3)
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, latest, nil); err != nil {
		t.Fatal(err)
	}
	crashRecoveryHardeningStore(t, s)
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	r.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	for lba := uint32(0); lba < 4; lba++ {
		if got := readV3(t, r, lba); !bytes.Equal(got, blk(0x51+byte(lba))) {
			t.Fatalf("replay lost bytes at %d", lba)
		}
	}
	// Recovery creates a new mutable owner; it cannot alter the retired snapshots.
	if _, err := r.Write(4, blk(0x55)); err != nil {
		t.Fatal(err)
	}
	check(latest, 4, 3)
}

func TestMapEntryOwnerRolloverKeepsOldSnapshots(t *testing.T) {
	values := make([]chunkLSNEntryV3, 257)
	b := newMapEntryBuilder(snapshotMapEntries(values, mapEntrySnapshot{}))
	b.owner.generation = ^uint64(0)
	old := b.capture()
	b.set(128, chunkLSNEntryV3{LSN: 1})
	next := b.capture()
	b.set(128, chunkLSNEntryV3{LSN: 2})
	if old.at(128).LSN != 0 || next.at(128).LSN != 1 || b.entries.at(128).LSN != 2 {
		t.Fatal("owner rollover changed a frozen page")
	}
}
