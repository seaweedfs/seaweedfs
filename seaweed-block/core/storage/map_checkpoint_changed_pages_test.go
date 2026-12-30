package storage

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"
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

func TestCoverageCheckpointReusesAnUnchangedReferenceTree(t *testing.T) {
	d := mapDescriptorV3(t)
	d.VolumeSize = 1 << 40
	d.MapFormatID = mapFormatIDCoverage
	const cb = 1024
	m, err := createChunkLSNMapV3(filepath.Join(t.TempDir(), "map"), d, cb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	shape, err := mapShapeForV3(d, cb)
	if err != nil {
		t.Fatal(err)
	}
	entries := make([]chunkLSNEntryV3, shape.chunks)
	local := &chunkLocalBits{all: true, blocks: cb}
	for i := range entries {
		entries[i] = chunkLSNEntryV3{Local: local, Unknown: true}
	}
	prior, err := m.Prepare(1, 0, entries, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.slotsPublishedV3(prior.descriptor(d), prior.descriptor(d), true)
	builder := newMapEntryBuilder(prior.entries)
	builder.set(128, chunkLSNEntryV3{LSN: 1, Local: local, Unknown: true})
	captured := builder.capture()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	next, err := m.prepareNextEntriesV3(0, captured, prior)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	const bound = 256 << 10
	t.Logf("one changed page with all reference pages occupied allocated %d bytes", after.TotalAlloc-before.TotalAlloc)
	if n := after.TotalAlloc - before.TotalAlloc; n > bound {
		t.Fatalf("one changed-page checkpoint allocated %d; bound %d excludes whole reference/live-set rebuilds", n, bound)
	}
	if next.phases.ComparedEntryPages > 1 || next.phases.WrittenPages > uint64(coverageTreeHeight(shape.pages))+2 {
		t.Fatalf("work exceeded one changed path: %+v", next.phases)
	}
	if next.entries.at(128).LSN != 1 || prior.entries.at(128).LSN != 0 {
		t.Fatal("wrong captured version")
	}
	loaded, _, err := readChunkLSNMapV3(m.fd, next.descriptor(d), cb)
	if err != nil || loaded[128].LSN != 1 {
		t.Fatalf("changed path did not round trip: %v", err)
	}
}

func TestCoverageReferencePinsKeepBothSlotsAndHeldCandidates(t *testing.T) {
	d := mapDescriptorV3(t)
	d.VolumeSize = 10000 * 1024 * 4096
	d.MapFormatID = mapFormatIDCoverage
	m, err := createChunkLSNMapV3(filepath.Join(t.TempDir(), "map"), d, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	entries := make([]chunkLSNEntryV3, 10000)
	local := &chunkLocalBits{all: true, blocks: 1024}
	for i := range entries {
		entries[i] = chunkLSNEntryV3{Unknown: true, Local: local}
	}
	prior, err := m.Prepare(1, 0, entries, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.slotsPublishedV3(prior.descriptor(d), prior.descriptor(d), true)
	current := prior
	for round := 0; round < 12; round++ {
		builder := newMapEntryBuilder(current.entries)
		index := round * 777 % len(entries)
		value := builder.entries.at(index)
		value.LSN = uint64(round + 1)
		builder.set(index, value)
		candidate, err := m.prepareNextEntriesV3(0, builder.capture(), current)
		if err != nil {
			t.Fatal(err)
		}
		held, err := m.prepareNextEntriesV3(0, builder.capture(), current)
		if err != nil {
			t.Fatal(err)
		}
		m.slotsPublishedV3(candidate.descriptor(d), current.descriptor(d), true)
		// The newer held candidate remains pinned while other generations churn.
		abandoned, err := m.prepareNextEntriesV3(0, builder.capture(), candidate)
		if err != nil {
			t.Fatal(err)
		}
		m.abandonCandidateV3(abandoned)
		for _, keep := range []*chunkMapCandidateV3{candidate, current, held} {
			got, _, err := readChunkLSNMapV3(m.fd, keep.descriptor(d), 1024)
			if err != nil {
				t.Fatal(err)
			}
			for i, e := range got {
				if e != keep.entries.at(i) { // Decoder creates equivalent immutable bitsets.
					want := keep.entries.at(i)
					if e.LSN != want.LSN || e.Unknown != want.Unknown || e.Local.all != want.Local.all {
						t.Fatalf("root %d lost entry %d", keep.generation, i)
					}
				}
			}
		}
		func() {
			m.liveMu.Lock()
			defer m.liveMu.Unlock()
			roots := make([]mapRootExtentsV3, 0, len(m.live.roots))
			for _, x := range m.live.roots {
				roots = append(roots, x)
			}
			used, _ := usedPagesV3(roots)
			if len(used) != len(m.live.pins.pages) {
				t.Fatal("incremental pins diverged from root census")
			}
			for _, page := range used {
				if m.live.pins.pages[page] == 0 {
					t.Fatal("live extent was freed")
				}
			}
			if len(m.live.pins.high.pages) != len(m.live.pins.pages) || len(m.live.pins.free.pages) > int(m.live.pins.end) {
				t.Fatal("allocator heap grew beyond the live file")
			}
		}()
		m.slotsPublishedV3(held.descriptor(d), candidate.descriptor(d), true)
		current = held
	}
}

func TestMapCheckpointAndStopExposeTypedPhases(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	if _, err := s.Write(0, blk(0x51)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	prepared, err := s.prepareOwnedMapCheckpointV3(0)
	if err != nil {
		t.Fatal(err)
	}
	s.v3.testBeforeSlotWrite = func() error { time.Sleep(20 * time.Millisecond); return nil }
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, prepared, nil); err != nil {
		t.Fatal(err)
	}
	s.v3.testBeforeSlotWrite = nil
	phases := s.ChunkMapStatsV3().LastCheckpoint
	if phases == nil || phases.AtNs == 0 || phases.PrepareNs < 0 || phases.CaptureNs < 0 || phases.PublishNs < int64(10*time.Millisecond) || phases.ComparedEntryPages == 0 || phases.WrittenPages == 0 || phases.TotalNs != phases.CaptureNs+phases.WALSyncNs+phases.ExtentSyncNs+phases.PrepareNs+phases.PublishNs || phases.Error != "" {
		t.Fatalf("checkpoint receipt missing or inconsistent: %+v", phases)
	}
	s.testCloseSnapshot = func() { time.Sleep(20 * time.Millisecond) }
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	stop := s.ChunkMapStatsV3().LastStop
	if stop == nil || stop.AtNs == 0 || stop.TotalNs <= 0 || stop.MapCloseNs < 0 || stop.FileCloseNs < 0 || stop.Error != "" {
		t.Fatalf("stop receipt missing: %+v", stop)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s.ChunkMapStatsV3().LastStop != stop {
		t.Fatal("idempotent Close replaced the first receipt")
	}
}

func TestMapCheckpointPhasesKeepFailedSyncAndStopError(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, blk(0x51)); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("checkpoint phase sync failure")
	s.syncWALFile = func() error { time.Sleep(20 * time.Millisecond); return boom }
	if _, err := s.prepareOwnedMapCheckpointV3(0); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	phases := s.ChunkMapStatsV3().LastCheckpoint
	if phases == nil || phases.WALSyncNs < int64(10*time.Millisecond) || phases.Error == "" || phases.PrepareNs != 0 || phases.WrittenPages != 0 {
		t.Fatalf("failed sync phases misleading: %+v", phases)
	}
	if err := s.Close(); !errors.Is(err, boom) {
		t.Fatalf("Close lost fault: %v", err)
	}
	stop := s.ChunkMapStatsV3().LastStop
	if stop == nil || stop.Error == "" {
		t.Fatalf("failed Close lost typed error: %+v", stop)
	}
}

func TestOwnedMapCheckpointRefusesAnOversizedLegacyMap(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	if err := s.SetLayoutIdentity("copy-1", false); err != nil {
		t.Fatal(err)
	}
	// Admission depends on the already-open store's geometry, before any map I/O.
	s.sb.VolumeSize = 257 << 30
	if p, err := s.prepareOwnedMapCheckpointV3(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		if p != nil {
			p.abandonV3()
		}
		t.Fatalf("oversized legacy checkpoint admitted: %v", err)
	}
}
