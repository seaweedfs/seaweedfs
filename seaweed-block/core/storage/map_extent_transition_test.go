package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestCoverageUpgradeAfterLegacyGrowthKeepsBothOldRoots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	s, err := createMappedWALStoreV3ForTest(path, 16384, 4096, v3TestWAL, WModeStrict, 128)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	t.Logf("reopen end=%d format=%d", r.v3.ownedMap.live.pins.end, r.v3.pub.current().MapFormatID)
	before, err := r.v3.ownedMap.fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Write(0, blk(0x51)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := r.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	m := r.v3.ownedMap
	after, err := m.fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() <= before.Size() {
		t.Fatal("control did not grow the reopened legacy sidecar")
	}
	r.v3.pub.descMu.Lock()
	slots := []descriptorV3{r.v3.pub.cur, r.v3.pub.other}
	valid := r.v3.pub.otherValid
	r.v3.pub.descMu.Unlock()
	if !valid {
		t.Fatal("control needs two valid old slots")
	}
	want := make([][]chunkLSNEntryV3, len(slots))
	for i, d := range slots {
		want[i], _, err = readChunkLSNMapV3(m.fd, d, m.chunkBlocks)
		if err != nil {
			t.Fatal(err)
		}
	}
	if m.live.pins.end != uint64(after.Size()+4095)/4096 {
		t.Errorf("legacy growth left allocator frontier %d behind file size %d", m.live.pins.end, after.Size())
	}
	r.HoldExtentDrainUntilChunkLayer()
	boom := errors.New("stop before the coverage fence")
	err = r.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{All: true}, nil }, func(ChunkCoverageReader) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("upgrade did not reach the pre-fence cut: %v", err)
	}
	for i, d := range slots {
		got, _, err := readChunkLSNMapV3(m.fd, d, m.chunkBlocks)
		if err != nil {
			t.Fatalf("old slot %d damaged before the new fence: %v", i, err)
		}
		for j, e := range got {
			if e != want[i][j] {
				t.Fatalf("old slot %d entry %d changed: %+v -> %+v", i, j, want[i][j], e)
			}
		}
	}
}

func TestCoverageShapeBudgetsBothLiveEntryRepresentations(t *testing.T) {
	shape := mapShapeV3{chunks: 20 << 20}
	shape.pages = (shape.chunks*17 + coveragePagePayload - 1) / coveragePagePayload
	if coverageShapeAdmitted(shape, 1) {
		t.Fatal("near-budget geometry omitted the second resident entry representation")
	}
	shape.chunks = 8 << 20
	shape.pages = (shape.chunks*17 + coveragePagePayload - 1) / coveragePagePayload
	if !coverageShapeAdmitted(shape, 1) {
		t.Fatal("small metadata-only control refused")
	}
}
