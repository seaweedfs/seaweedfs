package storage

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// legacyVolume builds a v1.0.x volume: 64 blocks of 4 in 16 chunks. Chunks
// 2, 3 and 5 are absent in the presence file; chunk 2 has its block 9 (offset
// 1) local there; chunk 3 gets block 13 from one log entry and blocks 14 and
// 15 from a batch, none applied to the extent (above the checkpoint); its
// block 12 is not local. Every other chunk is present.
func legacyVolume(t *testing.T) string {
	t.Helper()
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	writeSynced(t, s, 9, 9)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(chunkPresencePath(path), []byte("absent 2\nabsent 3\nabsent 5\nlocal 9\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeSynced(t, s, 13, 13) // in the log only
	if _, err := s.WriteBatch(14, [][]byte{blk(14), blk(15)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	return path
}

// openForUpgrade opens a store as the upgrade does: recovered, extent
// draining held, no chunk layer.
func openForUpgrade(t *testing.T, path string) *WALStore {
	t.Helper()
	s, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { s.Close() })
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return s
}

func recordKinds(t *testing.T, s *WALStore) []chunkkernel.Kind {
	t.Helper()
	marked, epoch := s.ChunkStateMarker()
	got, err := loadChunkRecord(chunkRecordDir(s.path), 16, marked, epoch, syncedPos(s))
	if err != nil || !got.Complete {
		t.Fatalf("record not complete: %+v %v", got, err)
	}
	var kinds []chunkkernel.Kind
	for _, e := range got.Pages[0].Entries {
		k, err := chunkRecordKind(e.State)
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, k)
	}
	return kinds
}

// wantLocal is each absent chunk's exact local offsets; every other chunk is
// wholly local.
var wantLocal = map[uint64][]uint64{2: {1}, 3: {1, 2, 3}, 5: nil}

// checkLocalBits pins the store's bitmap block by block.
func checkLocalBits(t *testing.T, s *WALStore) {
	t.Helper()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for c := uint64(0); c < 16; c++ {
		e := s.v3.mapEntries.at(int(c))
		if e.Local == nil {
			t.Fatalf("chunk %d has no bitmap", c)
		}
		want, absent := wantLocal[c]
		for b := uint64(0); b < 4; b++ {
			local := !absent
			for _, w := range want {
				if w == b {
					local = true
				}
			}
			if got := e.Local.all || e.Local.has(b); got != local {
				t.Fatalf("chunk %d block %d local=%v, want %v", c, b, got, local)
			}
		}
	}
}

func checkUpgradedKinds(t *testing.T, s *WALStore) {
	t.Helper()
	checkLocalBits(t, s)
	kinds := recordKinds(t, s)
	want := map[int]chunkkernel.Kind{2: chunkkernel.Partial, 3: chunkkernel.Partial, 5: chunkkernel.Absent}
	for c, k := range kinds {
		w, ok := want[c]
		if !ok {
			w = chunkkernel.Unknown // present: whole, hash unknown
		}
		if k != w {
			t.Fatalf("chunk %d is %s, want %s", c, k, w)
		}
	}
	if _, err := os.Stat(chunkPresencePath(s.path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy presence still there: %v", err)
	}
}

// A v1.0.x volume upgrades at open: present chunks whole and unknown, absent
// ones partial with their local blocks (from the file and from the log not yet
// applied) or absent; the record is complete and the presence file gone.
func TestUpgradeChunkRecordFromLegacyPresence(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), s, 7); err != nil {
		t.Fatal(err)
	}
	checkUpgradedKinds(t, s)
	if c, _, err := s.Coverage(3); err != nil || c != CoverageSome {
		t.Fatalf("chunk 3 coverage %d %v: the log's block was lost", c, err)
	}
}

// A crash before the store's fence, at its first descriptor slot write: the
// pages are complete, the header absent, the presence file there; the next
// open upgrades again.
func TestUpgradeChunkRecordCrashBeforeTheFence(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	crash := errors.New("crash before the descriptor slots")
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		pages, bad, err := readChunkRecordPages(chunkRecordDir(path), 16)
		if err != nil || len(bad) != 0 || len(pages) != 1 || len(pages[0].Entries) != 16 {
			t.Errorf("at the first slot write the pages are not complete: %v %v", bad, err)
		}
		if _, err := os.Stat(chunkRecordDir(path) + "/" + chunkRecordHeaderName); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("header before the fence: %v", err)
		}
		if _, err := os.Stat(chunkPresencePath(path)); err != nil {
			t.Errorf("presence gone before the fence: %v", err)
		}
		return crash
	}
	if err := upgradeChunkRecord(context.Background(), s, 7); !errors.Is(err, crash) {
		t.Fatalf("the upgrade answered %v, want the injected crash", err)
	}
	if writes != 1 {
		t.Fatalf("slot writes %d, want the first one only", writes)
	}
	crashStore(t, s)
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatal(err)
	}
	checkUpgradedKinds(t, next)
}

// A crash after the fence and before the header: both slots marked, no
// header, the presence file there; the next open completes from the store's
// bitmap.
func TestUpgradeChunkRecordCrashAfterTheFence(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	header := chunkRecordDir(path) + "/" + chunkRecordHeaderName
	if err := os.MkdirAll(header, 0o755); err != nil { // the header's write fails
		t.Fatal(err)
	}
	if err := upgradeChunkRecord(context.Background(), s, 7); err == nil {
		t.Fatal("the control needs a failed header write")
	}
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := s.fd.ReadAt(raw, off); err != nil {
			t.Fatal(err)
		}
		if d, err := decodeSlotV3(raw, nil); err != nil || !chunkStateChunk(d.ChunkStateFormat) || d.LocalWorkEpoch != 7 {
			t.Fatalf("slot %d not fenced before the header: %+v %v", off, d, err)
		}
	}
	if _, err := os.Stat(chunkPresencePath(path)); err != nil {
		t.Fatalf("presence gone before the header: %v", err)
	}
	crashStore(t, s)
	if err := os.Remove(header); err != nil {
		t.Fatal(err)
	}
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatal(err)
	}
	checkUpgradedKinds(t, next)
}

// A crash after the header and before the presence file is removed: the next
// open finds the record complete and only removes the file: no page, no
// header and no descriptor slot is written.
func TestUpgradeChunkRecordCrashAfterTheHeader(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), s, 7); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	if err := os.WriteFile(chunkPresencePath(path), []byte("absent 2\n"), 0o644); err != nil {
		t.Fatal(err) // as if the removal had not happened
	}
	type recordFile struct {
		bytes string
		info  os.FileInfo
	}
	snapshot := func() map[string]recordFile {
		out := map[string]recordFile{}
		ents, err := os.ReadDir(chunkRecordDir(path))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range ents {
			name := chunkRecordDir(path) + "/" + e.Name()
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(name)
			if err != nil {
				t.Fatal(err)
			}
			_ = os.SameFile(info, info) // load the file's identity now, not at comparison
			out[e.Name()] = recordFile{string(b), info}
		}
		return out
	}
	before := snapshot()
	next := openForUpgrade(t, path)
	gen := next.v3.pub.current().SlotGen
	next.v3.testBeforeSlotWrite = func() error { return errors.New("no publication on a complete record") }
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatal(err)
	}
	if next.v3.pub.current().SlotGen != gen {
		t.Fatal("a descriptor slot was published on a complete record")
	}
	after := snapshot()
	if len(after) != len(before) {
		t.Fatalf("record files %d -> %d", len(before), len(after))
	}
	for name, b := range before {
		a := after[name]
		if a.bytes != b.bytes || !os.SameFile(a.info, b.info) || !a.info.ModTime().Equal(b.info.ModTime()) {
			t.Fatalf("record file %s rewritten on a complete record", name)
		}
	}
	checkUpgradedKinds(t, next)
}

// After the marker the presence file is not evidence: a completed upgrade
// whose header is damaged, with a presence file that would say "nothing
// absent" (here: one that does not even parse), upgrades again from the
// store's bitmap; an absent chunk stays absent.
func TestUpgradeChunkRecordAfterTheMarkerIgnoresThePresenceFile(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), s, 7); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	if err := os.WriteFile(chunkRecordDir(path)+"/"+chunkRecordHeaderName, []byte("damaged"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(chunkPresencePath(path), []byte("not a presence file\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatalf("the upgrade read the presence file after the marker: %v", err)
	}
	checkUpgradedKinds(t, next)
	if c, _, err := next.Coverage(5); err != nil || c != CoverageNone {
		t.Fatalf("absent chunk 5 coverage %d %v: it would read local bytes, not the remote", c, err)
	}
}

// A store marked at one epoch is not upgraded at another: refused, and its
// bitmap unchanged.
func TestUpgradeChunkRecordAtAnotherEpochIsRefused(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), s, 7); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 8); err == nil {
		t.Fatal("an upgrade at another epoch was taken")
	}
	if c, _, err := next.Coverage(5); err != nil || c != CoverageNone {
		t.Fatalf("absent chunk 5 coverage %d %v after a refused upgrade", c, err)
	}
	if marked, e := next.ChunkStateMarker(); !marked || e != 7 {
		t.Fatalf("marker %v/%d after a refused upgrade", marked, e)
	}
}
