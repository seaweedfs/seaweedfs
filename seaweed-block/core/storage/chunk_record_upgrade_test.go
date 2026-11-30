package storage

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// legacyVolume builds a v1.0.x volume: 64 blocks of 4 in 16 chunks. Chunks
// 2, 3 and 5 are absent in the presence file; chunk 2 has its block 9 local
// there; chunk 3 gets block 13 from a log entry not yet applied to the extent
// (above the checkpoint). Every other chunk is present.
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

func checkUpgradedKinds(t *testing.T, s *WALStore) {
	t.Helper()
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

// A crash before the store's fence: the record is not used, the presence file
// is still there, and the next open upgrades again.
func TestUpgradeChunkRecordCrashBeforeTheFence(t *testing.T) {
	path := legacyVolume(t)
	s := openForUpgrade(t, path)
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		return errors.New("crash before the descriptor slots")
	}
	if err := upgradeChunkRecord(context.Background(), s, 7); err == nil {
		t.Fatal("the upgrade completed without its fence")
	}
	if _, err := os.Stat(chunkPresencePath(path)); err != nil {
		t.Fatalf("presence removed before the fence: %v", err)
	}
	crashStore(t, s)
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatal(err)
	}
	checkUpgradedKinds(t, next)
}

// A crash after the header and before the presence file is removed: the next
// open finds the record complete and only removes the file.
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
	next := openForUpgrade(t, path)
	if err := upgradeChunkRecord(context.Background(), next, 7); err != nil {
		t.Fatal(err)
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
