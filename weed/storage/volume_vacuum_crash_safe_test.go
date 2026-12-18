package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestReconcileMarkerAfterBothRenamesDropsStaleIndexes(t *testing.T) {
	for _, splitIndex := range []bool{false, true} {
		t.Run(map[bool]string{false: "same directory", true: "separate index directory"}[splitIndex], func(t *testing.T) {
			dir, idxDir := t.TempDir(), ""
			idxDir = dir
			if splitIndex {
				idxDir = t.TempDir()
			}
			v, err := NewVolume(dir, idxDir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			want := newRandomNeedle(2)
			for _, n := range []*needle.Needle{newRandomNeedle(1), want} {
				if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := v.deleteNeedle2(newEmptyNeedle(1), false); err != nil {
				t.Fatal(err)
			}
			if err := v.CompactByIndex(nil); err != nil {
				t.Fatal(err)
			}
			v.Close() // leaves the old .ldb with its freshly written LOG
			if err := os.Rename(v.FileName(".cpd"), v.FileName(".dat")); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(v.FileName(".cpx"), v.FileName(".idx")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(v.FileName(".rdb"), []byte("stale"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := v.writeCompactCommitMarker(); err != nil {
				t.Fatal(err)
			}
			if err := v.reconcileCompactState(); err != nil {
				t.Fatal(err)
			}
			for _, ext := range []string{".cpc", ".ldb", ".rdb", ".cpldb"} {
				mustNotExist(t, v.FileName(ext))
			}
			reloaded, err := NewVolume(dir, idxDir, "", 1, NeedleMapLevelDb, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer reloaded.Close()
			got := &needle.Needle{Id: types.NeedleId(2)}
			if _, err := reloaded.readNeedle(got, nil, nil); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Data, want.Data) {
				t.Fatal("compacted needle reads through a stale offset")
			}
			if _, ok := reloaded.nm.Get(1); ok {
				t.Fatal("deleted needle resurrected")
			}
		})
	}
}

func TestCommitCompactKeepsServingWhenStaleIndexStays(t *testing.T) {
	for _, kind := range []NeedleMapKind{NeedleMapInMemory, NeedleMapLevelDb} {
		dir := t.TempDir()
		v, err := NewVolume(dir, dir, "", 1, kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer v.Close()
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
			t.Fatal(err)
		}
		if err := v.CompactByIndex(nil); err != nil {
			t.Fatal(err)
		}
		// a directory with a file in it cannot be unlinked
		blocker := filepath.Join(v.FileName(".rdb"), "keep")
		if err := os.MkdirAll(blocker, 0755); err != nil {
			t.Fatal(err)
		}
		if err := v.CommitCompact(); err == nil {
			t.Fatal("commit ignored a stale index it could not remove")
		}
		mustNotExist(t, v.FileName(".cpc"))
		if _, err := v.readNeedle(&needle.Needle{Id: 1}, nil, nil); err != nil {
			t.Fatalf("volume stopped serving: %v", err)
		}
		if err := os.RemoveAll(v.FileName(".rdb")); err != nil {
			t.Fatal(err)
		}
		if err := v.CommitCompact(); err != nil {
			t.Fatalf("retry: %v", err)
		}
		if _, err := v.readNeedle(&needle.Needle{Id: 1}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// lockInside makes dir impossible to remove until the returned func runs.
func lockInside(t *testing.T, dir string) (unlock func()) {
	t.Helper()
	locked := filepath.Join(dir, "locked")
	file := filepath.Join(locked, "f")
	if err := os.MkdirAll(locked, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0500); err != nil {
		t.Fatal(err)
	}
	unlock = func() { os.Chmod(locked, 0755) }
	t.Cleanup(unlock)
	if os.Remove(file) == nil {
		t.Skip("directory permissions do not stop this user")
	}
	return unlock
}

// A commit that fails after its marker leaves the volume closed. It must not
// come back while the swap is pending; a mount finishes the swap once it can.
func TestPendingSwapKeepsVolumeOutUntilFinished(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	want := newRandomNeedle(2)
	for _, n := range []*needle.Needle{newRandomNeedle(1), want} {
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := v.deleteNeedle2(newEmptyNeedle(1), false); err != nil {
		t.Fatal(err)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatal(err)
	}
	unlock := lockInside(t, v.FileName(".ldb"))
	if err := v.CommitCompact(); err == nil {
		t.Fatal("commit ignored a stale index it could not remove")
	}
	mustExist(t, v.FileName(".cpc"))
	v.Close()

	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.loadExistingVolumes(NeedleMapLevelDb, 0)
	if _, found := location.FindVolume(1); found || location.LoadVolume(0, 1, NeedleMapLevelDb, nil, false) {
		t.Fatal("volume loaded with its swap pending")
	}

	unlock()
	if !location.LoadVolume(0, 1, NeedleMapLevelDb, nil, false) {
		t.Fatal("volume did not load after its swap could finish")
	}
	mustNotExist(t, v.FileName(".cpc"))
	loaded, _ := location.FindVolume(1)
	got := &needle.Needle{Id: 2}
	if _, err := loaded.readNeedle(got, nil, nil); err != nil || !bytes.Equal(got.Data, want.Data) {
		t.Fatalf("needle 2 after the swap: %v", err)
	}
	if _, ok := loaded.nm.Get(1); ok {
		t.Fatal("deleted needle resurrected")
	}
}

// An .idx beside the .dat keeps serving after -dir.idx names another
// directory, so a pending swap has to finish with the .cpx next to it.
func TestPendingSwapFollowsIndexBesideData(t *testing.T) {
	for name, load := range map[string]func(*DiskLocation){
		"startup": func(l *DiskLocation) { l.loadExistingVolumes(NeedleMapLevelDb, 0) },
		"mount":   func(l *DiskLocation) { l.LoadVolume(0, 1, NeedleMapLevelDb, nil, false) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			want := newRandomNeedle(2)
			for _, n := range []*needle.Needle{newRandomNeedle(1), want} {
				if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := v.deleteNeedle2(newEmptyNeedle(1), false); err != nil {
				t.Fatal(err)
			}
			if err := v.CompactByIndex(nil); err != nil {
				t.Fatal(err)
			}
			if err := v.writeCompactCommitMarker(); err != nil {
				t.Fatal(err)
			}
			v.Close()

			location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, t.TempDir(), "", nil, stats.DefaultDiskIOProbeConfig())
			defer location.Close()
			load(location)
			loaded, found := location.FindVolume(1)
			if !found {
				t.Fatal("volume did not load")
			}
			got := &needle.Needle{Id: 2}
			if _, err := loaded.readNeedle(got, nil, nil); err != nil || !bytes.Equal(got.Data, want.Data) {
				t.Fatalf("needle 2 after the swap: %v", err)
			}
			for _, ext := range []string{".cpc", ".cpd", ".cpx"} {
				mustNotExist(t, v.FileName(ext))
			}
		})
	}
}

func TestReconcileRollsForwardPastStuckCompactionDatabase(t *testing.T) {
	dir := t.TempDir()
	v := &Volume{dir: dir, dirIdx: dir, Id: 1}
	for _, ext := range []string{".cpd", ".cpx", ".cpc"} {
		if err := os.WriteFile(v.FileName(ext), []byte(ext), 0644); err != nil {
			t.Fatal(err)
		}
	}
	lockInside(t, v.FileName(".cpldb"))
	if err := v.reconcileCompactState(); err != nil {
		t.Fatal(err)
	}
	mustNotExist(t, v.FileName(".cpc"))
	if got, err := os.ReadFile(v.FileName(".dat")); err != nil || string(got) != ".cpd" {
		t.Fatalf(".dat = %q, %v, want the compacted copy", got, err)
	}
}

func TestReconcileRollBackRemovesCompactionDatabase(t *testing.T) {
	for _, withCopy := range []bool{false, true} {
		dir := t.TempDir()
		v := &Volume{dir: dir, dirIdx: dir, Id: 1}
		if err := os.MkdirAll(v.FileName(".cpldb"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(v.FileName(".cpldb"), "stale"), nil, 0644); err != nil {
			t.Fatal(err)
		}
		if withCopy {
			for _, ext := range []string{".cpd", ".cpx"} {
				if err := os.WriteFile(v.FileName(ext), nil, 0644); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := v.reconcileCompactState(); err != nil {
			t.Fatal(err)
		}
		mustNotExist(t, v.FileName(".cpldb"))
	}
}

func TestLevelDbCompactionRetryDoesNotResurrectDeletedKey(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatal(err)
	}
	mustExist(t, v.FileName(".cpldb"))
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(4), true, false, false); err != nil {
		t.Fatal(err)
	}
	v.lastCompactRevision++ // force makeupDiff to reject the copy
	if err := v.CommitCompact(); err == nil {
		t.Fatal("expected makeupDiff failure")
	}
	mustNotExist(t, v.FileName(".cpldb"))
	if v.tmpNm != nil {
		t.Fatal("abandoned temporary map retained")
	}
	if _, err := v.deleteNeedle2(newEmptyNeedle(2), false); err != nil {
		t.Fatal(err)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatal(err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatal(err)
	}
	if got, ok := v.nm.Get(2); ok {
		t.Fatalf("deleted key resurrected after retry: %v", got)
	}
	for _, id := range []types.NeedleId{1, 3} {
		if _, err := v.readNeedle(&needle.Needle{Id: id}, nil, nil); err != nil {
			t.Fatalf("read %d: %v", id, err)
		}
	}
}

// fileExists is a tiny test helper for asserting file presence.
func mustNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be absent, got err=%v", path, err)
	}
}

func mustExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected %s to exist: %v", path, err)
	}
}

// A crash after the .idx was already renamed away but before the .cpx->.idx
// rename committed leaves only .cpd + .cpx + .cpc on disk. The directory
// pre-pass must roll the swap FORWARD: finish the renames and produce a
// loadable, writable volume holding the compacted needle count. Before the
// fix there was no marker and the loader simply discarded the orphan temp
// files, losing the entire compacted generation.
func TestReconcileRollForwardMarkerOnly(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}

	const liveCount = 6
	for i := uint64(1); i <= liveCount; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	// Delete two so the compacted generation is strictly smaller than the source.
	for _, id := range []uint64{2, 5} {
		if _, err := v.deleteNeedle2(newEmptyNeedle(id), false); err != nil {
			t.Fatalf("delete %d: %v", id, err)
		}
	}
	expectedLive := uint64(liveCount - 2)

	// Generate a valid .cpd/.cpx pair, then close the volume.
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact by index: %v", err)
	}
	v.Close()

	cpd := filepath.Join(dir, "1.cpd")
	cpx := filepath.Join(dir, "1.cpx")
	cpc := filepath.Join(dir, "1.cpc")
	datPath := filepath.Join(dir, "1.dat")
	idxPath := filepath.Join(dir, "1.idx")
	mustExist(t, cpd)
	mustExist(t, cpx)

	// Simulate the mid-commit crash: the original .dat/.idx are gone and only
	// the compacted temp files plus the commit marker survive.
	if err := os.Remove(datPath); err != nil {
		t.Fatalf("remove dat: %v", err)
	}
	if err := os.Remove(idxPath); err != nil {
		t.Fatalf("remove idx: %v", err)
	}
	os.RemoveAll(filepath.Join(dir, "1.ldb"))
	if err := os.WriteFile(cpc, nil, 0644); err != nil {
		t.Fatalf("write marker: %v", err)
	}

	// The directory pre-pass should roll the commit forward.
	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.loadExistingVolumes(NeedleMapLevelDb, 0)

	mustNotExist(t, cpd)
	mustNotExist(t, cpx)
	mustNotExist(t, cpc)
	mustExist(t, datPath)
	mustExist(t, idxPath)

	reloaded, found := location.FindVolume(needle.VolumeId(1))
	if !found {
		t.Fatalf("volume not loaded after roll-forward")
	}
	if reloaded.IsReadOnly() {
		t.Fatalf("rolled-forward volume is read-only")
	}
	if got := reloaded.FileCount(); got != expectedLive {
		t.Fatalf("rolled-forward volume has %d needles, want compacted count %d", got, expectedLive)
	}
}

// A crash AFTER .cpd->.dat but BEFORE .cpx->.idx leaves a compacted .dat, a
// stale .idx, and only .cpx + .cpc. The roll-forward must finish the pending
// .cpx->.idx rename, not abandon it -- abandoning pairs the fresh .dat with the
// stale .idx, which is index corruption.
func TestReconcileRollForwardPartialRename(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	const liveCount = 6
	for i := uint64(1); i <= liveCount; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	for _, id := range []uint64{2, 5} {
		if _, err := v.deleteNeedle2(newEmptyNeedle(id), false); err != nil {
			t.Fatalf("delete %d: %v", id, err)
		}
	}
	expectedLive := uint64(liveCount - 2)
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact by index: %v", err)
	}
	v.Close()

	cpd := filepath.Join(dir, "1.cpd")
	cpx := filepath.Join(dir, "1.cpx")
	cpc := filepath.Join(dir, "1.cpc")
	datPath := filepath.Join(dir, "1.dat")
	idxPath := filepath.Join(dir, "1.idx")

	// Crash after the .dat rename committed but before the .idx one: .cpd has
	// become .dat, the stale pre-compact .idx survives, .cpx and the marker remain.
	os.RemoveAll(filepath.Join(dir, "1.ldb"))
	if err := os.Remove(datPath); err != nil {
		t.Fatalf("remove stale dat: %v", err)
	}
	if err := os.Rename(cpd, datPath); err != nil {
		t.Fatalf("rename cpd->dat: %v", err)
	}
	if err := os.WriteFile(cpc, nil, 0644); err != nil {
		t.Fatalf("write marker: %v", err)
	}
	mustNotExist(t, cpd)
	mustExist(t, cpx)
	mustExist(t, idxPath)

	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.loadExistingVolumes(NeedleMapLevelDb, 0)

	mustNotExist(t, cpx)
	mustNotExist(t, cpc)
	mustExist(t, datPath)
	mustExist(t, idxPath)

	reloaded, found := location.FindVolume(needle.VolumeId(1))
	if !found {
		t.Fatalf("volume not loaded after partial roll-forward")
	}
	if got := reloaded.FileCount(); got != expectedLive {
		t.Fatalf("volume has %d needles, want compacted count %d (pending .cpx->.idx was not rolled forward)", got, expectedLive)
	}
}

// With no .cpc marker, leftover .cpd/.cpx are an abandoned generation. The
// pre-pass must roll BACK by deleting them, leaving the live .dat/.idx intact.
func TestReconcileRollBackNoMarker(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	for i := uint64(1); i <= 4; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact by index: %v", err)
	}
	v.Close()

	cpd := filepath.Join(dir, "1.cpd")
	cpx := filepath.Join(dir, "1.cpx")
	datPath := filepath.Join(dir, "1.dat")
	idxPath := filepath.Join(dir, "1.idx")
	mustExist(t, cpd)
	mustExist(t, cpx)
	// No .cpc marker exists.

	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.loadExistingVolumes(NeedleMapInMemory, 0)

	mustNotExist(t, cpd)
	mustNotExist(t, cpx)
	mustExist(t, datPath)
	mustExist(t, idxPath)

	reloaded, found := location.FindVolume(needle.VolumeId(1))
	if !found {
		t.Fatalf("volume not loaded after roll-back")
	}
	if got := reloaded.FileCount(); got != 4 {
		t.Fatalf("rolled-back volume has %d needles, want original 4", got)
	}
}

// A runtime reload (SIGHUP -> LoadNewVolumes -> reconcileCompactStates) must
// NOT roll back an in-flight vacuum of an already-loaded volume: its .cpd/.cpx
// are live, not crash leftovers. The pre-pass only reconciles vids not loaded.
func TestReconcileSkipsLoadedVolumeMidVacuum(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	for i := uint64(1); i <= 4; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	v.Close()

	// Load the volume as a running server would (populates l.volumes).
	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.loadExistingVolumes(NeedleMapInMemory, 0)
	loaded, found := location.FindVolume(needle.VolumeId(1))
	if !found {
		t.Fatalf("volume not loaded")
	}

	// In-flight vacuum: .cpd/.cpx written, commit (.cpc) not yet reached.
	if err := loaded.CompactByIndex(nil); err != nil {
		t.Fatalf("compact by index: %v", err)
	}
	cpd := filepath.Join(dir, "1.cpd")
	cpx := filepath.Join(dir, "1.cpx")
	mustExist(t, cpd)
	mustExist(t, cpx)

	// The reload pre-pass must leave the loaded volume's in-flight temp files alone.
	location.reconcileCompactStates()
	mustExist(t, cpd)
	mustExist(t, cpx)
}

// applyCompactSwap must abort without touching the live .dat/.idx when the
// .cpd/.cpx temp files are missing (a stale or duplicate commit). Before the
// fix a late commit on Windows would RemoveAll the .dat/.idx first and then
// fail the rename, destroying the volume.
func TestApplyCompactSwapMissingTempFilesPreservesLive(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	v.Close()

	datPath := filepath.Join(dir, "1.dat")
	idxPath := filepath.Join(dir, "1.idx")
	mustExist(t, datPath)
	mustExist(t, idxPath)
	datBefore, _ := os.Stat(datPath)

	// No .cpd/.cpx present: the swap must refuse.
	if err := v.applyCompactSwap(); err == nil {
		t.Fatalf("applyCompactSwap should error when .cpd/.cpx are missing")
	}

	mustExist(t, datPath)
	mustExist(t, idxPath)
	if datAfter, _ := os.Stat(datPath); datAfter.Size() != datBefore.Size() {
		t.Fatalf("live .dat changed size: before=%d after=%d", datBefore.Size(), datAfter.Size())
	}
}

// Deleting a volume and recreating the same id must not leave a stale .cpc
// behind for the next load to roll forward against. removeVolumeFiles must
// sweep the marker along with the rest.
func TestDestroyRemovesCommitMarker(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	// Strand a commit marker and its temp files as a crashed commit would.
	cpc := filepath.Join(dir, "1.cpc")
	cpd := filepath.Join(dir, "1.cpd")
	cpx := filepath.Join(dir, "1.cpx")
	for _, p := range []string{cpc, cpd, cpx} {
		if err := os.WriteFile(p, []byte("x"), 0644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	if err := v.Destroy(false, false, false); err != nil {
		t.Fatalf("destroy: %v", err)
	}

	mustNotExist(t, cpc)
	mustNotExist(t, cpd)
	mustNotExist(t, cpx)

	// Recreate the same id and load: there must be no marker to roll forward.
	v2, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("recreate volume: %v", err)
	}
	defer v2.Close()

	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()
	location.reconcileCompactStates()
	mustNotExist(t, cpc)
}

// A VolumeCopy mid-flight writes the same basenames an interrupted commit
// would swap: reconcileCompactStates must skip the vid while the load guard
// reports a copy, and roll the leftover forward once it clears.
func TestReconcileSkipsVidWithCopyInFlight(t *testing.T) {
	dir := t.TempDir()

	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()

	base := filepath.Join(dir, "7")
	for _, ext := range []string{".cpc", ".cpd", ".cpx"} {
		if err := os.WriteFile(base+ext, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(base+".dat", []byte("copy"), 0644); err != nil {
		t.Fatal(err)
	}

	vid := needle.VolumeId(7)
	inFlight := true
	location.loadGuard = func(v needle.VolumeId) (func(), bool) {
		return func() {}, v == vid && inFlight
	}

	location.reconcileCompactStates()
	mustExist(t, base+".cpd")
	if got, err := os.ReadFile(base + ".dat"); err != nil || string(got) != "copy" {
		t.Fatalf("reconcile rolled a swap over a copy's .dat: %q %v", got, err)
	}

	inFlight = false
	location.reconcileCompactStates()
	mustNotExist(t, base+".cpd")
	mustExist(t, base+".dat")
}
