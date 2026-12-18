package storage

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
)

// C7 finish (MarkerFirst FALSE): locked -> bumped -> quiesced ->
// revalidated -> undirty -> unlinked -> synced, the fd (and its flock) kept
// until after the last step. The bump and its revalidation are seams that
// fail closed; these tests use a double for them.

func withGenerationDouble(t *testing.T) *int {
	t.Helper()
	bumps := 0
	oldB, oldR, oldS := clearBumpGeneration, clearRevalidateGeneration, clearSelectedGeneration
	// D10: the clear fixes its target from the selected generation at
	// locked->recovered; the double reads a constant 7 (target 8).
	clearSelectedGeneration = func(*WALStore) (uint64, error) { return 7, nil }
	clearBumpGeneration = func(*WALStore, *faultRecord) error { bumps++; return nil }
	clearRevalidateGeneration = func(*WALStore, *faultRecord) error { return nil }
	oldP := clearPairGeneration
	clearPairGeneration = func(*WALStore, *faultRecord) error { return nil } // the bump is a double
	t.Cleanup(func() {
		clearBumpGeneration, clearRevalidateGeneration, clearSelectedGeneration, clearPairGeneration = oldB, oldR, oldS, oldP
	})
	return &bumps
}

func lockContended(t *testing.T, path string) bool {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	return LockWALStoreFile(f) != nil
}

// Product build: the bump is real (step 6; it no longer refuses at a
// seam). A clear after a reboot completes with exactly one bump of the
// store's identity generation, and removes the marker.
func TestC7FinishBumpsTheGenerationOnce(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.Cleared {
		t.Fatalf("clear with the product bump: %+v %v", res, err)
	}
	if g, err := StoreGeneration(path); err != nil || g != g0+1 {
		t.Fatalf("generation after the clear = %d (%v); want %d", g, err, g0+1)
	}
	if _, err := os.Stat(FaultMarkerPath(markerDir, path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the completed clear left the marker: %v", err)
	}
}

// With the double: the steps run in the finish's order, the flock is held at the
// last step and released only after it, and every mark is gone.
func TestC7FinishRunsInOrderAndReleasesTheLockLast(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	withGenerationDouble(t)
	var steps []string
	heldAtSynced, holdsAtSynced := false, false
	var cs *WALStore
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		recoveryStoreForTest: func(s *WALStore) { cs = s },
		finishStepForTest: func(step string) error {
			steps = append(steps, step)
			if step == "synced" {
				heldAtSynced = lockContended(t, path)
				// Both chunk holds are still in effect at the last step (the
				// clear never attaches; nothing released them).
				holdsAtSynced = cs.drainHeld.Load() && cs.v3.pub.retireGate.Load() == retireDeferredV3 && !cs.closed
			}
			return nil
		}})
	if err != nil || !res.Cleared {
		t.Fatalf("finish: %+v %v; want Cleared", res, err)
	}
	want := []string{"bumped", "quiesced", "revalidated", "undirty", "unlinked", "synced"}
	if !reflect.DeepEqual(steps, want) {
		t.Fatalf("finish steps %v; want %v", steps, want)
	}
	if !heldAtSynced {
		t.Fatal("the store's flock was free at the last finalization step")
	}
	if !holdsAtSynced {
		t.Fatal("at the last finalization step the chunk holds were gone or the store was already closed")
	}
	if lockContended(t, path) {
		t.Fatal("the store's flock is still held after the clear returned")
	}
	for _, p := range []string{FaultMarkerPath(markerDir, path), DirtyMarkPath(markerDir, path)} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a mark remains after the finish: %s (%v)", p, err)
		}
	}
}

// A resume after the bump (phase "bumped") does not bump again.
func TestC7FinishResumeAfterTheBumpDoesNotBumpAgain(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	bumps := withGenerationDouble(t)
	stop := errors.New("interrupted after the bump")
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		finishStepForTest: func(step string) error {
			if step == "bumped" {
				return stop
			}
			return nil
		}}); !errors.Is(err, stop) {
		t.Fatalf("setup: %v", err)
	}
	if *bumps != 1 {
		t.Fatalf("setup: %d bumps; want 1", *bumps)
	}
	inBoot(t, bootC)
	resumeHolds := false
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		recoveryStoreForTest: func(s *WALStore) {
			resumeHolds = s.drainHeld.Load() && s.v3.pub.retireGate.Load() == retireDeferredV3
		}}); err != nil || !res.Cleared {
		t.Fatalf("resume: %+v %v; want Cleared", res, err)
	}
	if *bumps != 1 {
		t.Fatalf("the resume bumped again: %d bumps", *bumps)
	}
	if !resumeHolds {
		t.Fatal("the resume recovered without both chunk holds")
	}
}

// A failure after the unlink (its directory sync) restores the marker and
// reports no success; a failed quiesce keeps both marks.
func TestC7FinishFailuresKeepOrRestoreTheMarker(t *testing.T) {
	for _, tc := range []struct {
		step      string
		wantDirty bool
	}{{"quiesced", true}, {"synced", false}} {
		t.Run(tc.step, func(t *testing.T) {
			path, markerDir := faultedInBoot(t, bootA)
			inBoot(t, bootB)
			withGenerationDouble(t)
			boom := errors.New("injected failure at " + tc.step)
			res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
				finishStepForTest: func(step string) error {
					if step == tc.step {
						return boom
					}
					return nil
				}})
			if !errors.Is(err, boom) || res.Cleared {
				t.Fatalf("failure at %s: %+v %v; want the failure, no success", tc.step, res, err)
			}
			if _, err := os.Stat(FaultMarkerPath(markerDir, path)); err != nil {
				t.Fatalf("after a failure at %s the marker is gone: %v", tc.step, err)
			}
			_, derr := os.Stat(DirtyMarkPath(markerDir, path))
			if tc.wantDirty && derr != nil {
				t.Fatalf("after a failure at %s the dirty mark is gone: %v", tc.step, derr)
			}
		})
	}
}

// Failures injected at the finish's REAL operations (their returned errors):
// a failed directory sync after the marker's unlink restores the BUMPED
// record (still under the flock), reports no success, and the next boot
// resumes with no second bump; a failed quiesce sync keeps both marks; a
// failed restore reports no success either (the marker may then be absent).
func TestC7FinishRealOperationFailures(t *testing.T) {
	t.Run("marker directory sync fails after the unlink", func(t *testing.T) {
		path, markerDir := faultedInBoot(t, bootA)
		inBoot(t, bootB)
		bumps := withGenerationDouble(t)
		old := clearFinishDirSync
		t.Cleanup(func() { clearFinishDirSync = old })
		oldR := clearRestoreRecord
		t.Cleanup(func() { clearRestoreRecord = oldR })
		calls := 0
		heldAtRestore := false
		clearFinishDirSync = func(dir string) error {
			calls++
			if calls == 2 { // 1: after the dirty mark's removal; 2: after the marker's unlink
				return errors.New("injected marker directory sync EIO")
			}
			return old(dir)
		}
		clearRestoreRecord = func(p string, r faultRecord) error {
			heldAtRestore = lockContended(t, path) // measured inside the restore
			return oldR(p, r)
		}
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err == nil || res.Cleared {
			t.Fatalf("finish with a failing marker-directory sync: %+v %v; want no success", res, err)
		}
		if !heldAtRestore {
			t.Fatal("the flock was free during the marker restore")
		}
		rec, rerr := readFaultRecord(FaultMarkerPath(markerDir, path))
		if rerr != nil || rec.Phase != clearPhaseBumped {
			t.Fatalf("restored marker: %+v %v; want the bumped record", rec, rerr)
		}
		clearFinishDirSync = old
		inBoot(t, bootC)
		if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
			t.Fatalf("resume in the next boot: %+v %v; want Cleared", res, err)
		}
		if *bumps != 1 {
			t.Fatalf("%d bumps across the failure and the resume; want 1", *bumps)
		}
	})
	t.Run("quiesce sync fails", func(t *testing.T) {
		path, markerDir := faultedInBoot(t, bootA)
		inBoot(t, bootB)
		withGenerationDouble(t)
		old := clearQuiesceSync
		t.Cleanup(func() { clearQuiesceSync = old })
		clearQuiesceSync = func(*WALStore) error { return errors.New("injected quiesce sync EIO") }
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err == nil || res.Cleared {
			t.Fatalf("finish with a failing quiesce: %+v %v; want no success", res, err)
		}
		if _, err := os.Stat(FaultMarkerPath(markerDir, path)); err != nil {
			t.Fatalf("a failed quiesce removed the marker: %v", err)
		}
	})
	t.Run("restore fails too", func(t *testing.T) {
		path, markerDir := faultedInBoot(t, bootA)
		inBoot(t, bootB)
		withGenerationDouble(t)
		oldS, oldR := clearFinishDirSync, clearRestoreRecord
		t.Cleanup(func() { clearFinishDirSync, clearRestoreRecord = oldS, oldR })
		calls := 0
		clearFinishDirSync = func(dir string) error {
			calls++
			if calls == 2 {
				return errors.New("injected marker directory sync EIO")
			}
			return oldS(dir)
		}
		clearRestoreRecord = func(string, faultRecord) error { return errors.New("injected restore EIO") }
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err == nil || res.Cleared {
			t.Fatalf("finish with a failing sync and a failing restore: %+v %v; want no success", res, err)
		}
		for _, want := range []string{"injected marker directory sync EIO", "injected restore EIO"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("the double failure's error %q lacks %q", err, want)
			}
		}
	})
}
