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
	oldP, oldG := clearPairGeneration, markerStoreGeneration
	clearPairGeneration = func(*WALStore, *faultRecord) error { return nil } // the bump is a double
	// The doubled bump lands at 8 (selected 7 + 1): the store's generation
	// a cleared record is read against.
	markerStoreGeneration = func(*os.File) (uint64, error) { return 8, nil }
	t.Cleanup(func() {
		clearBumpGeneration, clearRevalidateGeneration, clearSelectedGeneration, clearPairGeneration = oldB, oldR, oldS, oldP
		markerStoreGeneration = oldG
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
	if !markerHoldsTheClearedRecord(t, markerDir, path) {
		t.Fatal("the completed clear did not leave its cleared record in place of the marker")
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
			if step == "published" {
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
	want := []string{"bumped", "quiesced", "revalidated", "undirty", "published"}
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
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the dirty mark remains after the finish: %v", err)
	}
	if !markerHoldsTheClearedRecord(t, markerDir, path) {
		t.Fatal("after the finish the marker file does not hold the cleared record")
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

// A failed quiesce keeps both marks and reports no success; a failure after
// the cleared record is published finds the clear completed (the record in
// place, never an absent marker).
func TestC7FinishFailuresKeepTheFaultOrComplete(t *testing.T) {
	for _, tc := range []struct {
		step        string
		wantCleared bool
	}{{"quiesced", false}, {"published", true}} {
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
			if !errors.Is(err, boom) || res.Cleared != tc.wantCleared {
				t.Fatalf("failure at %s: %+v %v; want the failure with Cleared=%v", tc.step, res, err, tc.wantCleared)
			}
			rec, rerr := readFaultRecord(FaultMarkerPath(markerDir, path))
			if rerr != nil {
				t.Fatalf("after a failure at %s the marker file is unreadable or gone: %v", tc.step, rerr)
			}
			if got := rec.Phase == clearPhaseCleared; got != tc.wantCleared {
				t.Fatalf("after a failure at %s the marker holds phase %q; want cleared=%v", tc.step, rec.Phase, tc.wantCleared)
			}
			_, derr := os.Stat(DirtyMarkPath(markerDir, path))
			if !tc.wantCleared && derr != nil {
				t.Fatalf("after a failure at %s the dirty mark is gone: %v", tc.step, derr)
			}
		})
	}
}

// Failures injected at the finish's REAL operations (their returned errors):
// the cleared record's directory sync failing after its rename is an
// uncertain outcome (under the flock; the record in place) whose resume in
// the next boot completes with no second bump; its file sync failing before
// the rename keeps the bumped record; a failed quiesce sync keeps both marks.
func TestC7FinishRealOperationFailures(t *testing.T) {
	t.Run("the cleared record's directory sync fails after its rename", func(t *testing.T) {
		path, markerDir := faultedInBoot(t, bootA)
		inBoot(t, bootB)
		bumps := withGenerationDouble(t)
		old := durableDirSync
		t.Cleanup(func() { durableDirSync = old })
		held := false
		durableDirSync = func(dir string, data []byte) error {
			if strings.Contains(string(data), `"phase":"`+clearPhaseCleared+`"`) {
				held = lockContended(t, path) // measured at the failure
				return errors.New("injected marker directory sync EIO")
			}
			return old(dir, data)
		}
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if !errors.Is(err, ErrClearOutcomeUncertain) || res.Cleared {
			t.Fatalf("finish with a failing sync after the rename: %+v %v; want ErrClearOutcomeUncertain", res, err)
		}
		if !held {
			t.Fatal("the flock was free at the cleared record's sync")
		}
		if rec, rerr := readFaultRecord(FaultMarkerPath(markerDir, path)); rerr != nil || rec.Phase != clearPhaseCleared {
			t.Fatalf("marker after the uncertain outcome: %+v %v; want the cleared record", rec, rerr)
		}
		durableDirSync = old
		inBoot(t, bootC)
		if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.AlreadyCleared {
			t.Fatalf("resume in the next boot: %+v %v; want AlreadyCleared (the record re-published)", res, err)
		}
		if *bumps != 1 {
			t.Fatalf("%d bumps across the failure and the resume; want 1", *bumps)
		}
	})
	t.Run("the cleared record's file sync fails before its rename", func(t *testing.T) {
		path, markerDir := faultedInBoot(t, bootA)
		inBoot(t, bootB)
		bumps := withGenerationDouble(t)
		old := durableFileSync
		t.Cleanup(func() { durableFileSync = old })
		durableFileSync = func(f *os.File, data []byte) error {
			if strings.Contains(string(data), `"phase":"`+clearPhaseCleared+`"`) {
				return errors.New("injected cleared record fsync EIO")
			}
			return old(f, data)
		}
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err == nil || res.Cleared || errors.Is(err, ErrClearOutcomeUncertain) {
			t.Fatalf("finish with a failing file sync before the rename: %+v %v; want a plain failure", res, err)
		}
		if rec, rerr := readFaultRecord(FaultMarkerPath(markerDir, path)); rerr != nil || rec.Phase != clearPhaseBumped {
			t.Fatalf("marker after the failure: %+v %v; want the bumped record", rec, rerr)
		}
		durableFileSync = old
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
}
