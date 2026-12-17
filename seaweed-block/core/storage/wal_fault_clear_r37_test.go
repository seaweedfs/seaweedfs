package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// Reds for the review of the clear's projection (rows
// fix_flock_s and fix_flock_opdeath). The store's durable generation is the
// one authoritative export source: every exporter derives its target name
// from it (lifecycle.TargetNameAt), and the clear's finish revalidates it
// before it removes the fault marks.

// P0 (ClearFinish revalidation, Revalidate TRUE): an old generation that
// reappears between the bump and the finish (a stale republish of the
// generation record) makes the finish refuse, and the marker stays.
func TestPendingRevalidateFinishRefusesWhenTheOldGenerationReappears(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		betweenBumpAndFinishForTest: func() error {
			return setStoreGenerationForTest(path, g0) // the stale republish
		},
	})
	if !errors.Is(err, ErrExportRevalidation) {
		t.Fatalf("finish after the old generation reappeared: %v; want ErrExportRevalidation", err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("a refused finish removed the fault marker")
	}
}

// P0 (after a restart only the new target and device identity): once a clear
// has finished, the store exports only the new generation's name; the old
// generation's name is refused.
func TestPendingRevalidateAfterTheClearOnlyTheNewGenerationExports(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	g1, err := StoreGeneration(path)
	if err != nil || g1 != g0+1 {
		t.Fatalf("generation after the clear = %d (%v); want %d", g1, err, g0+1)
	}
	if err := CheckExportGeneration(path, g0); !errors.Is(err, ErrStaleExportGeneration) {
		t.Fatalf("export at the old generation %d: %v; want ErrStaleExportGeneration", g0, err)
	}
	if err := CheckExportGeneration(path, g1); err != nil {
		t.Fatalf("export at the new generation %d: %v", g1, err)
	}
}

// P1 (durable phase, fix_flock_opdeath): a clear interrupted right after its
// durable bump, before it removes the marks, resumes from the durable phase:
// the resume finishes WITHOUT a second bump.
func TestPendingPhaseResumeAfterTheBumpDoesNotBumpAgain(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("tool died after the durable bump")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		betweenBumpAndFinishForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("the interrupted clear: %v; want the interruption", err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("the interrupted clear removed the fault marker")
	}
	inBoot(t, bootC) // a simulated reboot before the resume: each attempt arms its boot, and the clear's own Recover writes (C7 B)
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("the resumed clear: cleared=%v err=%v", res.Cleared, err)
	}
	if g, err := StoreGeneration(path); err != nil || g != g0+1 {
		t.Fatalf("generation after the resume = %d (%v); want %d (one bump in all)", g, err, g0+1)
	}
}

// One atomic clear record (the fault marker holds the phase, the store's
// identity and the expected generations g0 and g1), so the model's single
// ClearBump and single ClearFinish steps are not split. These pin the two
// crash windows a split would open.

// P0 window: a completed clear retires its phase with the marker, together.
// A NEW fault after it is cleared from the start, with recovery and a new
// bump (g0+2), never "resumed" from a stale bumped phase.
func TestPendingRecordCompletedClearLeavesNoPhaseToResume(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("first clear: cleared=%v err=%v", res.Cleared, err)
	}
	// A holder runs at g0+1 and hits a NEW fault.
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("open after the first clear: %v", err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return errFsyncForTest }
	if _, err := s.Write(2, makeBlock(4096, 0x74)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("Sync succeeded with a failing fsync")
	}
	_ = s.Close()
	inBoot(t, bootC) // a simulated reboot before the resume: each attempt arms its boot, and the clear's own Recover writes (C7 B)
	var recovered bool
	if res, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error { recovered = true; return nil },
	}); err != nil || !res.Cleared {
		t.Fatalf("second clear: cleared=%v err=%v", res.Cleared, err)
	}
	if !recovered {
		t.Fatal("the second clear skipped recovery: it resumed a stale phase")
	}
	if g, err := StoreGeneration(path); err != nil || g != g0+2 {
		t.Fatalf("generation after two clears = %d (%v); want %d", g, err, g0+2)
	}
}

// P1 window: the store's new generation is durable but the record does not
// yet say "bumped" (a crash between the two). The resume recognises that the
// store already holds the record's expected g1 and finishes without a second
// bump; a generation that is neither g0 nor g1 is refused.
func TestPendingRecordResumeAfterTheStoreBumpBeforeThePhase(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("crash after the durable store generation, before the record says bumped")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		afterStoreBumpBeforePhaseForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("interrupted clear: %v; want the interruption", err)
	}
	if g, err := StoreGeneration(path); err != nil || g != g0+1 {
		t.Fatalf("store generation after the interruption = %d (%v); want %d", g, err, g0+1)
	}
	inBoot(t, bootC) // a simulated reboot before the resume: each attempt arms its boot, and the clear's own Recover writes (C7 B)
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("resumed clear: cleared=%v err=%v", res.Cleared, err)
	}
	if g, err := StoreGeneration(path); err != nil || g != g0+1 {
		t.Fatalf("generation after the resume = %d (%v); want %d (no second bump)", g, err, g0+1)
	}
}

// The record refuses a store generation it did not expect.
func TestPendingRecordRefusesAnUnexpectedStoreGeneration(t *testing.T) {
	path, markerDir := faultedStore(t)
	g0, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	// Interrupt AFTER the target is persisted (D10 fixes tgtG = g0+1 at
	// locked->recovered, after the clear's Recover): the record now expects
	// g0/g0+1. An interruption before the Recover leaves no target, and a
	// resume then computes one from whatever the store holds.
	stop := errors.New("interrupted")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		afterStoreBumpBeforePhaseForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("interrupted clear: %v", err)
	}
	if err := setStoreGenerationForTest(path, g0+5); err != nil {
		t.Fatal(err)
	}
	inBoot(t, bootC) // a simulated reboot before the resume: each attempt arms its boot, and the clear's own Recover writes (C7 B)
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); !errors.Is(err, ErrClearRecordMismatch) {
		t.Fatalf("resume with store generation g0+5 against a record expecting g0/g0+1: %v; want ErrClearRecordMismatch", err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("a refused resume removed the marker")
	}
}

var errFsyncForTest error = syscall.EIO

// Implementation gate (the accepted projection r2): a record names its
// store; a resume finds a FOREIGN store at the path (another store's identity,
// the same generation) and refuses BEFORE any mutation, keeping the marker.
func TestPendingRecordRefusesAForeignStoreWithTheSameGeneration(t *testing.T) {
	path, markerDir := faultedStore(t)
	stop := errors.New("interrupted")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("interrupted clear: %v", err)
	}
	// Another store, created fresh at the same generation, replaces the file.
	other := filepath.Join(t.TempDir(), "other.bin")
	s2, err := CreateWALStoreWithOptions(other, 32, 4096, WALStoreOptions{WMode: WModeStrict})
	if err != nil {
		t.Fatal(err)
	}
	_ = s2.Close()
	gOrig, err := StoreGeneration(path)
	if err != nil {
		t.Fatalf("generation of the original store: %v", err)
	}
	idOrig, err := StoreIdentity(path)
	if err != nil {
		t.Fatalf("identity of the original store: %v", err)
	}
	gOther, err := StoreGeneration(other)
	if err != nil {
		t.Fatalf("generation of the other store: %v", err)
	}
	idOther, err := StoreIdentity(other)
	if err != nil {
		t.Fatalf("identity of the other store: %v", err)
	}
	if gOrig != gOther || idOrig == idOther {
		t.Fatalf("test setup: want equal generations and distinct identities; got g %d/%d, id %v/%v", gOrig, gOther, idOrig, idOther)
	}
	// Replace the file at the path (a new inode, as a restore or a misplaced
	// copy would), then check what the path now holds.
	if err := os.Rename(other, path); err != nil {
		t.Fatal(err)
	}
	if g, err := StoreGeneration(path); err != nil || g != gOrig {
		t.Fatalf("replaced path: generation %d (%v); want %d", g, err, gOrig)
	}
	if id, err := StoreIdentity(path); err != nil || id != idOther {
		t.Fatalf("replaced path: identity %v (%v); want the other store's %v", id, err, idOther)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	inBoot(t, bootC) // a simulated reboot before the resume: each attempt arms its boot, and the clear's own Recover writes (C7 B)
	var mutated bool
	_, err = ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error { mutated = true; return nil },
	})
	if !errors.Is(err, ErrClearRecordMismatch) {
		t.Fatalf("resume against a foreign store with the same generation: %v; want ErrClearRecordMismatch", err)
	}
	if mutated {
		t.Fatal("the resume reached a mutation before it checked the store's identity")
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(raw, after) {
		t.Fatal("the refused resume changed the foreign store")
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("the refused resume removed the marker")
	}
}

// C4 (an existing marker may come from an interrupted create, a death between
// the create and the directory sync): the clear re-syncs the marker file and
// then its directory before its first mutation, on a fresh run and on a
// resume, and either sync failing stops it before any mutation with the marker
// kept. Every case has its own store, and asserts the clear record's phase at
// entry ("" = no clear yet, the serving side's marker; "locked" = a resume of
// a clear interrupted before its first mutation).
//
// markerSyncForTest runs after each successful sync, with "file" or "dir"; an
// error it returns makes the clear treat that sync as failed. This exercises
// the clear's HANDLING of a failed sync, not an actual failed persistence.
func TestPendingMarkerResyncMatrix(t *testing.T) {
	for _, mode := range []string{"fresh", "resume"} {
		for _, failing := range []string{"", "file", "dir"} {
			name := mode + "/" + map[string]string{"": "success", "file": "file-sync-fails", "dir": "dir-sync-fails"}[failing]
			t.Run(name, func(t *testing.T) {
				path, markerDir := faultedStore(t)
				wantPhase := ""
				if mode == "resume" {
					stop := errors.New("interrupted before the first mutation")
					if _, err := ClearFault(ClearFaultOptions{
						MarkerDir: markerDir, StorePath: path,
						beforeFirstDestructiveStepForTest: func() error { return stop },
					}); !errors.Is(err, stop) {
						t.Fatalf("setup clear: %v; want the interruption", err)
					}
					wantPhase = "locked"
				}
				if phase, err := ClearRecordPhase(markerDir, path); err != nil || phase != wantPhase {
					t.Fatalf("phase at entry = %q (%v); want %q", phase, err, wantPhase)
				}
				if mode == "resume" {
					// The interrupted attempt armed boot B: a resume runs in a later boot.
					inBoot(t, bootC)
				}
				boom := errors.New("sync of the marker " + failing + " failed")
				stop := errors.New("stop at the first mutation")
				var steps, atMutation []string
				var mutated bool
				_, err := ClearFault(ClearFaultOptions{
					MarkerDir: markerDir, StorePath: path,
					markerSyncForTest: func(step string) error {
						steps = append(steps, step)
						if step == failing {
							return boom
						}
						return nil
					},
					beforeFirstDestructiveStepForTest: func() error {
						mutated = true
						atMutation = append([]string(nil), steps...)
						return stop
					},
				})
				if failing == "" {
					if !errors.Is(err, stop) {
						t.Fatalf("clear: %v; want the stop at the first mutation", err)
					}
					if len(atMutation) < 2 || atMutation[0] != "file" || atMutation[1] != "dir" {
						t.Fatalf("syncs before the first mutation %q; want the marker file, then its directory", atMutation)
					}
					return
				}
				if !errors.Is(err, boom) {
					t.Fatalf("clear with the %s sync failing: %v; want that failure", failing, err)
				}
				if mutated {
					t.Fatalf("the clear mutated after the marker %s sync failed", failing)
				}
				if !markerPresent(t, markerDir, path) {
					t.Fatalf("the %s sync failure removed the marker", failing)
				}
			})
		}
	}
}
