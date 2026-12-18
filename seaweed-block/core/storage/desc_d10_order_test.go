package storage

// D10 order reds (the code waits for the ruling and
// is NOT a format release): the clear's target generation tgtG = selected+1
// is persisted TOGETHER with the recovered phase, in ONE durable record write
// (file + dir synced), before any generation mutation. A resume from
// recovered/bumped never recomputes it; a missing/zero target or an overflow
// refuses with no bump and the marks kept. The three production generation
// seams stay refusing; these tests use doubles.

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"sync"
	"testing"
)

// allDurableRecords collects every fault record whose file AND dir sync
// succeeded, in order.
func allDurableRecords(t *testing.T, markerPath string) func() []faultRecord {
	t.Helper()
	var mu sync.Mutex
	var recs []faultRecord
	old := writeDurableStepForTest
	writeDurableStepForTest = func(path string, data []byte, step string) {
		if step != "dir-synced" || path != markerPath {
			return
		}
		var r faultRecord
		if json.Unmarshal(data, &r) == nil {
			mu.Lock()
			recs = append(recs, r)
			mu.Unlock()
		}
	}
	t.Cleanup(func() { writeDurableStepForTest = old })
	return func() []faultRecord {
		mu.Lock()
		defer mu.Unlock()
		return append([]faultRecord(nil), recs...)
	}
}

type genDoubles struct {
	selected      uint64
	selectedErr   error
	selectedCalls int
	bumps         []uint64
}

func withGenDoubles(t *testing.T, d *genDoubles) {
	t.Helper()
	oldS, oldB, oldR, oldP, oldG := clearSelectedGeneration, clearBumpGeneration, clearRevalidateGeneration, clearPairGeneration, markerStoreGeneration
	t.Cleanup(func() {
		clearSelectedGeneration, clearBumpGeneration, clearRevalidateGeneration, clearPairGeneration = oldS, oldB, oldR, oldP
		markerStoreGeneration = oldG
	})
	// A cleared record is read against the doubled bump's target.
	markerStoreGeneration = func(*os.File) (uint64, error) { return d.selected + 1, nil }
	clearPairGeneration = func(*WALStore, *faultRecord) error { return nil } // the bump is a double
	clearSelectedGeneration = func(*WALStore) (uint64, error) {
		d.selectedCalls++
		return d.selected, d.selectedErr
	}
	clearBumpGeneration = func(_ *WALStore, rec *faultRecord) error {
		d.bumps = append(d.bumps, rec.TgtG)
		return nil
	}
	clearRevalidateGeneration = func(*WALStore, *faultRecord) error { return nil }
}

func markerRecord(t *testing.T, markerDir, path string) (faultRecord, bool) {
	t.Helper()
	r, err := readFaultRecord(FaultMarkerPath(markerDir, path))
	if errors.Is(err, os.ErrNotExist) {
		return faultRecord{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return r, true
}

// (1) No durable record ever says "recovered" without its nonzero target:
// the phase and the target are ONE write.
func TestD10RecoveredRecordCarriesItsTarget(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	recs := allDurableRecords(t, FaultMarkerPath(markerDir, path))
	d := &genDoubles{selected: 7}
	withGenDoubles(t, d)
	inBoot(t, bootB)
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil {
		t.Fatalf("clear: %v", err)
	}
	seen := map[string]bool{}
	for i, r := range recs() {
		if r.Phase == clearPhaseRecovered || r.Phase == clearPhaseBumped {
			seen[r.Phase] = true
			if r.TgtG != 8 {
				t.Fatalf("durable record %d has phase %q with tgtG %d; want 8 in the SAME write", i, r.Phase, r.TgtG)
			}
		}
	}
	if !seen[clearPhaseRecovered] || !seen[clearPhaseBumped] {
		t.Fatalf("durable phases observed %v; want both recovered and bumped, each with its target", seen)
	}
	if len(d.bumps) != 1 || d.bumps[0] != 8 {
		t.Fatalf("bumps %v; want [8]", d.bumps)
	}
}

// (2) The selected generation refuses (the product seam today): the clear
// stops with the phase still LOCKED (not recovered), no bump, and both marks
// kept.
func TestD10SelectedRefusalLeavesLocked(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	d := &genDoubles{selectedErr: errClearNotImplemented}
	withGenDoubles(t, d)
	inBoot(t, bootB)
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if !errors.Is(err, errClearNotImplemented) {
		t.Fatalf("clear with a refusing selected generation: %v; want that refusal", err)
	}
	r, ok := markerRecord(t, markerDir, path)
	if !ok {
		t.Fatal("the marker was removed")
	}
	if r.Phase != clearPhaseLocked || r.TgtG != 0 {
		t.Fatalf("after the refusal the record is phase %q tgtG %d; want locked, no target", r.Phase, r.TgtG)
	}
	if len(d.bumps) != 0 {
		t.Fatalf("bumped %v after the selected generation refused", d.bumps)
	}
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); err != nil {
		t.Fatalf("the dirty mark is gone: %v", err)
	}
}

// resumeFrom writes the fault record as a clear interrupted at phase with
// target tgt in boot B left it, then moves to boot C.
func resumeFrom(t *testing.T, phase string, tgt uint64) (path, markerDir string) {
	t.Helper()
	path, markerDir = faultedInBoot(t, bootA)
	r, ok := markerRecord(t, markerDir, path)
	if !ok {
		t.Fatal("no marker")
	}
	r.Phase, r.TgtG, r.LastBoot = phase, tgt, bootB
	if err := writeFaultRecord(FaultMarkerPath(markerDir, path), r); err != nil {
		t.Fatal(err)
	}
	inBoot(t, bootC)
	return path, markerDir
}

// (3) A resume from recovered or bumped never reads the selected generation
// again; it bumps (if at all) with the persisted target. GUARD: holds today.
func TestD10ResumeNeverRecomputesTheTarget(t *testing.T) {
	// A resume from recovered bumps once; from bumped it does not bump again.
	for _, tc := range []struct {
		phase string
		bumps int
	}{{clearPhaseRecovered, 1}, {clearPhaseBumped, 0}} {
		phase := tc.phase
		t.Run(phase, func(t *testing.T) {
			path, markerDir := resumeFrom(t, phase, 8)
			d := &genDoubles{selected: 8} // the bump landed: selected+1 would now be 9
			withGenDoubles(t, d)
			if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if d.selectedCalls != 0 {
				t.Fatalf("the resume read the selected generation %d times; it must use the persisted target", d.selectedCalls)
			}
			if len(d.bumps) != tc.bumps {
				t.Fatalf("resume from %s bumped %d times; want %d", phase, len(d.bumps), tc.bumps)
			}
			for _, b := range d.bumps {
				if b != 8 {
					t.Fatalf("resume bumped with %d; want the persisted 8", b)
				}
			}
		})
	}
}

// (4) A resume whose record lost its target (missing or zero) refuses, with
// no bump and the marks kept; no inferred migration.
func TestD10ResumeWithoutATargetRefuses(t *testing.T) {
	for _, phase := range []string{clearPhaseRecovered, clearPhaseBumped} {
		t.Run(phase, func(t *testing.T) {
			path, markerDir := resumeFrom(t, phase, 0)
			d := &genDoubles{selected: 7}
			withGenDoubles(t, d)
			_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
			if !errors.Is(err, ErrClearRecordMismatch) {
				t.Fatalf("resume with no target: %v; want ErrClearRecordMismatch", err)
			}
			if len(d.bumps) != 0 {
				t.Fatalf("bumped %v with no persisted target", d.bumps)
			}
			if _, ok := markerRecord(t, markerDir, path); !ok {
				t.Fatal("the marker was removed")
			}
		})
	}
}

// (5) selected+1 overflows: refuse before the recovered record, no bump.
func TestD10TargetOverflowRefuses(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	d := &genDoubles{selected: math.MaxUint64}
	withGenDoubles(t, d)
	inBoot(t, bootB)
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err == nil {
		t.Fatal("the clear succeeded with selected = MaxUint64")
	}
	if len(d.bumps) != 0 {
		t.Fatalf("bumped %v on an overflowing target", d.bumps)
	}
	r, ok := markerRecord(t, markerDir, path)
	if !ok || r.Phase != clearPhaseLocked {
		t.Fatalf("after the overflow refusal the record is %+v (present %v); want phase locked", r, ok)
	}
}
