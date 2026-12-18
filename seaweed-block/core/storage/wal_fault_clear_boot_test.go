package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// C7 = (B) "reboot the host, then clear". These tests switch the
// boot identity through the seam to cover the clear's DECISIONS only; they
// are not evidence of cache loss (that is the real reboot trace).

const (
	bootA = "aaaaaaaa-0000-4000-8000-00000000000a"
	bootB = "bbbbbbbb-0000-4000-8000-00000000000b"
	bootC = "cccccccc-0000-4000-8000-00000000000c"
)

func inBoot(t *testing.T, id string) {
	t.Helper()
	old := bootIDSource
	bootIDSource = func() (string, error) { return id, nil }
	t.Cleanup(func() { bootIDSource = old })
}

// faultedInBoot creates a store and records a serving-side fault in boot id
// (through the serving path: a failed WAL fsync).
func faultedInBoot(t *testing.T, id string) (path, markerDir string) {
	t.Helper()
	inBoot(t, id)
	path = filepath.Join(t.TempDir(), "v1.bin")
	markerDir = t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	s.noteFsyncFailure(errors.New("injected WAL fsync EIO"))
	_ = s.Close()
	if _, err := os.Stat(FaultMarkerPath(markerDir, path)); err != nil {
		t.Fatalf("setup: no fault marker: %v", err)
	}
	return path, markerDir
}

func readRecordT(t *testing.T, markerDir, path string) faultRecord {
	t.Helper()
	rec, err := readFaultRecord(FaultMarkerPath(markerDir, path))
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// The serving side's fault record carries the faulting boot as both its
// original and its last potentially mutating boot (SSyncFail).
func TestC7ServingFaultRecordsItsBoot(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	rec := readRecordT(t, markerDir, path)
	if rec.OrigBoot != bootA || rec.LastBoot != bootA {
		t.Fatalf("fault record boots orig %q last %q; want both %q", rec.OrigBoot, rec.LastBoot, bootA)
	}
}

// RefuseSameBoot: a clear in the boot of the last potential mutation is
// refused before any mutation (record and store unchanged).
func TestC7ClearInTheFaultingBootIsRefusedBeforeAnyMutation(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	before, _ := os.ReadFile(FaultMarkerPath(markerDir, path))
	store, _ := os.ReadFile(path)
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if !errors.Is(err, ErrClearSameBoot) {
		t.Fatalf("clear in the faulting boot: %v; want ErrClearSameBoot", err)
	}
	if after, _ := os.ReadFile(FaultMarkerPath(markerDir, path)); string(after) != string(before) {
		t.Fatalf("the refused clear rewrote the record:\n%s\n->\n%s", before, after)
	}
	if after, _ := os.ReadFile(path); string(after) != string(store) {
		t.Fatal("the refused clear changed the store")
	}
}

// Admit + Arm: after a reboot the clear proceeds, and the record names the
// current boot as the last potentially mutating one BEFORE its first
// destructive step.
func TestC7ClearAfterARebootArmsTheBootBeforeItsFirstMutation(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	// Both boots are read INSIDE the hook: since step 6 the clear completes
	// and removes the record afterwards.
	armed, orig := "", ""
	_, _ = ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error {
			rec := readRecordT(t, markerDir, path)
			armed, orig = rec.LastBoot, rec.OrigBoot
			return nil
		}})
	if armed != bootB {
		t.Fatalf("last mutating boot before the first destructive step %q; want %q (armed)", armed, bootB)
	}
	if orig != bootA {
		t.Fatalf("the arm changed the original boot to %q", orig)
	}
}

// Interrupted in boot B, a resume in B is refused (B may have left
// failed-visible bytes); in C it proceeds and re-arms C.
func TestC7InterruptedClearResumesOnlyInALaterBoot(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	interrupted := errors.New("interrupted")
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error { return interrupted }}); !errors.Is(err, interrupted) {
		t.Fatalf("setup: interrupted clear: %v", err)
	}
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); !errors.Is(err, ErrClearSameBoot) {
		t.Fatalf("resume in the boot of the interrupted attempt: %v; want ErrClearSameBoot", err)
	}
	inBoot(t, bootC)
	armed := ""
	_, _ = ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error {
			armed = readRecordT(t, markerDir, path).LastBoot
			return nil
		}})
	if armed != bootC {
		t.Fatalf("resume in a later boot armed %q; want %q", armed, bootC)
	}
}

// ArmFail: an arm whose record sync fails refuses with no store work.
func TestC7FailedArmRefusesWithNoStoreWork(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	destructive := false
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		markerSyncForTest:                 func(string) error { return errors.New("injected arm sync EIO") },
		beforeFirstDestructiveStepForTest: func() error { destructive = true; return nil }})
	if err == nil || destructive {
		t.Fatalf("failed arm: err %v, reached the first destructive step %v; want an error and no store work", err, destructive)
	}
}

// Convert: a dirty mark of THIS boot and no fault record: the clear durably
// converts it into a fault record of this boot and does no store work; the
// same boot then refuses, a later boot proceeds.
func TestC7DirtyOnlyIsConvertedBeforeTheReboot(t *testing.T) {
	inBoot(t, bootA)
	path := filepath.Join(t.TempDir(), "v1.bin")
	markerDir := t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeDurable(DirtyMarkPath(markerDir, path), []byte(bootA)); err != nil {
		t.Fatal(err)
	}
	store, _ := os.ReadFile(path)
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.Converted || res.Cleared {
		t.Fatalf("dirty-only clear in its boot: %+v %v; want Converted, not Cleared", res, err)
	}
	rec := readRecordT(t, markerDir, path)
	if rec.OrigBoot != bootA || rec.LastBoot != bootA || rec.StoreUUID == "" {
		t.Fatalf("converted record %+v; want orig=last=%s and the store UUID", rec, bootA)
	}
	if after, _ := os.ReadFile(path); string(after) != string(store) {
		t.Fatal("the conversion changed the store")
	}
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); !errors.Is(err, ErrClearSameBoot) {
		t.Fatalf("clear after the conversion, same boot: %v; want ErrClearSameBoot", err)
	}
}

// ClearNoop: a stale dirty mark alone (an earlier boot) is a no-op; no
// record is written.
func TestC7StaleDirtyMarkAloneIsANoOp(t *testing.T) {
	inBoot(t, bootA)
	path := filepath.Join(t.TempDir(), "v1.bin")
	markerDir := t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if err := writeDurable(DirtyMarkPath(markerDir, path), []byte(bootA)); err != nil {
		t.Fatal(err)
	}
	inBoot(t, bootB)
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || res.Cleared || res.Converted {
		t.Fatalf("stale dirty mark alone: %+v %v; want a no-op", res, err)
	}
	if _, err := os.Stat(FaultMarkerPath(markerDir, path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the no-op wrote a record: %v", err)
	}
}

// RefuseUnknown: a record whose boot binding is missing or malformed, or an
// unknown current boot, refuses before any mutation.
func TestC7UnknownBootBindingRefuses(t *testing.T) {
	for _, tc := range []struct {
		name       string
		orig, last string
		current    string
	}{
		{"missing binding", "", "", bootB},
		{"malformed last boot", bootA, "x", bootB},
		{"unknown current boot", bootA, bootA, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, markerDir := faultedInBoot(t, bootA)
			rec := readRecordT(t, markerDir, path)
			rec.OrigBoot, rec.LastBoot = tc.orig, tc.last
			raw, _ := json.Marshal(rec)
			if err := writeDurable(FaultMarkerPath(markerDir, path), raw); err != nil {
				t.Fatal(err)
			}
			cur := tc.current
			old := bootIDSource
			bootIDSource = func() (string, error) {
				if cur == "" {
					return "", errors.New("injected: boot_id unreadable")
				}
				return cur, nil
			}
			defer func() { bootIDSource = old }()
			_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
			if !errors.Is(err, ErrBootIdentityUnknown) {
				t.Fatalf("%s: %v; want ErrBootIdentityUnknown", tc.name, err)
			}
			if after := readRecordT(t, markerDir, path); after.OrigBoot != tc.orig || after.LastBoot != tc.last {
				t.Fatalf("the refused clear rewrote the binding: %+v", after)
			}
		})
	}
}

// The marked path's binding and same-boot checks come BEFORE the store's
// descriptor is read: in the boot of the last potential mutation, even
// unreadable descriptor slots refuse as same-boot (they must not mask it).
func TestC7SameBootRefusalPrecedesTheDescriptorRead(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	junk := make([]byte, 2*slotSizeV3)
	for i := range junk {
		junk[i] = 0x5a
	}
	if _, err := f.WriteAt(junk, slotAOffsetV3); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	_, err = ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if !errors.Is(err, ErrClearSameBoot) {
		t.Fatalf("same-boot clear with unreadable descriptor slots: %v; want ErrClearSameBoot", err)
	}
}

// The clear's recovery runs under the serving
// path's two chunk holds, installed BEFORE its Recover: no extent drain until
// a chunk layer attaches, and no BASE retirement. The clear never attaches;
// its success is offline only.
func TestC7ClearRecoversUnderTheChunkHolds(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	seen := false
	var drainHeld, retirementDeferred bool
	_, _ = ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		recoveryStoreForTest: func(s *WALStore) {
			seen = true
			drainHeld = s.drainHeld.Load()
			retirementDeferred = s.v3.pub.retireGate.Load() == retireDeferredV3
		}})
	if !seen {
		t.Fatal("the clear did not reach its recovery")
	}
	if !drainHeld || !retirementDeferred {
		t.Fatalf("before the clear's Recover: extent drain held %v, BASE retirement deferred %v; want both", drainHeld, retirementDeferred)
	}
}
