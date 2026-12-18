package storage

import (
	"bytes"
	"errors"
	"os"
	"syscall"
	"testing"
)

// The operator guide's two pending steps for the v1.1.5 WAL fault clear, as
// properties of the clear itself rather than operator actions. A holder
// restarted during a clear (systemd's Restart=on-failure, or a Kubernetes pod
// restarted by its Deployment) must not serve: while the clear runs it holds
// the volume's lock, and it removes the refusal marks only as its last step.

// faultedStore leaves a closed store with its fault marker recorded.
// faultedStore records a serving-side fault in boot A and returns in boot B:
// C7 (B) runs a clear only in a boot after the last potential mutation (the
// boot switch is the seam, for the clear's other steps; not cache evidence).
func faultedStore(t *testing.T) (path, markerDir string) {
	t.Helper()
	inBoot(t, bootA)
	defer inBoot(t, bootB)
	s, path, markerDir := newMarkedStore(t)
	s.syncWALFile = func() error { return syscall.EIO }
	if _, err := s.Write(0, makeBlock(4096, 0x71)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("Sync succeeded with a failing fsync")
	}
	_ = s.Close()
	return path, markerDir
}

// Pending step "restart hold": a start during the clear finds the volume
// locked, and the refusal mark is still there until the clear's last step.
func TestPendingRestartHoldClearHoldsTheLockThroughout(t *testing.T) {
	path, markerDir := faultedStore(t)
	var during, markerDuring bool
	var openErr error
	res, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		duringClearForTest: func() error {
			during = true
			markerDuring = markerPresent(t, markerDir, path)
			s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
			if s != nil {
				_ = s.Close()
			}
			openErr = err
			return nil
		},
	})
	if err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	if !during {
		t.Fatal("the clear never ran its in-clear hook")
	}
	if !errors.Is(openErr, ErrWALStoreLocked) || !errors.Is(openErr, ErrLockedByClear) {
		t.Fatalf("a start during the clear: %v; want ErrWALStoreLocked naming the clear as the holder (ErrLockedByClear)", openErr)
	}
	if !markerDuring {
		t.Fatal("the clear removed the fault marker before its last step")
	}
}

// Pending step "an interrupted clear leaves the volume stopped": a clear that
// stops after its work but before its last step leaves the refusal, so every
// later start refuses until a clear completes.
func TestPendingRestartHoldInterruptedClearKeepsTheRefusal(t *testing.T) {
	path, markerDir := faultedStore(t)
	stop := errors.New("interrupted")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		duringClearForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("an interrupted clear: %v; want the interruption", err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("an interrupted clear removed the fault marker")
	}
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if s != nil {
		_ = s.Close()
	}
	if !errors.Is(err, ErrFaultMarked) {
		t.Fatalf("a start after an interrupted clear: %v; want ErrFaultMarked", err)
	}
}

// REQUIRED (together with the same-flock resume red below). The product's lock
// dies with the clear tool or the host, but the model's exclusion is durable:
// a host crash after the generation bump makes the marker load-bearing. So a clear that starts with only this boot's dirty mark
// persists the fault marker (root fs) under the lock BEFORE its first
// destructive step; "marks last" then carries the exclusion across a crash of
// the tool or the host, after which the boot-scoped dirty mark no longer
// refuses a start.
func TestPendingRestartHoldClearPersistsTheMarkerBeforeItsFirstDestructiveStep(t *testing.T) {
	inBoot(t, bootA)
	s, path, markerDir := newMarkedStore(t)
	if _, err := s.Write(0, makeBlock(4096, 0x72)); err != nil {
		t.Fatal(err)
	}
	// A crash with an unsynced append: this boot's dirty mark, no fault marker.
	_ = s.fd.Close()
	if markerPresent(t, markerDir, path) {
		t.Fatal("a fault marker exists before the clear")
	}
	// C7 (B): in this boot the clear converts the dirty mark into a durable
	// fault record and does no store work; the clear proper runs after a
	// reboot, with the marker already durable.
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Converted {
		t.Fatalf("dirty-only clear in its boot: %+v %v; want Converted", res, err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("the conversion left no durable fault marker")
	}
	inBoot(t, bootB)
	var reached, markerThen bool
	stop := errors.New("host crash before the first destructive step")
	_, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		beforeFirstDestructiveStepForTest: func() error {
			reached = true
			markerThen = markerPresent(t, markerDir, path)
			return stop
		},
	})
	if !errors.Is(err, stop) {
		t.Fatalf("the interrupted clear: %v; want the interruption", err)
	}
	if !reached {
		t.Fatal("the clear never reached its first destructive step")
	}
	if !markerThen {
		t.Fatal("the clear reached its first destructive step without a persisted fault marker")
	}
	// After the crash only the durable marker refuses the start.
	s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if s2 != nil {
		_ = s2.Close()
	}
	if !errors.Is(err, ErrFaultMarked) {
		t.Fatalf("a start after the interrupted clear: %v; want ErrFaultMarked from the persisted marker", err)
	}
}

// The clear takes the holder's SAME store flock (the one every open takes) on
// every run, a resume included: a clear resumed after an interruption is
// refused while a holder holds the store, and changes nothing.
func TestPendingRestartHoldResumeIsRefusedWhileAHolderRuns(t *testing.T) {
	path, markerDir := faultedStore(t)
	stop := errors.New("interrupted")
	if _, err := ClearFault(ClearFaultOptions{
		MarkerDir: markerDir, StorePath: path,
		duringClearForTest: func() error { return stop },
	}); !errors.Is(err, stop) {
		t.Fatalf("the first clear: %v; want the interruption", err)
	}
	// The bytes before, read before the holder locks the file (on Windows the
	// lock is mandatory and refuses this test's own reads).
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A holder holds the store's flock.
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := LockWALStoreFile(f); err != nil {
		f.Close()
		t.Fatalf("take the holder's lock: %v", err)
	}
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	f.Close() // the holder ends; its lock goes with the descriptor
	if !errors.Is(err, ErrWALStoreLocked) || res.Cleared {
		t.Fatalf("a resumed clear while a holder runs: cleared=%v err=%v; want ErrWALStoreLocked", res.Cleared, err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("a refused resume changed the store file")
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("a refused resume removed the fault marker")
	}
}

// The finish clears ALL fault marks: after a
// clear that started from this boot's dirty mark alone, and persisted the
// marker before its first destructive step, a completed clear leaves neither
// the marker nor the dirty mark, and the store opens.
func TestPendingRestartHoldFinishClearsAllMarks(t *testing.T) {
	inBoot(t, bootA) // the mark is of boot A; the clear runs in boot B (C7 B)
	s, path, markerDir := newMarkedStore(t)
	if _, err := s.Write(0, makeBlock(4096, 0x73)); err != nil {
		t.Fatal(err)
	}
	_ = s.fd.Close() // a crash with an unsynced append: the dirty mark only
	if !dirtyMarkPresent(t, markerDir, path) {
		t.Fatal("no dirty mark after an unsynced append")
	}
	// Boot A: the clear converts this boot's dirty mark into a durable fault
	// record (no store work); a reboot, then the clear (C7 B).
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Converted {
		t.Fatalf("the same-boot clear: %+v %v; want the conversion", res, err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("the conversion did not persist the fault marker")
	}
	inBoot(t, bootB)
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	if !markerHoldsTheClearedRecord(t, markerDir, path) || dirtyMarkPresent(t, markerDir, path) {
		t.Fatalf("after the finish: cleared record=%v dirty=%v; want the cleared record and no dirty mark",
			markerHoldsTheClearedRecord(t, markerDir, path), dirtyMarkPresent(t, markerDir, path))
	}
	s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("open after a completed clear: %v", err)
	}
	_ = s2.Close()
}
