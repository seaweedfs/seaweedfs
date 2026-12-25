package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A failed fsync of the store's file leaves a durable fault marker on another
// filesystem (the root filesystem, FaultMarkerDir) before the error reaches the
// caller, and a store whose marker is present refuses to open until an
// operator clears it. The page cache cannot be trusted after a failed fsync:
// the failed pages are clean in the cache but not on the device, so a restart
// that reads the WAL through the cache would accept writes that are not
// durable and acknowledge a later flush for them.

// newMarkedStore creates a store with a fault marker directory apart from the
// store's own directory, as a root-filesystem directory is.
func newMarkedStore(t *testing.T) (s *WALStore, path, markerDir string) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "store.bin")
	markerDir = t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	return s, path, markerDir
}

func markerPresent(t *testing.T, markerDir, path string) bool {
	t.Helper()
	_, err := os.Stat(FaultMarkerPath(markerDir, path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

func TestWALStoreFsyncFailurePersistsTheMarkerBeforeReporting(t *testing.T) {
	s, path, markerDir := newMarkedStore(t)
	var markerAtFailure atomic.Bool
	s.syncWALFile = func() error {
		// The marker must not exist before the failure it records.
		markerAtFailure.Store(markerPresent(t, markerDir, path))
		return syscall.EIO
	}
	if _, err := s.Write(0, makeBlock(4096, 0x51)); err != nil {
		t.Fatal(err)
	}
	// The first Sync returns the fsync error itself; later ones the sticky
	// ErrFsyncFailed (checked below).
	if _, err := s.Sync(); err == nil {
		t.Fatal("Sync succeeded with a failing fsync")
	}
	if markerAtFailure.Load() {
		t.Fatal("a fault marker existed before the fsync failed")
	}
	// The caller has the error, so the marker must already be on disk.
	if !markerPresent(t, markerDir, path) {
		t.Fatalf("Sync reported the fsync failure but no fault marker is at %s", FaultMarkerPath(markerDir, path))
	}
	// The marker is on the marker filesystem, not beside the store.
	if filepath.Dir(FaultMarkerPath(markerDir, path)) != filepath.Clean(markerDir) {
		t.Fatalf("fault marker %s is not in the marker directory %s", FaultMarkerPath(markerDir, path), markerDir)
	}
	// In-process the fault stays fenced: no later Sync completes.
	if _, err := s.Sync(); !errors.Is(err, ErrFsyncFailed) {
		t.Fatalf("Sync after the marker was written: %v; want ErrFsyncFailed", err)
	}
}

func TestWALStoreOpenRefusesWhileItsFaultMarkerIsPresent(t *testing.T) {
	s, path, markerDir := newMarkedStore(t)
	s.syncWALFile = func() error { return syscall.EIO }
	if _, err := s.Write(0, makeBlock(4096, 0x52)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("Sync succeeded with a failing fsync")
	}
	_ = s.Close()

	// A restart: the cached pages may still hold the failed write, so the
	// store refuses before it reads the WAL.
	if s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); !errors.Is(err, ErrFaultMarked) {
		if s2 != nil {
			_ = s2.Close()
		}
		t.Fatalf("open with a fault marker present: %v; want ErrFaultMarked", err)
	}
	// The refusal leaves the marker for the operator.
	if !markerPresent(t, markerDir, path) {
		t.Fatal("a refused open removed the fault marker")
	}
}

func TestWALStoreFaultMarkerWriteFailureStopsTheProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.bin")
	// The marker directory works (the dirty mark is written), but the fault
	// marker's own path is a directory, so the marker cannot be written.
	markerDir := t.TempDir()
	if err := os.Mkdir(FaultMarkerPath(markerDir, path), 0o700); err != nil {
		t.Fatal(err)
	}
	var stopped, fatal waits.Event
	oldFatal, oldExit := faultFatalAfter, faultFatalExit
	faultFatalAfter = 300 * time.Millisecond
	faultFatalExit = func(error) { fatal.Mark() }
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{
		WMode:          WModeStrict,
		FaultMarkerDir: markerDir,
		FailStop:       func(error) { stopped.Mark() },
	})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.syncWALFile = func() error { return syscall.EIO }
	if _, err := s.Write(0, makeBlock(4096, 0x53)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	syncDone := make(chan error, 1)
	go func() { _, err := s.Sync(); syncDone <- err }()
	// Without a durable marker a restart would serve the cached pages: the
	// process stops (FailStop, then the hard exit at the fatal deadline), and
	// the faulting caller is not released while it lives.
	if err := stopped.Wait(ctx, "FailStop is called: the fault marker cannot be written"); err != nil {
		t.Fatal(err)
	}
	if err := fatal.Wait(ctx, "the hard exit fires at the fatal deadline"); err != nil {
		t.Fatal(err)
	}
	if len(syncDone) != 0 {
		t.Fatal("the faulting Sync returned while the process lives, with no durable marker")
	}
	// Join the caller before the hooks are restored (a test release only).
	s.releaseFaultWaitersForTest()
	if serr, err := waits.Recv(ctx, "the faulting Sync after the test release", syncDone); err != nil || serr == nil {
		t.Fatalf("the Sync after the release: %v %v; want the fault", serr, err)
	}
	_ = s.Close()
	faultFatalAfter, faultFatalExit = oldFatal, oldExit
}

func TestClearFaultRemovesTheMarkerAndTheStoreOpensAgain(t *testing.T) {
	inBoot(t, bootA) // the fault is of boot A; the clear runs in boot B (C7 B)
	s, path, markerDir := newMarkedStore(t)
	if _, err := s.Write(0, makeBlock(4096, 0x54)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return syscall.EIO }
	if _, err := s.Write(1, makeBlock(4096, 0x55)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("Sync succeeded with a failing fsync")
	}
	_ = s.Close()

	inBoot(t, bootB) // a reboot, then the clear
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	if !markerHoldsTheClearedRecord(t, markerDir, path) {
		t.Fatal("ClearFault did not leave its cleared record in place of the marker")
	}
	s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("open after ClearFault: %v", err)
	}
	defer s2.Close()
	if _, err := s2.Recover(); err != nil {
		t.Fatalf("recover after ClearFault: %v", err)
	}
	// The write synced before the fault survives the clear.
	got, err := s2.Read(0)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(makeBlock(4096, 0x54)) {
		t.Fatal("ClearFault lost a write that was synced before the fault")
	}
	// A second clear with no marker is a no-op, not an error. The store is
	// closed first: a live holder would refuse the clear (ErrWALStoreLocked).
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || res.Cleared {
		t.Fatalf("ClearFault without a marker: cleared=%v err=%v", res.Cleared, err)
	}
}

// The root filesystem failing at the start's dirty mark (written before the
// replay sync) stops the process too: create and open fail, and FailStop runs.
func TestWALStoreDirtyMarkWriteFailureAtStartStopsTheProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.bin")
	// The marker directory passes the start check, but a directory sits at
	// the dirty mark's own name: the mark cannot be renamed into place. (An
	// unusable marker directory is refused earlier, by the start check.)
	markerDir := t.TempDir()
	if err := os.Mkdir(DirtyMarkPath(markerDir, path), 0o700); err != nil {
		t.Fatal(err)
	}
	var stopped atomic.Pointer[error]
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{
		WMode:          WModeStrict,
		FaultMarkerDir: markerDir,
		FailStop:       func(err error) { stopped.Store(&err) },
	})
	if err == nil {
		_ = s.Close()
		t.Fatal("the store started although its dirty mark could not be written")
	}
	if stopped.Load() == nil {
		t.Fatal("the dirty mark could not be written and FailStop was not called")
	}
}
