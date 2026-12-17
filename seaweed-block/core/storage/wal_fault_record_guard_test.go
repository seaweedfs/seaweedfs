package storage

// Guards for the fault-before-report order: ioFault is read only through
// stickyIOFault (so a status, heartbeat or metric cannot publish the fault
// before its marker), the marker write takes no store lock (so a caller
// waiting under one cannot deadlock it), and a marker write that hangs turns
// into a stop after a deadline instead of blocking callers forever.

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The only reader of ioFault is stickyIOFault; the only writers are the two
// latch sites (noteFsyncFailure, latchV3).
func TestIOFaultIsReadOnlyThroughStickyIOFault(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	use := regexp.MustCompile(`\.ioFault\.(\w+)\(`)
	counts := map[string]int{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range use.FindAllStringSubmatch(string(b), -1) {
			counts[m[1]]++
		}
	}
	if counts["Load"] != 1 || counts["CompareAndSwap"] != 2 || len(counts) != 2 {
		t.Fatalf("ioFault uses %v; want exactly one Load (stickyIOFault) and two CompareAndSwap (the latch sites)", counts)
	}
}

// The marker write completes while the store's locks are held by someone
// else: it takes none of them.
func TestTheFaultMarkerWriteTakesNoStoreLock(t *testing.T) {
	s, _, _ := newMarkedStore(t)
	s.mu.Lock()
	s.fileSyncMu.Lock()
	var unlockDesc func()
	if s.v3 != nil && s.v3.pub != nil {
		s.v3.pub.descMu.Lock()
		unlockDesc = s.v3.pub.descMu.Unlock
	}
	done := make(chan error, 1)
	go func() { done <- s.persistFaultMarker(syscall.EIO) }()
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	err, recvErr := waits.Recv(ctx, "the marker write while the store locks are held", done)
	if unlockDesc != nil {
		unlockDesc()
	}
	s.fileSyncMu.Unlock()
	s.mu.Unlock()
	if recvErr != nil {
		t.Fatalf("the marker write did not finish while the store's locks were held: %v", recvErr)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// A marker write that hangs past the deadline: FailStop is called (it only
// schedules the exit), the backstop is armed, and NO caller is released while
// the process lives: the faulting Sync stays blocked, so the fault is never
// reported without a durable marker. The test then releases the waiters with
// the test-only seam and joins every worker before it restores the hooks.
func TestAHungFaultMarkerWriteStopsTheProcessAndReleasesNoCaller(t *testing.T) {
	path, markerDir := filepath.Join(t.TempDir(), "store.bin"), t.TempDir()
	var stopped atomic.Bool
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir,
		FailStop: func(error) { stopped.Store(true) }})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	markerPath := FaultMarkerPath(markerDir, path)
	gate := waits.NewGate(t)
	var backstop waits.Event
	oldHook, oldDeadline, oldAfter, oldExit := writeDurableStepForTest, faultMarkerWriteDeadline, faultBackstopAfter, faultBackstopExit
	writeDurableStepForTest = func(p string, _ []byte, step string) {
		if p == markerPath && step == "file-synced" {
			gate.Arrive()
		}
	}
	faultMarkerWriteDeadline, faultBackstopAfter = 200*time.Millisecond, 300*time.Millisecond
	faultBackstopExit = func(error) { backstop.Mark() }

	if _, err := s.Write(0, makeBlock(4096, 0x63)); err != nil {
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return syscall.EIO }
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	syncDone := make(chan error, 1)
	go func() { _, err := s.Sync(); syncDone <- err }()
	if err := gate.Arrived(ctx, "the marker write starts and hangs"); err != nil {
		t.Fatal(err)
	}
	if err := backstop.Wait(ctx, "the backstop fires after FailStop"); err != nil {
		t.Fatal(err)
	}
	if !stopped.Load() {
		t.Fatal("a hung marker write past its deadline did not call FailStop")
	}
	if len(syncDone) != 0 {
		t.Fatal("the faulting Sync returned while the process lives, with no durable marker")
	}
	// Join everything before the hooks are restored: release the waiters,
	// let the hung marker write finish, and collect the Sync.
	s.releaseFaultWaitersForTest()
	gate.Release()
	if serr, err := waits.Recv(ctx, "the faulting Sync after the test release", syncDone); err != nil || serr == nil {
		t.Fatalf("the Sync after the release: %v %v; want the fault", serr, err)
	}
	if err := waits.Poll(ctx, "the hung marker write finishes", 10*time.Millisecond, func(context.Context) (bool, error) {
		return markerPresent(t, markerDir, path), nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	writeDurableStepForTest, faultMarkerWriteDeadline, faultBackstopAfter, faultBackstopExit = oldHook, oldDeadline, oldAfter, oldExit
}

// Library use (no FailStop configured): a marker that cannot be written
// releases the callers with the fault; that mode has no marker-before-report
// guarantee.
func TestWithoutFailStopAFailedMarkerReleasesTheCallers(t *testing.T) {
	path, markerDir := filepath.Join(t.TempDir(), "store.bin"), t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	if _, err := s.Write(0, makeBlock(4096, 0x66)); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(markerDir); err != nil { // the fault marker cannot be written
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return syscall.EIO }
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	syncDone := make(chan error, 1)
	go func() { _, err := s.Sync(); syncDone <- err }()
	if serr, err := waits.Recv(ctx, "the faulting Sync in library use", syncDone); err != nil || serr == nil {
		t.Fatalf("library use: %v %v; want the fault returned", serr, err)
	}
}
