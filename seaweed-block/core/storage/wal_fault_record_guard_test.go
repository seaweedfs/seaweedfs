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

// A marker write that hangs past its deadline: the hard exit, armed at the
// first latch BEFORE FailStop, fires at the fatal deadline even though the
// FailStop callback itself blocks past it (nothing in or after the callback
// extends the budget), and NO caller is released while the process lives.
// The test then releases the waiters with the test-only seam and joins every
// worker before it restores the hooks.
func TestAHungFaultMarkerWriteHitsTheFatalDeadlineAndReleasesNoCaller(t *testing.T) {
	path, markerDir := filepath.Join(t.TempDir(), "store.bin"), t.TempDir()
	var stopped waits.Event
	unblockStop := make(chan struct{})
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir,
		FailStop: func(error) { stopped.Mark(); <-unblockStop }}) // a FailStop that does not return in time
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	markerPath := FaultMarkerPath(markerDir, path)
	gate := waits.NewGate(t)
	var fatal waits.Event
	oldHook, oldDeadline, oldFatal, oldExit := writeDurableStepForTest, faultMarkerWriteDeadline, faultFatalAfter, faultFatalExit
	writeDurableStepForTest = func(p string, _ []byte, step string) {
		if p == markerPath && step == "file-synced" {
			gate.Arrive()
		}
	}
	faultMarkerWriteDeadline, faultFatalAfter = 200*time.Millisecond, 400*time.Millisecond
	faultFatalExit = func(error) { fatal.Mark() }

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
	if err := stopped.Wait(ctx, "FailStop is called after the marker deadline"); err != nil {
		t.Fatal(err)
	}
	if err := fatal.Wait(ctx, "the hard exit fires at the fatal deadline while FailStop still blocks"); err != nil {
		t.Fatal(err)
	}
	if len(syncDone) != 0 {
		t.Fatal("the faulting Sync returned while the process lives, with no durable marker")
	}
	// Join everything before the hooks are restored.
	close(unblockStop)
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
	writeDurableStepForTest, faultMarkerWriteDeadline, faultFatalAfter, faultFatalExit = oldHook, oldDeadline, oldFatal, oldExit
}

// A marker that becomes durable in time stops the armed fatal timer: no hard
// exit follows a recorded fault.
func TestADurableMarkerCancelsTheFatalDeadline(t *testing.T) {
	path, markerDir := filepath.Join(t.TempDir(), "store.bin"), t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir,
		FailStop: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	var fatal atomic.Bool
	oldFatal, oldExit := faultFatalAfter, faultFatalExit
	faultFatalAfter = 200 * time.Millisecond
	faultFatalExit = func(error) { fatal.Store(true) }
	t.Cleanup(func() { faultFatalAfter, faultFatalExit = oldFatal, oldExit })
	if _, err := s.Write(0, makeBlock(4096, 0x67)); err != nil {
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return syscall.EIO }
	if _, err := s.Sync(); err == nil {
		t.Fatal("the faulting Sync succeeded")
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Absent(ctx, "a hard exit after a durable marker", 500*time.Millisecond, fatal.Load); err != nil {
		t.Fatal(err)
	}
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
