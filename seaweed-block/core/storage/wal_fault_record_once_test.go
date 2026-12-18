package storage

// One fault, one recording: only the latch's CAS winner records the fault
// (one marker write, one deadline); a second latch of the same fault (the
// descriptor publisher re-latches a slot fsync failure) waits on that
// attempt instead of starting another.

import (
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestOneFaultIsRecordedOnceAcrossReLatches(t *testing.T) {
	s, path, markerDir := newMarkedStore(t)
	if s.v3 == nil {
		t.Skip("needs a v3 store")
	}
	var calls atomic.Int32
	old := recordFaultForTest
	recordFaultForTest = func() { calls.Add(1) }
	t.Cleanup(func() { recordFaultForTest = old })

	// A slot fsync failure inside a descriptor publication: the leaf latches
	// it, and the publisher latches the uncertain publication again.
	s.v3.pub.io.fsync = func() error { return syscall.EIO }
	if _, err := s.Write(0, makeBlock(4096, 0x65)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("a publication with a failing slot fsync succeeded")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("the fault was recorded %d times; want once (only the CAS winner records)", got)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("no fault marker after the fault")
	}
	if err := s.stickyIOFault(); !errors.Is(err, ErrDescriptorPublishUncertain) && err == nil {
		t.Fatalf("the latched fault: %v", err)
	}
}
