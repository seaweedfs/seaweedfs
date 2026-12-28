package storage

import (
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
)

// extentFault fails the flusher's extent writes with err while it is set.
type extentFault struct{ err error }

func (f *extentFault) OnExtentWrite(uint32, []byte) error {
	if f.err == nil {
		return nil
	}
	return &os.PathError{Op: "write", Path: "v1.bin", Err: f.err}
}
func (*extentFault) VerifyExtent(uint32, []byte) error    { return nil }
func (*extentFault) BeforeCheckpointAdvance(uint64) error { return nil }

// A flush that fails is tried again: the state says why, keeps the time of the
// first failure, and clears by itself. The guest's writes are still taken.
func TestLocalWritesTellsAFullDiskFromAnotherRetriedError(t *testing.T) {
	for _, tc := range []struct {
		err   error
		state string
	}{
		{syscall.ENOSPC, "disk_full"},
		{syscall.EDQUOT, "disk_full"},
		{syscall.EIO, "retrying"},
	} {
		t.Run(tc.state+"/"+tc.err.Error(), func(t *testing.T) {
			s, _ := newStoreV3(t, WModeLagged)
			defer s.Close()
			fault := &extentFault{err: tc.err}
			s.metadata = fault
			if st := s.LocalWrites(); st != (LocalWriteStatus{State: "ok"}) {
				t.Fatalf("before any failure: %+v", st)
			}
			if err := s.flusher.cycle(); err != nil { // the loop's first cycle finds nothing
				t.Fatal(err)
			}
			writeSynced(t, s, 1, 1)
			if err := s.flusher.cycle(); !errors.Is(err, tc.err) {
				t.Fatalf("cycle: %v, want %v", err, tc.err)
			}
			first := s.LocalWrites()
			if first.State != tc.state || first.Since.IsZero() || !strings.Contains(first.Cause, tc.err.Error()) {
				t.Fatalf("after a failed flush: %+v, want %s with its time and cause", first, tc.state)
			}
			writeSynced(t, s, 2, 2) // still admitted
			if err := s.flusher.cycle(); err == nil {
				t.Fatal("the second cycle did not fail")
			}
			if st := s.LocalWrites(); st.State != tc.state || !st.Since.Equal(first.Since) {
				t.Fatalf("after a second failed flush: %+v, want since %s", st, first.Since)
			}
			fault.err = nil
			if err := s.flusher.cycle(); err != nil {
				t.Fatal(err)
			}
			if st := s.LocalWrites(); st != (LocalWriteStatus{State: "ok"}) {
				t.Fatalf("after a flush that worked: %+v", st)
			}
		})
	}
}

// A write of the local log that fails for want of space is final for the open
// store, and stays the state whatever a later flush does.
func TestLocalWritesFailedIsFinal(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.ENOSPC, syscall.EIO} {
		s, _ := newStoreV3(t, WModeLagged)
		defer s.Close()
		writeSynced(t, s, 1, 1)
		writeAt := s.v3.w.writeAt
		s.v3.w.writeAt = func([]byte, int64) (int, error) { return 0, errno }
		if _, err := s.Write(2, blk(2)); !errors.Is(err, errno) {
			t.Fatalf("append: %v, want %v", err, errno)
		}
		s.v3.w.writeAt = writeAt // there is space again
		_ = s.flusher.cycle()
		if st := s.LocalWrites(); st.State != "failed" || !strings.Contains(st.Cause, errno.Error()) {
			t.Fatalf("after a failed append (%v): %+v, want failed with the cause", errno, st)
		}
		if _, err := s.Write(2, blk(2)); err == nil {
			t.Fatal("a write was taken after a failed append")
		}
	}
}

// Only a flush that wrote its blocks to the end, or found none left to write,
// ends the state. A deferred checkpoint and a cycle that is held off prove
// nothing about the disk.
func TestLocalWritesKeepsAFailureUntilBlocksAreWritten(t *testing.T) {
	setup := func(t *testing.T) (*WALStore, LocalWriteStatus) {
		s, _ := newStoreV3(t, WModeLagged)
		t.Cleanup(func() { s.Close() })
		fault := &extentFault{}
		s.metadata = fault
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, 1, 1)
		fault.err = syscall.ENOSPC
		if err := s.flusher.cycle(); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("cycle: %v, want ENOSPC", err)
		}
		fault.err = nil
		full := s.LocalWrites()
		if full.State != "disk_full" {
			t.Fatalf("after a full disk: %+v", full)
		}
		return s, full
	}
	want := func(t *testing.T, s *WALStore, when string, want LocalWriteStatus) {
		t.Helper()
		if st := s.LocalWrites(); st != want {
			t.Fatalf("%s: %+v, want %+v", when, st, want)
		}
	}
	ok := LocalWriteStatus{State: "ok"}
	deferred := func(uint64) (func(*descriptorV3) error, error) { return nil, mapCoverageRefusal("test") }
	t.Run("a deferred checkpoint", func(t *testing.T) {
		s, full := setup(t)
		s.v3.mapCandidate = deferred
		if err := s.flusher.cycle(); !errors.Is(err, ErrMapCoverageStale) {
			t.Fatalf("cycle: %v, want a deferred checkpoint", err)
		}
		want(t, s, "after a deferred checkpoint", full)
		s.v3.mapCandidate = nil
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		want(t, s, "after the flush ended", ok)
	})
	t.Run("a cycle held off", func(t *testing.T) {
		s, full := setup(t)
		s.drainHeld.Store(true)
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		want(t, s, "after a cycle that did nothing", full)
		s.drainHeld.Store(false)
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		want(t, s, "after the flush ended", ok)
	})
	t.Run("the blocks were written by another flush", func(t *testing.T) {
		s, _ := setup(t)
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		want(t, s, "with nothing left to write", ok)
	})
	t.Run("a deferred checkpoint alone", func(t *testing.T) {
		s, _ := newStoreV3(t, WModeLagged)
		defer s.Close()
		s.v3.mapCandidate = deferred
		if err := s.flusher.cycle(); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, 1, 1)
		if err := s.flusher.cycle(); !errors.Is(err, ErrMapCoverageStale) {
			t.Fatalf("cycle: %v, want a deferred checkpoint", err)
		}
		want(t, s, "without a write error", ok)
	})
}
