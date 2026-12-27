package storage

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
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

// A checkpoint deferred for a stale map is no write error.
func TestLocalWritesIgnoresADeferredCheckpoint(t *testing.T) {
	var i flusherInstrumentation
	now := time.Unix(100, 0)
	i.recordLocalWrites(fmt.Errorf("flush: %w", syscall.ENOSPC), now)
	i.recordLocalWrites(mapCoverageRefusal("recovery_lifetime_changed"), now)
	if st := i.localWrites.Load(); st != nil {
		t.Fatalf("a deferred checkpoint left %+v", *st)
	}
}
