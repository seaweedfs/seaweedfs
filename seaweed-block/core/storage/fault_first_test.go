package storage

import (
	"bytes"
	"errors"
	"io"
	"log"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The first fault that stops the store is told to its owner before anybody else
// can learn of it: the call that met it has not returned, the store does not say
// that it stopped, and no line names it. A second fault waits for the same.
func TestTheStoresFaultIsToldToItsOwnerFirst(t *testing.T) {
	injected := errors.New("injected fault of the disk")
	logWrite := func(n int, err error) func(*WALStore) {
		return func(s *WALStore) {
			s.v3.w.mu.Lock()
			defer s.v3.w.mu.Unlock()
			s.v3.w.writeAt = func([]byte, int64) (int, error) { return n, err }
		}
	}
	write := func(s *WALStore) error { _, err := s.Write(2, blk(2)); return err }
	flush := func(s *WALStore) error { return s.flusher.flushOnce() }
	for _, c := range []struct {
		name  string
		spoil func(*WALStore)
		meet  func(*WALStore) error
	}{
		{"a sync of the store", func(s *WALStore) { s.WrapSyncForTest(func(func() error) error { return injected }) },
			func(s *WALStore) error {
				if err := write(s); err != nil {
					return err
				}
				_, err := s.Sync()
				return err
			}},
		{"a write of the log", logWrite(0, injected), write},
		{"a write of the log, no room", logWrite(0, syscall.ENOSPC), write},
		{"a short write of the log", logWrite(512, io.ErrShortWrite), write},
		{"a sync of the map", func(s *WALStore) { s.v3.ownedMap.syncFile = func() error { return injected } }, flush},
		{"a sync of the map's directory", func(s *WALStore) { s.v3.ownedMap.syncDirectory = func() error { return injected } }, flush},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := newMappedCheckpointStoreV3(t)
			writeSynced(t, s, 1, 1)
			var lines bytes.Buffer
			old := log.Writer()
			log.SetOutput(&lines)
			t.Cleanup(func() { log.SetOutput(old) })
			var told atomic.Int64
			var returned atomic.Bool
			second := make(chan struct{})
			s.onFault = func(err error) {
				if told.Add(1) > 1 {
					return
				}
				if err == nil {
					t.Error("the owner is told of a fault without its error")
				}
				if s.Stopped() != nil {
					t.Error("the store says that it stopped before its owner is done")
				}
				if returned.Load() {
					t.Error("the call that met the fault returned before the owner is done")
				}
				if lines.Len() != 0 {
					t.Errorf("a line before the owner is done: %s", lines.String())
				}
				go func() { s.latchV3(errors.New("a second fault")); close(second) }()
				passed := func() bool {
					select {
					case <-second:
						return true
					default:
						return false
					}
				}
				if err := waits.Absent(t.Context(), "a second fault passes while the owner is at the first", 50*time.Millisecond, passed); err != nil {
					t.Error(err)
				}
			}
			c.spoil(s)
			err := c.meet(s)
			returned.Store(true)
			if err == nil {
				t.Fatal("setup: the fault was not met")
			}
			if n := told.Load(); n != 1 {
				t.Fatalf("the owner was told %d times; want once", n)
			}
			ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
			defer cancel()
			if err := waits.Closed(ctx, "the second fault ends", second); err != nil {
				t.Fatal(err)
			}
			if s.Stopped() == nil {
				t.Fatal("the store does not say that it stopped")
			}
		})
	}
}

// What the store tries again loses nothing: its owner is not told.
func TestWhatTheStoreTriesAgainIsNoFault(t *testing.T) {
	for _, err := range []error{syscall.ENOSPC, syscall.EDQUOT} {
		s, _ := newMappedCheckpointStoreV3(t)
		writeSynced(t, s, 1, 1)
		s.onFault = func(err error) { t.Errorf("told of %v", err) }
		s.testExtentWrite = func([]byte, int64) (int, error) { return 0, err }
		if s.flusher.flushOnce() == nil {
			t.Fatal("setup: the write to the block's place did not fail")
		}
		s.testExtentWrite = nil
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatalf("with room again: %v", err)
		}
	}
}
