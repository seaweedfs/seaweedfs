package storage

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Every growth of a cut's side file passes the reserve check: the free
// space after this extent must stay at or above the reserve. A save that
// would take the disk below it aborts the cut (cause local_room), never the
// guest write, and the cut leaves no side file; a growth that keeps the
// reserve spills and the cut commits. The cap read at the cut's start is no
// ceiling here (a named volume has none): the probe at each growth is what
// holds the line.
func TestCOWSpillReserve_EveryGrowthKeepsTheReserve(t *testing.T) {
	for _, c := range []struct {
		name  string
		free  func(chunk int64) int64
		abort bool
	}{
		{"keeps the reserve", func(chunk int64) int64 { return cowSpillFreeReserve + chunk }, false},
		{"would take the reserve", func(chunk int64) int64 { return cowSpillFreeReserve + chunk - 1 }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, l, _, gate := cowFixture(t)
			cutDone, cutErr := cowStartCut(t, l, gate)
			w := l.cowActive.Load()
			w.mu.Lock()
			w.memory = cutCOWMemoryLimit // the in-memory budget is used: saves go to disk
			w.spillLimit = 1 << 40       // no ceiling from the start read
			chunk := w.chunkBytes
			w.mu.Unlock()
			free := c.free(chunk)
			l.cfg.COWSpillFree = func() (int64, error) { return free, nil }
			writeDone := make(chan error, 1)
			go func() { _, err := s.Write(5, makeBlock(ctBlockSize, 0xd5)); writeDone <- err }()
			select {
			case err := <-writeDone:
				if err != nil {
					t.Fatal("guest write refused:", err)
				}
			case <-time.After(ctLocalBound):
				t.Fatal("guest write did not complete")
			}
			w.mu.Lock()
			term, side := w.terminal, w.side != nil
			w.mu.Unlock()
			if term != c.abort || side == c.abort {
				t.Fatalf("free %d, extent %d, reserve %d: window terminal %v, side file %v; want terminal %v", free, chunk, int64(cowSpillFreeReserve), term, side, c.abort)
			}
			gate.unblock()
			cowWaitSignal(t, cutDone, "cut")
			err := <-cutErr
			st := l.Stats()
			if !c.abort {
				if err != nil || len(st.CutsAborted) != 0 {
					t.Fatalf("cut: %v, aborts %v; want it committed", err, st.CutsAborted)
				}
				return
			}
			if !errors.Is(err, errCutCOWAborted) {
				t.Fatalf("cut: %v; want the copy window's abort", err)
			}
			if st.CutsAborted["local_room"] != 1 || st.CutsAbortedByClass["save_budget"] != 1 {
				t.Fatalf("aborts %v by class %v; want one local_room (class save_budget)", st.CutsAborted, st.CutsAbortedByClass)
			}
			if st.LastCutFailure == nil || st.LastCutFailure.Code != "local_room" {
				t.Fatalf("last cut failure %+v; want code local_room", st.LastCutFailure)
			}
			files, err := filepath.Glob(s.path + ".cut-cow-*")
			if err != nil || len(files) != 0 {
				t.Fatalf("side files after the reserve abort: %v %v", files, err)
			}
		})
	}
}

// One growth of a cut's side file at a time: the reserve check and its
// extent's write are one step, so the overshoot is at most one extent per
// cut. Four guest writes save four pending chunks at once, with one spill
// already held and the cut's upload held; the free space is R + one extent
// until the first growth's write is done, R after it. Exactly one growth
// is admitted, no second check runs while it is in flight, the next saver
// aborts the cut (local_room), and the side file is gone when the cut ends.
func TestCOWSpillReserve_OneGrowthAtATimePerCut(t *testing.T) {
	s, l, _, gate := cowFixture(t)
	// Chunks 1-5 rewritten, chunk 0 last (the hottest: the held copier takes
	// it first), all flushed and dirty: the window's candidates, as the
	// fixture's chunks 0 and 1 are.
	for _, lba := range []uint32{5, 9, 13, 17, 21, 1} {
		if _, err := s.Write(lba, makeBlock(ctBlockSize, byte(lba))); err != nil {
			t.Fatal(err)
		}
	}
	gate.mu.Lock()
	gate.armed = false
	gate.mu.Unlock()
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	gate.mu.Lock()
	gate.armed = true
	gate.mu.Unlock()
	cutDone, cutErr := cowStartCut(t, l, gate) // the upload is held at chunk 0
	w := l.cowActive.Load()
	w.mu.Lock()
	w.memory = cutCOWMemoryLimit
	w.spillLimit = 1 << 40
	chunk := w.chunkBytes
	w.mu.Unlock()
	l.cfg.COWSpillFree = func() (int64, error) { return 10 << 30, nil }
	if _, err := s.Write(5, makeBlock(ctBlockSize, 0xd5)); err != nil { // the spill already held
		t.Fatal(err)
	}

	var calls atomic.Int32
	var firstDone atomic.Bool
	inFirst, releaseFirst := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	t.Cleanup(release)
	l.cfg.COWSpillFree = func() (int64, error) {
		n := calls.Add(1)
		if n == 1 {
			close(inFirst)
			<-releaseFirst
			defer firstDone.Store(true)
			return cowSpillFreeReserve + chunk, nil
		}
		if !firstDone.Load() {
			return cowSpillFreeReserve + chunk, nil // sampled before the first extent landed
		}
		return cowSpillFreeReserve, nil
	}
	var writers sync.WaitGroup
	errs := make(chan error, 4)
	for _, lba := range []uint32{9, 13, 17, 21} {
		writers.Add(1)
		go func() { defer writers.Done(); _, err := s.Write(lba, makeBlock(ctBlockSize, 0xe0)); errs <- err }()
	}
	allDone := make(chan struct{})
	go func() { writers.Wait(); close(allDone) }()
	t.Cleanup(func() { release(); gate.unblock(); cowWaitSignal(t, allDone, "writers cleanup") })
	cowWaitSignal(t, inFirst, "first growth's check")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Absent(ctx, "a second reserve check while the first growth is in flight", 300*time.Millisecond, func() bool { return calls.Load() > 1 }); err != nil {
		t.Fatal(err)
	}
	release()
	cowWaitSignal(t, allDone, "the four guest writes")
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal("guest write refused:", err)
		}
	}
	w.mu.Lock()
	spilled := 0
	for _, e := range w.entries {
		if e.spilled {
			spilled++
		}
	}
	w.mu.Unlock()
	if spilled != 2 {
		t.Fatalf("%d chunks in the side file; want 2 (the held spill and exactly one growth)", spilled)
	}
	gate.unblock()
	cowWaitSignal(t, cutDone, "cut")
	if err := <-cutErr; !errors.Is(err, errCutCOWAborted) {
		t.Fatalf("cut: %v; want the copy window's abort", err)
	}
	if st := l.Stats(); st.CutsAborted["local_room"] != 1 {
		t.Fatalf("aborts %v; want one local_room", st.CutsAborted)
	}
	files, err := filepath.Glob(s.path + ".cut-cow-*")
	if err != nil || len(files) != 0 {
		t.Fatalf("side files after the cut ended: %v %v", files, err)
	}
}
