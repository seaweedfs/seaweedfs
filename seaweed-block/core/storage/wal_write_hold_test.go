package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestWALWriteHoldMovingReclaimOutlastsOldAdmissionBudget(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancel()
		go func() {
			for i := 0; i < 4; i++ {
				time.Sleep(4 * time.Second)
				s.flusher.instr.extentWriteBytes.Add(4096)
			}
			time.Sleep(4 * time.Second)
			if err := s.flusher.flushOnce(); err != nil {
				panic(err)
			}
		}()
		start := time.Now()
		_, err := s.WriteContext(ctx, 16, blk(16))
		FinishWALWriteHold(ctx, err)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s.Read(16); err != nil || !bytes.Equal(got, blk(16)) {
			t.Fatalf("post-hold bytes: %v", err)
		}
		if time.Since(start) < 20*time.Second {
			t.Fatalf("did not hold for reclaim: %s", time.Since(start))
		}
	})
}

func TestWALWriteHoldStallIsTypedAndFreshPerCommand(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		for i := 0; i < 2; i++ {
			ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
			start := time.Now()
			_, err := s.WriteContext(ctx, 16, blk(16))
			FinishWALWriteHold(ctx, err)
			cancel()
			if !errors.Is(err, ErrWALReclaimStalled) {
				t.Fatalf("try%d: %v", i, err)
			}
			if got := time.Since(start); got < 5*time.Second || got > 5*time.Second+20*time.Millisecond {
				t.Fatalf("try%d window=%s", i, got)
			}
		}
	})
}

func TestWALWriteHoldCapWhileProgressMoves(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancel()
		stop, joined := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(joined)
			for i := 0; i < 30; i++ {
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
					s.flusher.instr.extentWriteBytes.Add(4096)
				}
			}
		}()
		before := s.NextLSN()
		start := time.Now()
		_, err := s.WriteContext(ctx, 16, blk(16))
		close(stop)
		<-joined
		FinishWALWriteHold(ctx, err)
		if !errors.Is(err, ErrWALHoldCap) {
			t.Fatalf("cap was not typed: %v", err)
		}
		if got := time.Since(start); got != 25*time.Second {
			t.Fatalf("cap at%s", got)
		}
		if s.NextLSN() != before {
			t.Fatal("cap appended")
		}
		if st := s.WALHoldStatus(); st.CapAnswers != 1 || st.LastReason != "wal_hold_cap" {
			t.Fatalf("cap status: %+v", st)
		}
	})
}

func TestWALWriteHoldDegradedBeforeFinalStallAndCancellationJoins(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 0, true)
		done := make(chan error, 1)
		go func() { _, err := s.WriteContext(ctx, 16, blk(16)); FinishWALWriteHold(ctx, err); done <- err }()
		time.Sleep(5*time.Second + 10*time.Millisecond)
		st := s.WALHoldStatus()
		if !st.Degraded || st.ActiveWaiters != 1 || st.StallAnswers != 0 {
			t.Fatalf("not degraded before final answer: %+v", st)
		}
		select {
		case err := <-done:
			t.Fatalf("final error before30s: %v", err)
		default:
		}
		s.flusher.instr.extentWriteBytes.Add(4096)
		if s.WALHoldStatus().Degraded {
			t.Fatal("successful extent progress did not clear diagnostic degradation")
		}
		cancel()
		synctest.Wait()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled hold: %v", err)
		}
		if s.WALHoldStatus().ActiveWaiters != 0 {
			t.Fatal("cancelled hold left active waiter")
		}
	})
}

func TestWALWriteHoldLatchedFaultWinsAtStallBoundary(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancel()
		fault := errors.New("injected physical persistence fault")
		go func() { time.Sleep(5*time.Second - time.Millisecond); s.latchV3(fault) }()
		_, err := s.WriteContext(ctx, 16, blk(16))
		FinishWALWriteHold(ctx, err)
		if !errors.Is(err, fault) || errors.Is(err, ErrWALReclaimStalled) {
			t.Fatalf("stall masked physical fault: %v", err)
		}
	})
}

func TestWALWriteHoldFinalWithoutDeviceTimerWaitsThirtySeconds(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 0, true)
		defer cancel()
		start := time.Now()
		_, err := s.WriteContext(ctx, 16, blk(16))
		FinishWALWriteHold(ctx, err)
		if !errors.Is(err, ErrWALReclaimStalled) || time.Since(start) != 30*time.Second {
			t.Fatalf("final window %s: %v", time.Since(start), err)
		}
	})
}

// A held writer whose reclaim window ends just after a flush cycle freed WAL
// space is admitted, not answered wal_reclaim_stalled. The cycle writes its
// extents (progress), its extent fsync is slow (5 s), and it persists the
// checkpoint 1 ms before the writer's window ends; the cycle records its
// reclaimed bytes 10 ms later. On its next poll the writer sees no newer
// progress, but the space it waits for is already free.
func TestWALWriteHoldIsAdmittedWhenReclaimFreedSpaceBeforeTheWindowEnds(t *testing.T) {
	s := admissionPressureV3(t, 15)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancel()
		var freedBeforeCount bool
		s.flusher.afterExtentSyncForTest = func() { time.Sleep(5 * time.Second) }
		s.flusher.afterCheckpointPublishForTest = func() {
			freedBeforeCount = s.admission.walUsed() < s.admission.hardMark
			time.Sleep(10 * time.Millisecond)
		}
		flushed := make(chan error, 1)
		go func() {
			// Off the writer's 2 ms poll grid: the extent write lands at
			// 1.001 s and the writer sees it at 1.002 s, so its window ends at
			// 6.002 s; the checkpoint lands at 6.001 s.
			time.Sleep(time.Second + time.Millisecond)
			flushed <- s.flusher.flushOnce()
		}()
		_, err := s.WriteContext(ctx, 16, blk(16))
		FinishWALWriteHold(ctx, err)
		if ferr := <-flushed; ferr != nil {
			t.Fatal(ferr)
		}
		if !freedBeforeCount {
			t.Fatal("the interleaving did not happen: the checkpoint did not take the WAL below the hard mark before the cycle counted its reclaim")
		}
		if err != nil {
			t.Fatalf("the writer was refused after the WAL space it waited for was freed: %v", err)
		}
		if got, err := s.Read(16); err != nil || !bytes.Equal(got, blk(16)) {
			t.Fatalf("post-hold bytes: %v", err)
		}
	})
}

// The FIFO wait, for real: a writer queued behind the head of the FIFO waits
// in waitForTicket, and at its stall boundary its fresh sample (a.walUsed)
// waits for the store lock. A fault latched, or the command cap reached,
// while it waits is its answer once the lock is released, never
// wal_reclaim_stalled. Every step is witnessed, not timed: the head is seen
// holding the hard mark before the writer queues, and the writer's boundary
// sample is seen starting (the test hook parks it until the test holds the
// lock) before the fault or the cap is injected. Real time (a goroutine
// blocked on a mutex does not let a synctest clock advance): about 5.5 s for
// the fault, 6.5 s for the cap.
func TestWALWriteHoldFIFOWaiterAnswersAFaultOrCapThatLandsWhileItsSampleWaits(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time stall boundary")
	}
	fault := errors.New("injected physical persistence fault")
	for _, c := range []struct {
		name     string
		maxHold  time.Duration // the queued writer's command cap
		latch    bool
		progress bool  // reclaim progress (extent bytes) while the sample waits
		want     error // nil: no answer, the window was renewed
		reason   string
	}{
		{"a fault latches", 25 * time.Second, true, false, fault, ""},
		{"the command cap ends", 6 * time.Second, false, false, ErrWALHoldCap, "wal_hold_cap"},
		{"reclaim progresses", 25 * time.Second, false, true, nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The store and its directory are this test's own: closed and
			// removed only once both writers have ended; a writer that does
			// not end fails the test and leaves them, never closing a store
			// in use.
			dir, err := os.MkdirTemp("", "fifo-hold-")
			if err != nil {
				t.Fatal(err)
			}
			s, err := createMappedWALStoreV3ForTest(filepath.Join(dir, "volume"), 32, 4096, 64*1024, WModeStrict, 4)
			if err != nil {
				t.Fatal(err)
			}
			s.DisableAutoFlushForRecoveryTest()
			for i := 0; i < 15; i++ {
				if _, err := s.Write(uint32(i), blk(byte(i+1))); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			sampling, proceed := make(chan struct{}, 1), make(chan struct{})
			var letGo sync.Once
			release := func() { letGo.Do(func() { close(proceed) }) }
			s.admission.beforeFIFOBoundarySampleForTest = func() {
				select {
				case sampling <- struct{}{}:
				default:
				}
				<-proceed
			}
			headCtx, stopHead := WithWALWriteHold(context.Background(), s, time.Now(), 0, true)
			var ctx context.Context
			cancel := func() {}
			headDone, queued := make(chan error, 1), make(chan error, 1)
			queuedStarted, locked := false, false
			t.Cleanup(func() {
				release()
				if locked {
					s.mu.Unlock()
				}
				cancel()
				stopHead()
				writers := []chan error{headDone}
				if queuedStarted {
					writers = append(writers, queued)
				}
				joinWritersOrPanic(writers, 30*time.Second)
				_ = s.Close()
				_ = os.RemoveAll(dir)
			})
			// The head of the FIFO: a final-protocol hold (30 s window), so it
			// keeps the head while the queued writer reaches its boundary.
			go func() {
				_, err := s.WriteContext(headCtx, 16, blk(16))
				FinishWALWriteHold(headCtx, err)
				headDone <- err
			}()
			for end := time.Now().Add(5 * time.Second); !s.admission.hardBlocked.Load(); time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("the head never held the hard mark")
				}
			}
			ctx, cancel = WithWALWriteHold(context.Background(), s, time.Now(), c.maxHold, false)
			arrival := time.Now()
			queuedStarted = true
			go func() {
				_, err := s.WriteContext(ctx, 17, blk(17))
				FinishWALWriteHold(ctx, err)
				queued <- err
			}()
			select {
			case <-sampling: // the queued writer's boundary sample has started, parked in the hook
			case <-time.After(walReclaimWindow + 10*time.Second):
				t.Fatal("the queued writer never took its boundary sample in waitForTicket")
			}
			s.mu.Lock() // the sample, let go below, waits for it
			locked = true
			release()
			switch {
			case c.latch:
				time.Sleep(50 * time.Millisecond) // the sample is waiting for the lock
				s.latchV3(fault)
			case c.progress:
				time.Sleep(50 * time.Millisecond)
				s.flusher.instr.extentWriteBytes.Add(4096)
			default:
				time.Sleep(time.Until(arrival.Add(c.maxHold + 200*time.Millisecond)))
			}
			s.mu.Unlock()
			locked = false
			if c.want == nil {
				// Progress renewed the window: the writer keeps waiting (the
				// cleanup cancels and joins it).
				select {
				case got := <-queued:
					queued <- got
					t.Fatalf("the queued writer answered %v after reclaim progress; want it to keep waiting", got)
				case <-time.After(time.Second):
				}
				return
			}
			var got error
			select {
			case got = <-queued:
			case <-time.After(30 * time.Second):
				t.Fatal("the queued writer did not answer")
			}
			queued <- got // for the cleanup's join
			if !errors.Is(got, c.want) || errors.Is(got, ErrWALReclaimStalled) {
				t.Fatalf("the queued writer answered %v; want %v", got, c.want)
			}
			if st := s.WALHoldStatus(); c.reason != "" && st.LastReason != c.reason {
				t.Fatalf("recorded reason %q; want %q", st.LastReason, c.reason)
			}
		})
	}
}

// joinWritersOrPanic waits for every writer's result. A writer that does not
// end within timeout panics: it stops the test binary, so no later cleanup
// closes a store in use and no later test runs beside a live writer
// (t.Fatal would stop only the current test).
func joinWritersOrPanic(writers []chan error, timeout time.Duration) {
	for _, ch := range writers {
		select {
		case <-ch:
		case <-time.After(timeout):
			panic("a writer did not end: the test binary stops before any later cleanup or test")
		}
	}
}

// The join's failure is a panic, not a test failure that lets the binary go on.
func TestJoinWritersOrPanicPanicsOnAWriterThatDoesNotEnd(t *testing.T) {
	ended := make(chan error, 1)
	ended <- nil
	joinWritersOrPanic([]chan error{ended}, time.Second)
	defer func() {
		if recover() == nil {
			t.Fatal("a writer that does not end did not panic")
		}
	}()
	joinWritersOrPanic([]chan error{make(chan error)}, 10*time.Millisecond)
}

// At the stall boundary the hold takes a fresh sample of the WAL before it
// answers wal_reclaim_stalled. That sample waits for the store lock; a fault
// latched or the command cap reached meanwhile answers first: never
// wal_reclaim_stalled over it, and the cap's reason is not overwritten. The
// contextual sample returns it itself (its budget check); a raw sample (the
// shape the FIFO wait uses) reports no error, so the hold re-checks after any
// sample. These drive check directly; the FIFO wait itself is
// TestWALWriteHoldFIFOWaiterAnswersAFaultOrCapThatLandsWhileItsSampleWaits.
func TestWALWriteHoldAnswersTheFreshSamplesFaultOrCapNotAStall(t *testing.T) {
	fault := errors.New("injected physical persistence fault")
	for _, c := range []struct {
		name   string
		during func(s *WALStore) // while the fresh sample waits for the store lock
		raw    bool              // a raw sample (a.walUsed, no error) instead of the contextual one
		want   error
		reason string // the hold's recorded answer, "" for a fault
	}{
		{"a fault latches", func(s *WALStore) { s.latchV3(fault) }, false, fault, ""},
		{"the command cap ends", func(*WALStore) { time.Sleep(25 * time.Second) }, false, ErrWALHoldCap, "wal_hold_cap"},
		{"reclaim progresses (renewed, not stalled)", func(s *WALStore) { s.flusher.instr.extentWriteBytes.Add(4096) }, false, nil, ""},
		{"a fault latches before a raw sample", func(s *WALStore) { s.latchV3(fault) }, true, fault, ""},
		{"the command cap ends before a raw sample", func(*WALStore) { time.Sleep(25 * time.Second) }, true, ErrWALHoldCap, "wal_hold_cap"},
		{"reclaim progresses before a raw sample (renewed, not stalled)", func(s *WALStore) { s.flusher.instr.extentWriteBytes.Add(4096) }, true, nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := admissionPressureV3(t, 15)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
				defer cancel()
				h := holdFor(ctx, s)
				h.start()
				time.Sleep(walReclaimWindow + time.Millisecond) // no progress: the stall boundary
				sample := s.writePressureSample(ctx, time.Time{})
				if c.raw {
					sample = func() (float64, error) { return s.admission.walUsed(), nil }
				}
				sampled := false
				err := h.check(s.admission.belowHard(func() (float64, error) {
					sampled = true
					c.during(s)
					return sample()
				}))
				FinishWALWriteHold(ctx, err)
				if !sampled {
					t.Fatal("the stall boundary took no fresh sample")
				}
				if !errors.Is(err, c.want) || errors.Is(err, ErrWALReclaimStalled) {
					t.Fatalf("answer %v; want %v", err, c.want)
				}
				if st := s.WALHoldStatus(); c.reason != "" && st.LastReason != c.reason {
					t.Fatalf("recorded reason %q; want %q", st.LastReason, c.reason)
				}
			})
		})
	}
}
