package storage

import (
	"bytes"
	"context"
	"errors"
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

// At the stall boundary the hold takes a fresh sample of the WAL before it
// answers wal_reclaim_stalled. That sample waits for the store lock; a fault
// latched or the command cap reached meanwhile answers first: never
// wal_reclaim_stalled over it, and the cap's reason is not overwritten. The
// contextual sample returns it itself (its budget check); the FIFO wait's raw
// sample reports no error, so the hold re-checks after any sample.
func TestWALWriteHoldAnswersTheFreshSamplesFaultOrCapNotAStall(t *testing.T) {
	fault := errors.New("injected physical persistence fault")
	for _, c := range []struct {
		name   string
		during func(s *WALStore) // while the fresh sample waits for the store lock
		raw    bool              // the FIFO wait's sample (a.walUsed, no error) instead of the contextual one
		want   error
		reason string // the hold's recorded answer, "" for a fault
	}{
		{"a fault latches", func(s *WALStore) { s.latchV3(fault) }, false, fault, ""},
		{"the command cap ends", func(*WALStore) { time.Sleep(25 * time.Second) }, false, ErrWALHoldCap, "wal_hold_cap"},
		{"a fault latches during the FIFO sample", func(s *WALStore) { s.latchV3(fault) }, true, fault, ""},
		{"the command cap ends during the FIFO sample", func(*WALStore) { time.Sleep(25 * time.Second) }, true, ErrWALHoldCap, "wal_hold_cap"},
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
