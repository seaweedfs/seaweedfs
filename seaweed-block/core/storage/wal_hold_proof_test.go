package storage

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Exercise the real v3 append path twice with one command, rather than the
// legacy wrapper: time outside admission and prior batches consume its cap.
func TestWALHoldRealWALAgedBatchKeepsCapAndEarlierDeadline(t *testing.T) {
	for _, earlier := range []bool{false, true} {
		t.Run(map[bool]string{false: "arrival_cap", true: "earlier_caller"}[earlier], func(t *testing.T) {
			s := admissionPressureV3(t, 14)
			synctest.Test(t, func(t *testing.T) {
				arrival := time.Now()
				parent, stopParent := context.WithCancel(context.Background())
				if earlier {
					stopParent()
					parent, stopParent = context.WithDeadline(context.Background(), arrival.Add(23*time.Second))
				}
				defer stopParent()
				ctx, cancel := WithWALWriteHold(parent, s, arrival, 25*time.Second, false)
				defer cancel()
				first, err := s.WriteContext(ctx, 16, blk(16))
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(21 * time.Second)
				stop, joined := make(chan struct{}), make(chan struct{})
				go func() {
					defer close(joined)
					// This producer ends independently of the write, even if a cap regresses.
					for i := 0; i < 8; i++ {
						select {
						case <-stop:
							return
						case <-time.After(time.Second):
							s.flusher.instr.extentWriteBytes.Add(4096)
						}
					}
				}()
				// Independently bounded cleanup also catches a broken admission deadline.
				watchdogDone := make(chan struct{})
				go func() {
					defer close(watchdogDone)
					select {
					case <-stop:
						return
					case <-time.After(10 * time.Second):
						cancel()
					}
				}()
				defer func() { close(stop); cancel(); <-joined; <-watchdogDone }()
				_, err = s.WriteContext(ctx, 17, blk(17))
				FinishWALWriteHold(ctx, err)
				want := 25 * time.Second
				if earlier {
					want = 23 * time.Second
					if !errors.Is(err, ErrWALPressureTimeout) || errors.Is(err, ErrWALHoldCap) {
						t.Fatalf("earlier caller outcome: %v", err)
					}
				} else if !errors.Is(err, ErrWALHoldCap) {
					t.Fatalf("cap outcome: %v", err)
				}
				if elapsed := time.Since(arrival); elapsed < want || elapsed > want+20*time.Millisecond {
					t.Fatalf("second batch returned at %s want %s", elapsed, want)
				}
				if s.NextLSN() != first+1 {
					t.Fatal("expired suffix appended")
				}
			})
		})
	}
}

// A nonzero counter is historical evidence, not continuing progress. Once it
// stops changing, the actual held append must get only one renewed window.
func TestWALHoldSamplerFixedNonzeroProgressExpires(t *testing.T) {
	for _, kind := range []string{"reclaim", "extent"} {
		t.Run(kind, func(t *testing.T) {
			s := admissionPressureV3(t, 15)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
				defer cancel()
				start := time.Now()
				done := make(chan error, 1)
				go func() { _, err := s.WriteContext(ctx, 16, blk(16)); FinishWALWriteHold(ctx, err); done <- err }()
				synctest.Wait()
				time.Sleep(4 * time.Second)
				if kind == "reclaim" {
					s.flusher.instr.reclaimedBytes.Add(4096)
				} else {
					s.flusher.instr.extentWriteBytes.Add(4096)
				}
				// This watchdog is independent of the counter and of the hold outcome.
				stop, joined := make(chan struct{}), make(chan struct{})
				go func() {
					defer close(joined)
					select {
					case <-stop:
					case <-time.After(8 * time.Second):
						cancel()
					}
				}()
				defer func() { close(stop); cancel(); <-joined }()
				time.Sleep(2 * time.Second)
				select {
				case err := <-done:
					t.Fatalf("progress did not renew once: %v", err)
				default:
				}
				err := <-done
				if elapsed := time.Since(start); !errors.Is(err, ErrWALReclaimStalled) || elapsed < 9*time.Second || elapsed > 9*time.Second+20*time.Millisecond {
					t.Fatalf("fixed %s sample: elapsed=%s error=%v; want stall after 5s silence", kind, elapsed, err)
				}
				if s.WALHoldStatus().ActiveWaiters != 0 {
					t.Fatal("hold waiter leaked")
				}
			})
		})
	}
}

// Drive the actual atomic sampler used by a pressure-held store append.
func TestWALHoldSamplerRenewsOnlySuccessfulByteProgress(t *testing.T) {
	for _, kind := range []string{"reclaim", "extent", "unchanged", "phase", "empty_cycle", "failed_write"} {
		t.Run(kind, func(t *testing.T) {
			s := admissionPressureV3(t, 15)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
				defer cancel()
				done := make(chan error, 1)
				go func() { _, err := s.WriteContext(ctx, 16, blk(16)); FinishWALWriteHold(ctx, err); done <- err }()
				synctest.Wait()
				time.Sleep(4 * time.Second)
				switch kind {
				case "reclaim":
					s.flusher.instr.reclaimedBytes.Add(4096)
				case "extent":
					s.flusher.instr.extentWriteBytes.Add(4096)
				case "phase":
					s.flusher.instr.phase.Store(int32(flusherWriting))
				case "empty_cycle":
					s.flusher.instr.cyclesStarted.Add(1)
					s.flusher.instr.cyclesSucceeded.Add(1)
				case "failed_write":
					s.flusher.instr.cyclesFailed.Add(1)
					s.flusher.instr.checkpointFailures.Add(1)
				}
				time.Sleep(2 * time.Second)
				positive := kind == "reclaim" || kind == "extent"
				select {
				case err := <-done:
					if positive || !errors.Is(err, ErrWALReclaimStalled) {
						t.Fatalf("at 6s kind=%s outcome=%v", kind, err)
					}
				default:
					if !positive {
						cancel()
						synctest.Wait()
						<-done
						t.Fatalf("%s renewed the stalled window", kind)
					}
					cancel()
					synctest.Wait()
					if err := <-done; !errors.Is(err, context.Canceled) {
						t.Fatalf("joined hold=%v", err)
					}
				}
				if s.WALHoldStatus().ActiveWaiters != 0 {
					t.Fatal("hold waiter leaked")
				}
			})
		})
	}
}
