package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestWALAdmissionFIFOOwnsCapacityThroughAppend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newWALAdmission(walAdmissionConfig{MaxConcurrent: 4, SoftWatermark: .7, HardWatermark: .9, WALUsedFn: func() float64 { return 0 }, NotifyFn: func() {}, ClosedFn: func() bool { return false }})
		if err := a.Acquire(time.Minute); err != nil {
			t.Fatal(err)
		}
		// A has passed admission but is paused before consuming capacity. Younger
		// writes must not append merely because A's semaphore token was granted.
		appended := make(chan string, 2)
		launch := func(name string, ctx context.Context) {
			go func() {
				if err := a.acquireContext(ctx, time.Minute, nil); err != nil {
					appended <- "error:" + name
					return
				}
				appended <- name // the protected append-capacity consumption
				a.Release()
			}()
		}
		launch("B", context.Background())
		synctest.Wait()
		launch("C", context.Background())
		synctest.Wait()
		select {
		case name := <-appended:
			t.Fatalf("younger append overtook A: %s", name)
		default:
		}
		a.Release() // A consumed capacity before handing over its ticket.
		synctest.Wait()
		for _, want := range []string{"B", "C"} {
			select {
			case got := <-appended:
				if got != want {
					t.Fatalf("append order got%s want%s", got, want)
				}
			default:
				t.Fatalf("missing append %s", want)
			}
		}
	})
}

func TestWALAdmissionFIFOCancelledWaiterDoesNotBlockNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newWALAdmission(walAdmissionConfig{MaxConcurrent: 4, SoftWatermark: .7, HardWatermark: .9, WALUsedFn: func() float64 { return 0 }, NotifyFn: func() {}, ClosedFn: func() bool { return false }})
		if err := a.Acquire(time.Minute); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			err := a.acquireContext(ctx, time.Minute, nil)
			if err == nil {
				a.Release()
			}
			done <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-done; err != context.Canceled {
			t.Fatalf("cancelled waiter: %v", err)
		}
		a.Release()
		if err := a.Acquire(time.Minute); err != nil {
			t.Fatalf("cancelled ticket blocked next: %v", err)
		}
		a.Release()
	})
}

func TestWALStoreAdmissionFIFOOrdersRealAppends(t *testing.T) {
	s := admissionPressureV3(t, 0)
	synctest.Test(t, func(t *testing.T) {
		entered, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(resume) }) }
		defer func() { release(); synctest.Wait() }()
		var calls atomic.Int32
		s.testAfterAdmit = func() {
			if calls.Add(1) == 1 {
				close(entered)
				<-resume
			}
		}
		before := s.NextLSN()
		type answer struct {
			lsn uint64
			err error
		}
		done := make([]chan answer, 3)
		start := func(i int) {
			done[i] = make(chan answer, 1)
			go func() { n, err := s.Write(uint32(i), blk(byte(i+1))); done[i] <- answer{n, err} }()
		}
		// Force the queued path with a prior admitted append. Healthy calls are
		// now allowed the no-ticket path and need not enter this queue.
		if err := s.admission.Acquire(time.Minute); err != nil {
			t.Fatal(err)
		}
		start(0)
		synctest.Wait()
		s.admission.Release()
		<-entered
		start(1)
		synctest.Wait()
		start(2)
		synctest.Wait()
		if got := s.NextLSN(); got != before {
			t.Fatalf("younger write appended ahead of paused oldest: nextLSN%d want%d", got, before)
		}
		release()
		synctest.Wait()
		for i := 0; i < 3; i++ {
			got := <-done[i]
			if got.err != nil || got.lsn != before+uint64(i) {
				t.Fatalf("write%d got LSN%d err%v; want%d", i, got.lsn, got.err, before+uint64(i))
			}
			if b, err := s.Read(uint32(i)); err != nil || !bytes.Equal(b, blk(byte(i+1))) {
				t.Fatalf("readback%d: %v", i, err)
			}
		}
	})
}

// An older command returns for its second batch while a younger command is
// already waiting on hard WAL pressure. Reclaim must serve the older batch first.
func TestWALHoldOlderBatchReentersBeforeYoungerPressureWaiter(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "hold", true: "legacy"}[legacy], func(t *testing.T) {
			s := admissionPressureV3(t, 14)
			synctest.Test(t, func(t *testing.T) {
				older, cancelOld := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
				if legacy {
					older = WithWALWriteArrival(context.Background(), s, time.Now())
				}
				defer cancelOld()
				defer FinishWALWriteHold(older, nil)
				first, err := s.WriteContext(older, 16, blk(16))
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Millisecond)
				younger, cancelYoung := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
				if legacy {
					younger = WithWALWriteArrival(context.Background(), s, time.Now())
				}
				defer cancelYoung()
				defer FinishWALWriteHold(younger, nil)
				type result struct {
					lsn uint64
					err error
				}
				youngDone, oldDone := make(chan result, 1), make(chan result, 1)
				go func() { l, e := s.WriteContext(younger, 18, blk(18)); youngDone <- result{l, e} }()
				synctest.Wait()
				go func() { l, e := s.WriteContext(older, 17, blk(17)); oldDone <- result{l, e} }()
				synctest.Wait()
				if err := s.flusher.flushOnce(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				old, young := <-oldDone, <-youngDone
				if old.err != nil || young.err != nil || old.lsn != first+1 || young.lsn != first+2 {
					t.Fatalf("older multi-batch command was passed: first=%d older=%+v younger=%+v", first, old, young)
				}
				for _, i := range []uint32{16, 17, 18} {
					got, e := s.Read(i)
					if e != nil || !bytes.Equal(got, blk(byte(i))) {
						t.Fatalf("readback %d: %v", i, e)
					}
				}
			})
		})
	}
}

func TestWALHoldLargeWriteBatchesKeepCommandArrivalUnderPressure(t *testing.T) {
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 512, 4096, 1<<20, WModeStrict, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.DisableAutoFlushForRecoveryTest()
	// Fill actual space, not just the hard watermark: after the first
	// batch fewer than one small record fits, so the younger call must wait.
	for i := 0; i < 235; i++ {
		if _, err := s.Write(uint32(i), blk(byte(i))); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		older, cancelOld := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancelOld()
		defer FinishWALWriteHold(older, nil)
		blocks := make([][]byte, 16)
		for i := range blocks {
			blocks[i] = blk(byte(i + 1))
		}
		first, err := s.WriteBatchContext(older, 256, blocks)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		younger, cancelYoung := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cancelYoung()
		defer FinishWALWriteHold(younger, nil)
		type answer struct {
			lsn uint64
			err error
		}
		youngDone, oldDone := make(chan answer, 1), make(chan answer, 1)
		go func() { l, e := s.WriteContext(younger, 300, blk(99)); youngDone <- answer{l, e} }()
		synctest.Wait()
		go func() {
			ls, e := s.WriteBatchContext(older, 272, blocks)
			var last uint64
			if len(ls) > 0 {
				last = ls[len(ls)-1]
			}
			oldDone <- answer{last, e}
		}()
		synctest.Wait()
		if s.NextLSN() != first[len(first)-1]+1 {
			t.Fatal("pressure wait did not retain both commands")
		}
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		old, young := <-oldDone, <-youngDone
		if old.err != nil || young.err != nil || old.lsn != first[len(first)-1]+16 || young.lsn != old.lsn+1 {
			t.Fatalf("large write overtaken: first=%v old=%+v young=%+v", first, old, young)
		}
		for i := 0; i < 32; i++ {
			got, e := s.Read(uint32(256 + i))
			if e != nil || !bytes.Equal(got, blocks[i%16]) {
				t.Fatalf("large readback %d: %v", i, e)
			}
		}
	})
}

func TestWALAdmissionResamplesAfterOlderBatchChangesHead(t *testing.T) {
	s := admissionPressureV3(t, 0)
	synctest.Test(t, func(t *testing.T) {
		older, co := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer co()
		time.Sleep(time.Millisecond)
		younger, cy := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
		defer cy()
		sampled, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(resume) }) }
		defer func() { release(); synctest.Wait() }()
		var samples atomic.Int32
		done := make(chan error, 1)
		go func() {
			err := s.admission.acquireContext(younger, time.Minute, func() (float64, error) {
				if samples.Add(1) == 1 {
					close(sampled)
					<-resume
				}
				return 0, nil
			})
			if err == nil {
				s.admission.Release()
			}
			done <- err
		}()
		<-sampled
		if err := s.admission.acquireContext(older, time.Minute, func() (float64, error) { return 0, nil }); err != nil {
			t.Fatal(err)
		}
		s.admission.Release()
		release()
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if samples.Load() < 2 {
			t.Fatal("capacity granted from a sample predating an intervening append")
		}
	})
}

func TestWALAdmissionActiveAppendPinsReorderedCancellation(t *testing.T) {
	s := admissionPressureV3(t, 0)
	synctest.Test(t, func(t *testing.T) {
		older := WithWALWriteArrival(context.Background(), s, time.Now())
		older, cancelOld := context.WithCancel(older)
		defer cancelOld()
		time.Sleep(time.Millisecond)
		active := WithWALWriteArrival(context.Background(), s, time.Now())
		if err := s.admission.acquireContext(active, time.Minute, nil); err != nil {
			t.Fatal(err)
		}
		released := false
		younger, cancelYoung := context.WithCancel(context.Background())
		defer cancelYoung()
		oldDone, youngDone := make(chan error, 1), make(chan error, 1)
		defer func() {
			cancelOld()
			cancelYoung()
			if !released {
				s.admission.Release()
			}
			synctest.Wait()
		}()
		go func() {
			err := s.admission.acquireContext(younger, time.Minute, nil)
			if err == nil {
				s.admission.Release()
			}
			youngDone <- err
		}()
		synctest.Wait()
		go func() {
			err := s.admission.acquireContext(older, time.Minute, nil)
			if err == nil {
				s.admission.Release()
			}
			oldDone <- err
		}()
		synctest.Wait()
		// An older re-entry may reorder pending tickets, never the append that has
		// already been admitted. Cancelling that re-entry must retain the live head.
		a := s.admission
		a.queueMu.Lock()
		pinned := a.first == a.active && a.first != nil && a.first.next != nil && a.first.next.order == admissionArrival(older, a).order
		a.queueMu.Unlock()
		if !pinned {
			t.Fatal("older re-entry displaced the active append")
		}
		cancelOld()
		synctest.Wait()
		if err := <-oldDone; err != context.Canceled {
			t.Fatalf("cancelled re-entry: %v", err)
		}
		select {
		case err := <-youngDone:
			t.Fatalf("younger append passed active head: %v", err)
		default:
		}
		a.queueMu.Lock()
		pinned = a.first == a.active && a.first.next == a.last
		a.queueMu.Unlock()
		if !pinned {
			t.Fatal("reordered cancellation damaged the active head")
		}
		a.Release()
		released = true
		synctest.Wait()
		if err := <-youngDone; err != nil {
			t.Fatal(err)
		}
		if err := a.Acquire(time.Second); err != nil {
			t.Fatalf("queue not drained: %v", err)
		}
		a.Release()
	})
}
