package storage

import (
	"bytes"
	"context"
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
		start(0)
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
