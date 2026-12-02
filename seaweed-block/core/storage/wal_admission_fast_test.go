package storage

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestWALAdmissionFastPathHasNoTicket(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "write", true: "batch"}[batch], func(t *testing.T) {
			s := admissionPressureV3(t, 0)
			write := s.v3.w.writeAt
			calls := 0
			s.v3.w.writeAt = func(p []byte, off int64) (int, error) {
				calls++
				a := s.admission
				a.queueMu.Lock()
				queued := a.first != nil || a.last != nil || a.active != nil || len(a.sem) != 0
				a.queueMu.Unlock()
				if queued {
					t.Error("healthy append allocated or owns a queue ticket")
				}
				return write(p, off)
			}
			if batch {
				if _, err := s.WriteBatch(0, [][]byte{blk(1), blk(2)}); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := s.Write(0, blk(1)); err != nil {
					t.Fatal(err)
				}
			}
			if calls != 1 {
				t.Fatalf("physical appends=%d", calls)
			}
		})
	}
}

func TestWALAdmissionFastPathCannotPassAWaiter(t *testing.T) {
	s := admissionPressureV3(t, 0)
	synctest.Test(t, func(t *testing.T) {
		// A full-WAL waiter may exist just as reclaim frees space. Room alone must
		// never authorize a new call to bypass that waiter.
		ticket := s.admission.enqueueTicket(nil)
		pending := true
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		defer func() {
			cancel()
			if pending {
				s.admission.removeTicket(ticket)
			}
			synctest.Wait()
		}()
		go func() { _, err := s.WriteContext(ctx, 0, blk(1)); done <- err }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("new append passed waiter: %v", err)
		default:
		}
		s.admission.removeTicket(ticket)
		pending = false
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestWALAdmissionFastReservationKeepsAppendLock(t *testing.T) {
	s := admissionPressureV3(t, 0)
	// The reservation is the store's append lock, not a detachable semaphore
	// token. Observe it at the actual pwrite boundary.
	original := s.v3.w.writeAt
	s.v3.w.writeAt = func(p []byte, off int64) (int, error) {
		if s.mu.TryLock() {
			s.mu.Unlock()
			t.Error("capacity reservation released before append")
		}
		return original(p, off)
	}
	ctx, cancel := WithWALWriteHold(context.Background(), s, time.Now(), 25*time.Second, false)
	defer cancel()
	if _, err := s.WriteContext(ctx, 0, blk(1)); err != nil {
		t.Fatal(err)
	}
}

// A competing real append must not consume reserved room between admission and
// pwrite. Checking TryLock only at pwrite misses a release followed by reacquire.
func TestWALAdmissionFastReservationExcludesCompetingAppend(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "write", true: "batch"}[batch], func(t *testing.T) {
			s := admissionPressureV3(t, 0)
			reserved, release, competingAdmitted := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			s.testAfterAdmit = func() {
				switch calls.Add(1) {
				case 1:
					close(reserved)
					<-release
				case 2:
					close(competingAdmitted)
				}
			}
			type result struct {
				lsn uint64
				err error
			}
			first, second := make(chan result, 1), make(chan result, 1)
			go func() {
				if batch {
					lsns, err := s.WriteBatch(0, [][]byte{blk(1), blk(2)})
					var lsn uint64
					if len(lsns) > 0 {
						lsn = uint64(lsns[0])
					}
					first <- result{lsn, err}
				} else {
					lsn, err := s.Write(0, blk(1))
					first <- result{uint64(lsn), err}
				}
			}()
			<-reserved
			competingStarted := make(chan struct{})
			go func() { close(competingStarted); lsn, err := s.Write(8, blk(8)); second <- result{uint64(lsn), err} }()
			<-competingStarted
			// A real mutex wait is not a durably blocked synctest operation. Keep the
			// competing append scheduled against the paused reservation for a bounded
			// real interval; the detached-reservation mutant signals admitted instead.
			overtook := false
			select {
			case <-competingAdmitted:
				overtook = true
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			a, b := <-first, <-second
			if overtook || a.err != nil || b.err != nil || a.lsn >= b.lsn {
				t.Fatalf("reservation continuity: overtook=%v first=%+v competitor=%+v", overtook, a, b)
			}
		})
	}
}
