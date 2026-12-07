package storage

import (
	"context"
	"time"
)

// A successful admission keeps its ticket until Release, after its append
// capacity decision. Granting the next ticket earlier permits it to consume
// the oldest writer's capacity even if semaphore grants were in FIFO order.
type walAdmissionTicket struct {
	ready      chan struct{}
	prev, next *walAdmissionTicket
	arrival    time.Time
	order      uint64
}

func (a *walAdmission) newCommandOrder() uint64 { return a.nextOrder.Add(1) }

// Pending batches retain their command arrival order. An append that already
// owns capacity remains pinned at the head until its store call returns.
func (a *walAdmission) enqueueTicket(arrival *walWriteArrival) *walAdmissionTicket {
	a.queueMu.Lock()
	defer a.queueMu.Unlock()
	t := &walAdmissionTicket{arrival: time.Now(), ready: make(chan struct{}, 1)}
	if arrival != nil {
		t.arrival, t.order = arrival.arrival, arrival.order
	} else {
		t.order = a.newCommandOrder()
	}
	priorFirst := a.first
	before := a.last
	for before != nil && before != a.active && (t.arrival.Before(before.arrival) || (t.arrival.Equal(before.arrival) && t.order < before.order)) {
		before = before.prev
	}
	t.prev = before
	if before == nil {
		t.next = a.first
		a.first = t
	} else {
		t.next = before.next
		before.next = t
	}
	if t.next != nil {
		t.next.prev = t
	} else {
		a.last = t
	}
	if a.first != priorFirst {
		a.notifyHeadLocked()
	}
	return t
}

func (a *walAdmission) notifyHeadLocked() {
	a.headVersion++
	if a.first != nil {
		// Only the new head needs to wake. A buffered notification also covers
		// a previously displaced head without waking every queued command.
		select {
		case a.first.ready <- struct{}{}:
		default:
		}
	}
}

func (a *walAdmission) headState(t *walAdmissionTicket) (bool, <-chan struct{}, uint64) {
	a.queueMu.Lock()
	defer a.queueMu.Unlock()
	return a.first == t, t.ready, a.headVersion
}

func (a *walAdmission) tryGrantTicket(t *walAdmissionTicket, version uint64) bool {
	a.queueMu.Lock()
	defer a.queueMu.Unlock()
	if a.first != t || a.active != nil || a.headVersion != version {
		return false
	}
	select {
	case a.sem <- struct{}{}:
		a.active = t
		return true
	default:
		return false
	}
}

func (a *walAdmission) removeTicket(t *walAdmissionTicket) {
	a.queueMu.Lock()
	a.unlinkTicketLocked(t)
	a.queueMu.Unlock()
}

func (a *walAdmission) unlinkTicketLocked(t *walAdmissionTicket) {
	if t.prev != nil {
		t.prev.next = t.next
	} else {
		a.first = t.next
		a.notifyHeadLocked()
	}
	if t.next != nil {
		t.next.prev = t.prev
	} else {
		a.last = t.prev
	}
}

func (a *walAdmission) waitForTicket(ctx context.Context, deadline *time.Timer, t *walAdmissionTicket, contextual bool) error {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	hold := admissionHold(ctx, a)

	for {
		if hold != nil {
			if a.hardBlocked.Load() {
				hold.start()
			} else {
				hold.endWait()
			}
			if err := hold.check(a.belowHard(func() (float64, error) {
				if hook := a.beforeFIFOBoundarySampleForTest; hook != nil {
					hook()
				}
				return a.walUsed(), nil
			})); err != nil {
				return err
			}
		}
		first, changed, _ := a.headState(t)
		if first {
			if err := ctx.Err(); err != nil {
				return a.commandWaitError(ctx, admissionContextError(err))
			}
			return nil
		}
		select {
		case <-changed:
			continue
		case <-ctx.Done():
			if fault := a.terminalFault(); fault != nil {
				return fault
			}
			return a.commandWaitError(ctx, admissionContextError(ctx.Err()))
		case <-deadline.C:
			if fault := a.terminalFault(); fault != nil {
				return fault
			}
			return a.commandWaitError(ctx, ErrWALPressureTimeout)
		case <-tick.C:
			if fault := a.terminalFault(); fault != nil {
				return fault
			}
			if !contextual && a.closedFn() {
				return errVolumeClosed
			}
		}
	}
}

func (a *walAdmission) commandWaitError(ctx context.Context, fallback error) error {
	if fault := a.terminalFault(); fault != nil {
		return fault
	}
	if ctx.Err() == context.Canceled {
		return context.Canceled
	}
	if h := admissionHold(ctx, a); h != nil {
		if err := h.check(nil); err != nil {
			return err
		}
	}
	return fallback
}
