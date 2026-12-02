package storage

import (
	"context"
	"time"
)

// A successful admission keeps its ticket until Release, after its append
// capacity decision. Granting the next ticket earlier permits it to consume
// the oldest writer's capacity even if semaphore grants were in FIFO order.
type walAdmissionTicket struct {
	prev, next *walAdmissionTicket
	ready      chan struct{}
}

func (a *walAdmission) enqueueTicket() *walAdmissionTicket {
	t := &walAdmissionTicket{ready: make(chan struct{})}
	a.queueMu.Lock()
	t.prev = a.last
	if a.last != nil {
		a.last.next = t
	} else {
		a.first = t
		close(t.ready)
	}
	a.last = t
	a.queueMu.Unlock()
	return t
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
		if a.first != nil {
			close(a.first.ready)
		}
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
			if err := hold.check(); err != nil {
				return err
			}
		}
		select {
		case <-t.ready:
			if err := ctx.Err(); err != nil {
				if fault := a.terminalFault(); fault != nil {
					return fault
				}
				return a.commandWaitError(ctx, admissionContextError(err))
			}
			return nil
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
		if err := h.check(); err != nil {
			return err
		}
	}
	return fallback
}
