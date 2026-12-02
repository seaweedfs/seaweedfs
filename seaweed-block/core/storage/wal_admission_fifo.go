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
	for {
		select {
		case <-t.ready:
			if err := ctx.Err(); err != nil {
				if fault := a.terminalFault(); fault != nil {
					return fault
				}
				return admissionContextError(err)
			}
			return nil
		case <-ctx.Done():
			if fault := a.terminalFault(); fault != nil {
				return fault
			}
			return admissionContextError(ctx.Err())
		case <-deadline.C:
			if fault := a.terminalFault(); fault != nil {
				return fault
			}
			return ErrWALPressureTimeout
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
