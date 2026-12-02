package storage

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"
)

var (
	ErrWALReclaimStalled = fmt.Errorf("storage: wal_reclaim_stalled: %w", ErrWALPressureTimeout)
	ErrWALHoldCap        = fmt.Errorf("storage: wal_hold_cap: %w", ErrWALPressureTimeout)
)

type walWriteArrivalKey struct{}
type walWriteArrival struct {
	store   *WALStore
	arrival time.Time
	order   uint64
}

// WithWALWriteArrival preserves command ordering across sequential store calls,
// independently of the transport's pressure timeout policy. It takes no ticket.
func WithWALWriteArrival(ctx context.Context, s *WALStore, arrival time.Time) context.Context {
	if v, _ := ctx.Value(walWriteArrivalKey{}).(*walWriteArrival); v != nil && v.store == s {
		return ctx
	}
	if arrival.IsZero() {
		arrival = time.Now()
	}
	var order uint64
	if s.admission != nil {
		order = s.admission.newCommandOrder()
	}
	return context.WithValue(ctx, walWriteArrivalKey{}, &walWriteArrival{store: s, arrival: arrival, order: order})
}

func admissionArrival(ctx context.Context, a *walAdmission) *walWriteArrival {
	v, _ := ctx.Value(walWriteArrivalKey{}).(*walWriteArrival)
	if v != nil && v.store.admission == a {
		return v
	}
	return nil
}

type walWriteHoldKey struct{}

// A command owns this state across its sequential store batches. Only the
// command's write goroutine observes progress or finishes the observations.
type walWriteHold struct {
	waiting     bool
	waitStarted time.Time
	waitNanos   int64
	reason      walHoldReason
	store       *WALStore
	arrival     time.Time
	maxHold     time.Duration
	final       bool
	window      walHoldWindow
	progress    ReclaimProgress
	started     bool
	finished    bool
}

// WithWALWriteHold preserves caller cancellation/deadlines and one command
// identity across adapter batches. The caller must FinishWALWriteHold after
// the byte command, including an error return. Each store append owns and
// releases its own ticket synchronously; cancellation cannot release it early.
func WithWALWriteHold(ctx context.Context, s *WALStore, arrival time.Time, maxHold time.Duration, final bool) (context.Context, context.CancelFunc) {
	if h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold); h != nil {
		return ctx, func() {}
	}
	ctx = WithWALWriteArrival(ctx, s, arrival)
	arrival = admissionArrival(ctx, s.admission).arrival
	h := &walWriteHold{store: s, arrival: arrival, maxHold: maxHold, final: final}
	h.window = newWALHoldWindow(arrival, time.Now(), maxHold)
	if final {
		h.window = newWALNoRetryHoldWindow(arrival, time.Now(), maxHold)
	}
	ctx = context.WithValue(ctx, walWriteHoldKey{}, h)
	if maxHold > 0 {
		return context.WithDeadline(ctx, arrival.Add(maxHold))
	}
	return context.WithCancel(ctx)
}

func holdFor(ctx context.Context, s *WALStore) *walWriteHold {
	h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold)
	if h != nil && h.store == s {
		return h
	}
	return nil
}

func admissionHold(ctx context.Context, a *walAdmission) *walWriteHold {
	h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold)
	if h != nil && h.store.admission == a {
		return h
	}
	return nil
}

// FinishWALWriteHold records a complete byte command's pressure observations.
// Each store call has already released its admission ticket before returning.
func FinishWALWriteHold(ctx context.Context, outcome error) {
	h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold)
	if h == nil || h.finished {
		return
	}
	h.finished = true
	if h.started || h.reason != "" {
		reason := string(h.reason)
		if reason == "" {
			if outcome == nil {
				reason = "completed"
			} else if errors.Is(outcome, context.Canceled) {
				reason = "cancelled"
			} else {
				reason = "write_failed"
			}
		}
		if !h.started {
			h.store.walHold.commands.Add(1)
		}
		h.store.walHold.waitNanos.Add(uint64(h.waitNanos))
		h.store.walHold.last.Store(&walHoldEvent{Reason: reason, WaitNanos: h.waitNanos})
		if h.reason == walHoldCap {
			h.store.walHold.caps.Add(1)
		}
		if h.reason == walReclaimStalled {
			h.store.walHold.stalls.Add(1)
		}
		detail := ""
		if outcome != nil {
			detail = outcome.Error()
		}
		p := h.store.ReclaimProgress()
		log.Printf("storage: WAL write hold reason=%q held_ns=%d reclaimed_bytes=%d extent_bytes=%d phase=%s error=%q", reason, h.waitNanos, p.ReclaimedBytes, p.ExtentBytes, p.Phase, detail)
	}
}

func (h *walWriteHold) start() {
	if h.waiting {
		return
	}
	h.waiting = true
	h.waitStarted = time.Now()
	h.window.progressAt = h.waitStarted
	h.progress = h.store.ReclaimProgress()
	h.store.walHold.active.Add(1)
	if !h.started {
		h.started = true
		h.store.walHold.commands.Add(1)
	}
}
func (h *walWriteHold) endWait() {
	if !h.waiting {
		return
	}
	h.waiting = false
	h.store.walHold.active.Add(-1)
}

func (h *walWriteHold) check() error {
	if fault := h.store.stickyIOFault(); fault != nil {
		return fault
	}
	if h.finished {
		return context.Canceled
	}
	now := time.Now()
	if h.started {
		p := h.store.ReclaimProgress()
		if p.ReclaimedBytes < h.progress.ReclaimedBytes || p.ExtentBytes < h.progress.ExtentBytes {
			return errors.New("storage: WAL reclaim observation scope changed")
		}
		if p.ReclaimedBytes > h.progress.ReclaimedBytes || p.ExtentBytes > h.progress.ExtentBytes {
			h.window.observeProgress(now)
		}
		h.progress = p
	}
	if h.waiting && h.window.degraded(now) {
		p := h.progress
		h.store.walHold.degraded.CompareAndSwap(nil, &p)
	}
	switch reason := h.window.expired(now); reason {
	case walHoldCap:
		h.reason = walHoldCap
		return ErrWALHoldCap
	case walReclaimStalled:
		if h.waiting {
			h.reason = walReclaimStalled
			return ErrWALReclaimStalled
		}
	}
	return nil
}
