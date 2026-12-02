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

type walWriteHoldKey struct{}

// A command owns this state across its sequential store batches. Only the
// command's write goroutine observes progress or finishes the lease.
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
	owned       bool
	finished    bool
}

// WithWALWriteHold preserves caller cancellation/deadlines and one command
// identity across adapter batches. The caller must FinishWALWriteHold after
// its final store call, including an error return. Cancel never releases an
// in-flight append's ticket; finish happens only once that append has returned.
func WithWALWriteHold(ctx context.Context, s *WALStore, arrival time.Time, maxHold time.Duration, final bool) (context.Context, context.CancelFunc) {
	if h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold); h != nil {
		return ctx, func() {}
	}
	if arrival.IsZero() {
		arrival = time.Now()
	}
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

// BeginWALWriteHold takes the command ticket before adapter LBA locks. This
// prevents a younger command waiting for the ticket from holding a block lock
// that the oldest command needs in a later batch.
func BeginWALWriteHold(ctx context.Context) error {
	h, _ := ctx.Value(walWriteHoldKey{}).(*walWriteHold)
	if h == nil || h.owned {
		return nil
	}
	s := h.store
	if s.v3 != nil && s.v3.layoutFresh.Load() {
		return ErrLayoutFresh
	}
	if s.admission == nil {
		return nil
	}
	deadline := s.writeAdmissionDeadline(ctx)
	wait := time.Duration(0)
	if !deadline.IsZero() {
		wait = time.Until(deadline)
	}
	return s.admission.acquireContext(ctx, wait, s.writePressureSample(ctx, deadline))
}

// FinishWALWriteHold relinquishes capacity ownership after the complete byte
// command, not after each store batch or from an asynchronous cancellation.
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
	if h.owned {
		h.store.admission.Release()
		h.owned = false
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

func (s *WALStore) releaseWriteAdmission(ctx context.Context) {
	if h := holdFor(ctx, s); h != nil {
		return
	}
	s.admission.Release()
}
