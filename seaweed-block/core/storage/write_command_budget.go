package storage

import (
	"context"
	"time"
)

// Compute once, before capture/COW/lifecycle admission. Keep append/completion
// headroom instead of spending the entire command budget in WAL admission.
// This is cooperative: it cannot interrupt a mutex or physical I/O in progress.
func (s *WALStore) writeAdmissionDeadline(ctx context.Context) time.Time {
	now := time.Now()
	deadline, hasDeadline := ctx.Deadline()
	if holdFor(ctx, s) != nil {
		if hasDeadline {
			return deadline
		}
		return time.Time{}
	}
	if s.v3 != nil {
		local := now.Add(s.admissionTimeout)
		if !hasDeadline || local.Before(deadline) {
			deadline = local
		}
		reserve := min(time.Second, max(time.Duration(0), deadline.Sub(now)/4))
		return deadline.Add(-reserve)
	}
	if hasDeadline {
		return deadline
	}
	return time.Time{} // preserve legacy admission policy
}

func (s *WALStore) writeBudgetError(ctx context.Context, deadline time.Time) error {
	return s.writeBudgetErrorFreed(ctx, deadline, nil)
}

// writeBudgetErrorFreed is writeBudgetError with the hold's last look at the
// freed space (walWriteHold.checkFreed).
func (s *WALStore) writeBudgetErrorFreed(ctx context.Context, deadline time.Time, freed func() bool) error {
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	if ctx.Err() == context.Canceled {
		return context.Canceled
	}
	if h := holdFor(ctx, s); h != nil {
		if err := h.checkFreed(freed); err != nil {
			return err
		}
	}

	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return ErrWALPressureTimeout
	}
	return nil
}

// A parked command owns no new physical I/O. Stop waiting for the long
// admission locks (captureMu, lifecycleMu: held across a capture barrier or a
// lifecycle transition) on expiry, without a helper goroutine that could
// acquire them after return. Short locks (s.mu, descMu, writer.mu) are taken
// blocking, so they keep RWMutex writer preference (#252).
func (s *WALStore) acquireWriteLock(ctx context.Context, deadline time.Time, try func() bool, lock func()) error {
	if deadline.IsZero() && ctx.Done() == nil {
		lock()
		return nil
	}
	if err := s.writeBudgetError(ctx, deadline); err != nil {
		return err
	}
	if try() {
		return nil
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := s.writeBudgetError(ctx, deadline); err != nil {
			return err
		}
		if try() {
			return nil
		}
		select {
		case <-ctx.Done():
			return s.writeBudgetError(ctx, deadline)
		case <-tick.C:
		}
	}
}

// The legacy controller's callbacks take blocking locks. A v3 guest write
// samples the same descriptor/floor/writer tuple with its command deadline;
// failure to acquire a lock refuses admission, never grants capacity or reuse.
func (s *WALStore) writePressureSample(ctx context.Context, deadline time.Time) func() (float64, error) {
	if s.v3 == nil {
		return nil
	}
	return func() (float64, error) {
		// Short locks block (RWMutex writer preference, #252); the budget is
		// checked once they are held.
		s.mu.RLock()
		defer s.mu.RUnlock()
		// The space is read before the budget answers: a stall is not answered
		// while the WAL is already below the hard mark (walWriteHold.checkFreed).
		freed := func() bool { return s.admission != nil && s.walPressureRLocked() < s.admission.hardMark }
		if err := s.writeBudgetErrorFreed(ctx, deadline, freed); err != nil {
			return 0, err
		}
		if s.closed {
			return 0, errVolumeClosed
		}
		return s.walPressureRLocked(), nil
	}
}

// walPressureRLocked is the V3 WAL fill fraction; s.mu is read-locked. A
// missing binding or an inconsistent snapshot reads 0 (append still refuses it).
func (s *WALStore) walPressureRLocked() float64 {
	v := s.v3
	w := v.w
	if w == nil {
		return 0
	}
	p := v.pub
	p.descMu.Lock()
	floor, valid := p.reuseFloorLocked()
	d := p.cur
	p.descMu.Unlock() // preserve snapshot ordering: no descriptor -> writer edge
	w.mu.Lock()
	defer w.mu.Unlock()
	if !valid || d.WALSize == 0 || d.Nonce != w.nonce || w.head < floor || w.head-floor > d.WALSize {
		return 0
	}
	return float64(w.head-floor) / float64(d.WALSize)
}
