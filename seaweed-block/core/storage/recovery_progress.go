package storage

import (
	"context"
	"time"
)

// RecoveryPhase orders completed work in one process. Reports may only move
// forward; repeating preparation on a retry is not new recovery progress.
type RecoveryPhase uint8

const (
	// RecoveryCreate: bytes of a new store's prezero, each slice synced.
	RecoveryCreate RecoveryPhase = iota + 1
	RecoveryOpenMap
	RecoveryOpenCopy
	RecoveryScan
	RecoveryScanSpans
	RecoveryScanSort
	RecoveryScanFrontier
	RecoveryProject
	RecoveryDecide
	RecoveryInstall
	RecoveryMap
	RecoveryReplay
	// RecoveryFence: bytes of the drop fence, each slice synced.
	RecoveryFence
	RecoveryReclaim
	RecoveryAttach
	// RecoveryGrow: bytes that Grow adds to a volume with prezero, each slice synced.
	RecoveryGrow
)

// RecoveryEventKind names a diagnostic decision, not a readiness grant.
type RecoveryEventKind string

const RecoveryHalfFenceFallback RecoveryEventKind = "chunk_coverage_half_fence_fallback"

// RecoveryEvent reports a validated open-time choice. A fallback means legacy
// recovery and upgrade must restart; it does not report replay or serving done.
type RecoveryEvent struct {
	Kind                    RecoveryEventKind
	DiscardedSlotGeneration uint64
	SelectedSlotGeneration  uint64
}

type recoveryProgressKey struct{}
type recoveryClockKey struct{}

// WithRecoveryProgress carries a synchronous observer, not a deadline or an
// admission grant. done is cumulative within phase, including across retries.
// The observer must not call storage: recovery invokes it under its barriers.
func WithRecoveryProgress(ctx context.Context, observe func(RecoveryPhase, uint64)) context.Context {
	if observe == nil {
		return ctx
	}
	return context.WithValue(ctx, recoveryProgressKey{}, observe)
}

// ObserveRecoveryProgress reports completed work only, never a poll or phase
// entry. The receiver rejects repeated or backwards progress.
func ObserveRecoveryProgress(ctx context.Context, phase RecoveryPhase, done uint64) {
	if observe, ok := ctx.Value(recoveryProgressKey{}).(func(RecoveryPhase, uint64)); ok && observe != nil {
		observe(phase, done)
	}
}

// recoveryReporter checks time at each bounded disk record, or once per small
// in-memory batch. It never reports work that has not completed.
type recoveryReporter struct {
	ctx      context.Context
	phase    RecoveryPhase
	done     uint64
	lastDone uint64
	lastAt   time.Time
	now      func() time.Time
}

func newRecoveryReporter(ctx context.Context, phase RecoveryPhase) *recoveryReporter {
	now := time.Now
	// Package-local clock seam exercises the real loops without sleeping.
	if clock, ok := ctx.Value(recoveryClockKey{}).(func(RecoveryPhase) time.Time); ok {
		now = func() time.Time { return clock(phase) }
	}
	return &recoveryReporter{ctx: ctx, phase: phase, now: now}
}

func (r *recoveryReporter) advance(n uint64) {
	if r == nil {
		return
	}
	r.done += n
	now := r.now()
	if r.done-r.lastDone >= 256 || r.lastAt.IsZero() || now.Sub(r.lastAt) >= time.Second {
		r.flushAt(now)
	}
}

func (r *recoveryReporter) flushAt(now time.Time) {
	if r.done > r.lastDone {
		ObserveRecoveryProgress(r.ctx, r.phase, r.done)
		r.lastDone, r.lastAt = r.done, now
	}
}

func (r *recoveryReporter) finish() {
	if r != nil {
		r.flushAt(r.now())
	}
}

// syncedSlices runs a step over [0, total) one slice at a time. step must
// write and sync its slice; only a slice whose step returned nil is
// reported, so bytes written but not synced never count.
func syncedSlices(total uint64, step func(off, n uint64) error, progress *recoveryReporter) error {
	for off := uint64(0); off < total; {
		n := min(total-off, fenceSliceBytes)
		if err := step(off, n); err != nil {
			return err
		}
		off += n
		progress.advance(n)
	}
	progress.finish()
	return nil
}

func copyRecoveryMap(ctx context.Context, dst, src []chunkLSNEntryV3) ([]chunkLSNEntryV3, error) {
	return copyRecoveryMapPhase(ctx, RecoveryMap, dst, src)
}

func copyRecoveryMapPhase(ctx context.Context, phase RecoveryPhase, dst, src []chunkLSNEntryV3) ([]chunkLSNEntryV3, error) {
	return copyRecoveryEntrySource(ctx, phase, dst, len(src), func(out []chunkLSNEntryV3, start int) { copy(out, src[start:]) })
}

func copyRecoverySnapshotPhase(ctx context.Context, phase RecoveryPhase, dst []chunkLSNEntryV3, src mapEntrySnapshot) ([]chunkLSNEntryV3, error) {
	return copyRecoveryEntrySource(ctx, phase, dst, src.len(), src.copyInto)
}

func copyRecoveryEntrySource(ctx context.Context, phase RecoveryPhase, dst []chunkLSNEntryV3, count int, copyInto func([]chunkLSNEntryV3, int)) ([]chunkLSNEntryV3, error) {
	// A canceled copy must not change the live map, including its backing
	// array. Publish this private candidate only after every entry was copied.
	candidate := make([]chunkLSNEntryV3, count)
	progress := newRecoveryReporter(ctx, phase)
	for start := 0; start < count; start += 256 {
		if err := ctx.Err(); err != nil {
			return dst, err
		}
		end := min(start+256, count)
		copyInto(candidate[start:end], start)
		progress.advance(uint64(end - start))
	}
	progress.finish()
	if err := ctx.Err(); err != nil {
		return dst, err
	}
	return candidate, nil
}
