package storage

import (
	"context"
	"time"
)

// RecoveryPhase orders completed work in one process. Reports may only move
// forward; repeating preparation on a retry is not new recovery progress.
type RecoveryPhase uint8

const (
	RecoveryOpenMap RecoveryPhase = iota + 1
	RecoveryOpenCopy
	RecoveryScan
	RecoveryMap
	RecoveryReplay
	RecoveryAttach
)

type recoveryProgressKey struct{}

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
	return &recoveryReporter{ctx: ctx, phase: phase, now: time.Now}
}

func (r *recoveryReporter) advance(n uint64) {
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

func (r *recoveryReporter) finish() { r.flushAt(r.now()) }

func copyRecoveryMap(ctx context.Context, dst, src []chunkLSNEntryV3) ([]chunkLSNEntryV3, error) {
	return copyRecoveryMapPhase(ctx, RecoveryMap, dst, src)
}

func copyRecoveryMapPhase(ctx context.Context, phase RecoveryPhase, dst, src []chunkLSNEntryV3) ([]chunkLSNEntryV3, error) {
	dst = dst[:0]
	progress := newRecoveryReporter(ctx, phase)
	for start := 0; start < len(src); start += 256 {
		if err := ctx.Err(); err != nil {
			return dst, err
		}
		end := min(start+256, len(src))
		dst = append(dst, src[start:end]...)
		progress.advance(uint64(end - start))
	}
	progress.finish()
	return dst, nil
}
