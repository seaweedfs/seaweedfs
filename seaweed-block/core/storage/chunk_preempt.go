package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
)

// ErrCutPreempted ends a scheduled cut that a plain detach preempted. Its
// session ends with it; the detach's final cut uploads the chunks again.
var ErrCutPreempted = errors.New("storage: cut_preempted")

type scheduledCutKey struct{}
type capturePreemptKey struct{}

// WithScheduledCut marks the capture ctx runs (a timer cut, a scheduled
// snapshot) as scheduled: while it holds the capture lock, a plain detach
// may preempt it (CutTime r7). A manual cut is never marked, never preempted.
func WithScheduledCut(ctx context.Context) context.Context {
	return context.WithValue(ctx, scheduledCutKey{}, true)
}

// preemptibleCapture gives a scheduled capture attempt its own cancel, which
// the capture lock records together with ownership (lockPrecopy). Any other
// capture gets ctx back.
func preemptibleCapture(ctx context.Context) (context.Context, func()) {
	if scheduled, _ := ctx.Value(scheduledCutKey{}).(bool); !scheduled {
		return ctx, func() {}
	}
	c, cancel := context.WithCancelCause(ctx)
	return context.WithValue(c, capturePreemptKey{}, cancel), func() { cancel(context.Canceled) }
}

// capturePreempt is the attempt's preempt cancel, or nil.
func capturePreempt(ctx context.Context) context.CancelCauseFunc {
	cancel, _ := ctx.Value(capturePreemptKey{}).(context.CancelCauseFunc)
	return cancel
}

// tryLockPreemptible takes the capture lock without waiting, recording the
// holder's preempt cancel (nil: not preemptible) atomically with ownership.
func (m *captureMutex) tryLockPreemptible(preempt context.CancelCauseFunc) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held {
		return false
	}
	m.held, m.id, m.preempt = true, rand.Text(), preempt
	return true
}

// PreemptScheduledCapture requests the cancellation of layer's scheduled
// capture, if one holds the capture lock, and reports whether it did. It
// never waits for the lock's release. Manual and unmarked holders are never
// cancelled. The cancel is copied under the lock and invoked outside it.
func PreemptScheduledCapture(layer ChunkLayer) bool {
	l, ok := layer.(*chunkLayerImpl)
	if !ok {
		return false
	}
	l.capMu.mu.Lock()
	cancel := l.capMu.preempt
	l.capMu.preempt = nil
	l.capMu.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel(ErrCutPreempted)
	return true
}

// cutProgressLinks are windows that a window's completed steps also renew.
type cutProgressLinks struct {
	mu  sync.Mutex
	dst map[*cutProgressWindow]struct{}
}

// LinkCutProgress makes each completed step of src's cut, from now on, also
// a step of dst's window: it renews dst and raises dst's sequence (a plain
// detach queued behind a manual cut, CutTime r7). Steps src completed before
// the link are not credited. It returns an idempotent unlink. A context
// without a window links nothing.
func LinkCutProgress(dst, src context.Context) func() {
	if dst == nil || src == nil {
		return func() {}
	}
	d, _ := dst.Value(cutWindowKey{}).(*cutProgressWindow)
	s, _ := src.Value(cutWindowKey{}).(*cutProgressWindow)
	if d == nil || s == nil || d == s {
		return func() {}
	}
	if cutLinkAttemptHook != nil {
		cutLinkAttemptHook()
	}
	s.links.mu.Lock()
	if s.links.dst == nil {
		s.links.dst = map[*cutProgressWindow]struct{}{}
	}
	s.links.dst[d] = struct{}{}
	s.links.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.links.mu.Lock()
			delete(s.links.dst, d)
			s.links.mu.Unlock()
		})
	}
}

// cutLinkAttemptHook runs as a link is about to take the source's link set
// (tests only; nil in production).
var cutLinkAttemptHook func()

// MirrorCutStep reports one step onto ctx's window: the end of the cut a
// waiting detach is queued behind (CutTime r7 counts it once).
func MirrorCutStep(ctx context.Context) {
	reportCompletedCutStep(ctx)
}

// linkedWindowsLocked returns the windows w's steps also renew; the caller
// holds w.links.mu.
func (w *cutProgressWindow) linkedWindowsLocked() []*cutProgressWindow {
	out := make([]*cutProgressWindow, 0, len(w.links.dst))
	for d := range w.links.dst {
		out = append(out, d)
	}
	return out
}
