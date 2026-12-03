package storage

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrCutStalled means the cut completed no per-object step during its window.
// It grants neither publication nor readiness; retries retain immutable work.
var ErrCutStalled = errors.New("storage: cut_stalled")

const DefaultCutProgressWindow = 5 * time.Minute
const CutRequestTimeout = 30 * time.Second

type cutWindowKey struct{}
type cutProgressWindow struct {
	mu       sync.Mutex
	last     time.Time
	window   time.Duration
	timer    *time.Timer
	cancel   context.CancelCauseFunc
	stopped  bool
	sequence uint64
	changed  chan struct{}
}

// WithCutProgressWindow bounds silence, never total cut duration. Nested
// provider/layer calls share the caller's window rather than restarting it.
func WithCutProgressWindow(ctx context.Context, window time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Value(cutWindowKey{}).(*cutProgressWindow); ok {
		return ctx, func() {}
	}
	if window <= 0 {
		window = DefaultCutProgressWindow
	}
	c, cancel := context.WithCancelCause(ctx)
	w := &cutProgressWindow{last: time.Now(), window: window, cancel: cancel, changed: make(chan struct{}, 1)}
	w.timer = time.AfterFunc(window, func() { w.expire() })
	return context.WithValue(c, cutWindowKey{}, w), func() {
		w.mu.Lock()
		w.stopped = true
		w.timer.Stop()
		w.mu.Unlock()
		cancel(context.Canceled)
	}
}
func (w *cutProgressWindow) expire() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	left := w.window - time.Since(w.last)
	if left > 0 {
		w.timer.Reset(left)
		w.mu.Unlock()
		return
	}
	w.stopped = true
	w.mu.Unlock()
	w.cancel(ErrCutStalled)
}
func reportCompletedCutUpload(ctx context.Context) {
	reportCompletedCutStep(ctx)
}

// ReportCutObjectVerified renews progress after a cut's object verifier has
// proved ownership or completed adoption of one object in its own plan. The
// verifier reports once per object per attempt, never for a failed lookup.
func ReportCutObjectVerified(ctx context.Context) {
	reportCompletedCutStep(ctx)
}

func reportCompletedCutStep(ctx context.Context) {
	w, _ := ctx.Value(cutWindowKey{}).(*cutProgressWindow)
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	now := time.Now()
	if now.Sub(w.last) >= w.window {
		w.stopped = true
		w.timer.Stop()
		w.mu.Unlock()
		w.cancel(ErrCutStalled)
		return
	}
	w.last = now
	w.sequence++
	select {
	case w.changed <- struct{}{}:
	default:
	}
	w.timer.Reset(w.window)
	w.mu.Unlock()
}

// CutWindowError preserves the typed silence cause through storage adapters
// that conventionally return ctx.Err() after joining their canceled workers.
func CutWindowError(ctx context.Context, err error) error {
	if errors.Is(err, ErrChunkCASOutcomeUnknown) || errors.Is(err, ErrChunkLayerFenced) {
		return err
	}
	// A joined worker may observe the COW abort before the caller's deadline
	// callback records its cause. Preserve the caller's already-known deadline.
	if errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = errors.Join(err, context.DeadlineExceeded)
	}
	if err != nil && !errors.Is(err, ErrCutStalled) && errors.Is(context.Cause(ctx), ErrCutStalled) {
		return errors.Join(err, ErrCutStalled)
	}
	return err
}

// RunCutRequest bounds one metadata request inside a cut, retrying only its
// own expired calls. It never renews upload progress and leaves non-cut
// callers and ordinary operational failures unchanged.
func RunCutRequest(ctx context.Context, call func(context.Context) error) error {
	if _, ok := ctx.Value(cutWindowKey{}).(*cutProgressWindow); !ok {
		return call(ctx)
	}
	for {
		if err := ctx.Err(); err != nil {
			return CutWindowError(ctx, err)
		}
		step, cancel := context.WithTimeout(ctx, CutRequestTimeout)
		err := call(step)
		expired := errors.Is(step.Err(), context.DeadlineExceeded)
		cancel()
		if !expired || !errors.Is(err, context.DeadlineExceeded) {
			return CutWindowError(ctx, err)
		}
	}
}

// CutProgressSequence reads only completed own-object work in this window.
// It is observational and never renews the watchdog.
func CutProgressSequence(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	w, _ := ctx.Value(cutWindowKey{}).(*cutProgressWindow)
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sequence
}

// CutProgressSignal wakes the initial observer after completed work. The
// single buffered notification coalesces rises; the sequence is authoritative.
// Reading it never renews the watchdog and GET status does not consume it.
func CutProgressSignal(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	w, _ := ctx.Value(cutWindowKey{}).(*cutProgressWindow)
	if w == nil {
		return nil
	}
	return w.changed
}
