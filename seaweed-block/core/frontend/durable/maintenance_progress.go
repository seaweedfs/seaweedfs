package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// ErrMaintenanceNoProgress is a pass that exhausted its inactivity window.
// Cancellation still joins the callback before the next pass can start.
var ErrMaintenanceNoProgress = errors.New("durable: maintenance no_progress")

// maintenancePass has no total deadline. Only strict advancement of the finite
// pass cursor renews the window. Its progress state is constant-sized.
func maintenancePass(ctx context.Context, layer storage.ChunkLayer, current func() bool, window time.Duration, fn func(context.Context) error) error {
	passCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	last := time.Now()
	var highest layout.MaintenancePosition
	closed := false
	var timer *time.Timer
	stall := func() { cancel(fmt.Errorf("%w: %w", ErrMaintenanceNoProgress, context.DeadlineExceeded)) }
	timer = time.AfterFunc(window, func() {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return
		}
		if left := window - time.Since(last); left > 0 {
			timer.Reset(left)
			return
		}
		stall()
	})
	passCtx = layout.WithMaintenanceProgress(passCtx, func(position layout.MaintenancePosition) {
		mu.Lock()
		defer mu.Unlock()
		if closed || passCtx.Err() != nil {
			return
		}
		if time.Since(last) >= window {
			stall()
			return
		}
		if !position.After(highest) {
			return
		}
		highest = position
		last = time.Now()
		timer.Reset(window)
		if slot, _ := ctx.Value(maintenanceContextKey{}).(*maintenanceSlot); slot != nil {
			slot.mu.Lock()
			slot.result.Processed++
			slot.mu.Unlock()
		}
	})
	// This watcher belongs only to maintenance. It never holds the progress
	// mutex while consulting storage, and is joined before the pass returns.
	watchCtx, stopWatch := context.WithCancel(passCtx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		tick := time.NewTicker(chunkSchedulePoll)
		defer tick.Stop()
		for {
			select {
			case <-watchCtx.Done():
				return
			case <-tick.C:
				if layer.Fenced() || !current() {
					cancel(context.Canceled)
					return
				}
			}
		}
	}()
	err := fn(passCtx)
	stopWatch()
	<-watchDone
	mu.Lock()
	if passCtx.Err() == nil && time.Since(last) >= window {
		stall()
	}
	closed = true
	timer.Stop()
	cause := context.Cause(passCtx)
	mu.Unlock()
	if errors.Is(cause, ErrMaintenanceNoProgress) {
		return cause
	}
	if err == nil {
		return cause
	}
	return err
}
