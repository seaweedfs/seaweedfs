package mount

import (
	"context"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// backgroundGate lets a handover keep the writers that start flushes on their
// own (the periodic metadata flush, the proactive chunk flush, the idle
// directory eviction) from beginning new work, and wait for what they run.
// Their loops keep ticking; a tick that finds the gate closed does nothing.
type backgroundGate struct {
	mu     sync.Mutex
	closed bool
	active int
}

// beginBackgroundWork reports whether a background writer may run now. A true
// answer must be followed by endBackgroundWork.
func (wfs *WFS) beginBackgroundWork() bool {
	g := &wfs.background
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.active++
	return true
}

func (wfs *WFS) endBackgroundWork() {
	g := &wfs.background
	g.mu.Lock()
	g.active--
	g.mu.Unlock()
}

// QuiesceBackground closes the gate and waits until the background writers
// that were running have finished. On ctx expiry the gate stays closed, and
// the caller reopens it with ResumeBackground when it gives up.
func (wfs *WFS) QuiesceBackground(ctx context.Context) error {
	g := &wfs.background
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	for {
		g.mu.Lock()
		idle := g.active == 0
		g.mu.Unlock()
		if idle {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// ResumeBackground reopens the gate.
func (wfs *WFS) ResumeBackground() {
	g := &wfs.background
	g.mu.Lock()
	g.closed = false
	g.mu.Unlock()
}

// BackgroundQuiesced reports whether the gate is closed.
func (wfs *WFS) BackgroundQuiesced() bool {
	g := &wfs.background
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// PauseMetadataFollow ends the metadata subscription, for a handover. It fails
// if the subscription goroutine did not end in time; the caller must not
// export state then, as that goroutine may still change the meta cache.
func (wfs *WFS) PauseMetadataFollow() error {
	if wfs.metaFollowResuming.Load() {
		return errMetadataFollowResuming
	}
	if !wfs.stopMetadataFollowWait() {
		return errMetadataFollowBusy
	}
	return nil
}

// resumeMetadataFollowLater runs ResumeMetadataFollow in the background: it
// waits for a subscription that did not end in time, which can take as long
// as the read that subscription is in. Until it has run PauseMetadataFollow
// refuses, as a handover in between would export while the subscription
// starts again.
func (wfs *WFS) resumeMetadataFollowLater() {
	wfs.metaFollowResuming.Store(true)
	go func() {
		defer wfs.metaFollowResuming.Store(false)
		wfs.ResumeMetadataFollow()
	}()
}

type handoverError string

func (e handoverError) Error() string { return string(e) }

const (
	errMetadataFollowBusy     = handoverError("the metadata subscription did not stop")
	errMetadataFollowResuming = handoverError("the metadata subscription is still starting again after a handover was rolled back")
)

// ResumeMetadataFollow starts the subscription again after PauseMetadataFollow,
// from the log position its stream would have resumed from, with the
// filer.conf follower it had. It does nothing if the subscription runs, or never started.
func (wfs *WFS) ResumeMetadataFollow() {
	wfs.metaFollowMu.Lock()
	running := wfs.metaFollowCancel != nil
	follower := wfs.metaFollower
	done := wfs.metaFollowDone
	wfs.metaFollowMu.Unlock()
	if running || wfs.metaCache == nil || follower == nil {
		return
	}
	// A subscription that did not end in time is cancelled and ends on its
	// own; the next one starts after it, with a done channel of its own, unless
	// the mount was unmounted meanwhile (followMetadataUpdates checks).
	if done != nil {
		<-done
	}
	startTsNs := wfs.metaCache.SubscribedTsNs()
	start := time.Unix(0, startTsNs)
	if startTsNs <= 0 {
		glog.Warningf("handover rollback: no subscription position, following from now")
		start = time.Now()
	}
	if wfs.resumeFollowHook != nil {
		wfs.resumeFollowHook(start, follower)
		return
	}
	wfs.followMetadataUpdates(start, follower)
}
