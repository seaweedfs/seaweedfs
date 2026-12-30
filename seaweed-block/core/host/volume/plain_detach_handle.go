package volume

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// handleKindDetach marks an observed plain detach's handle (CutTime r7).
const handleKindDetach = "detach"

// detachHandleLimit bounds the detach handles kept per volume: at most one
// running, the rest ended and kept until their own window and slack are over.
// They are counted apart from the manual cut handles, so those never refuse
// a stop.
const detachHandleLimit = 64

// mirrorPoll is how often a waiting detach looks for the window of a manual
// cut still in its admission, to link to it.
const mirrorPoll = 5 * time.Millisecond

type cutPreempter interface {
	PreemptScheduledCapture(volumeID string) bool
}

// handlesOfKindLocked counts the kept handles, running or ended, of kind ("" = manual cut).
func (c *chunkControl) handlesOfKindLocked(kind string) int {
	n := 0
	for _, h := range c.cuts {
		if h.kind == kind {
			n++
		}
	}
	return n
}

// runningDetachLocked returns the plain detach that has not ended, or nil.
func (c *chunkControl) runningDetachLocked() *manualCutHandle {
	for _, h := range c.cuts {
		if h.kind == handleKindDetach && h.ended.IsZero() {
			return h
		}
	}
	return nil
}

// startPlainDetach admits an observed plain detach under a handle of its own
// (CutTime r7). One runs at a time: another is refused, naming the running
// one. An ended detach does not hold the running slot; its handle keeps its
// answer beside the new one, and the new one asks the provider again. At detachHandleLimit
// kept handles a new detach is refused and none is removed early. Its window
// starts at admission. A
// running scheduled cut is preempted (its staged uploads are reused by the
// detach's final cut); a running manual cut is never preempted: the detach
// queues behind it, and its sequence rises with each of that cut's completed
// steps and once at that cut's end, then with its own final cut's steps. The
// detach runs in a worker the control owns, bounded only by deadline.
func (c *chunkControl) startPlainDetach(volume string, window time.Duration, deadline time.Time) (*manualCutHandle, error) {
	c.opMu.Lock()
	if c.opClosed {
		c.opMu.Unlock()
		return nil, storage.ErrChunkLayerClosed
	}
	c.retireManualCutsLocked(time.Now())
	if d := c.runningDetachLocked(); d != nil {
		c.opMu.Unlock()
		return nil, &storage.CutBusyError{CutID: d.id, Reason: "detach_in_progress"}
	}
	if c.handlesOfKindLocked(handleKindDetach) >= detachHandleLimit {
		c.opMu.Unlock()
		return nil, &storage.CutBusyError{Reason: "handles_full"}
	}
	var blocker *manualCutHandle
	for _, h := range c.cuts {
		if h.kind != handleKindDetach && h.ended.IsZero() {
			blocker = h
		}
	}
	if c.cuts == nil {
		c.cuts = make(map[string]*manualCutHandle)
	}
	h := &manualCutHandle{id: rand.Text(), volume: volume, kind: handleKindDetach, done: make(chan struct{}), retention: window + manualCutObservationSlack}
	c.cuts[h.id] = h
	c.refuseSyncsLocked()
	c.opAdmissions++
	root := c.opCtx
	c.opMu.Unlock()
	stopDeadline := func() {}
	if !deadline.IsZero() {
		root, stopDeadline = context.WithDeadline(root, deadline)
	}
	ctx, stopWindow := storage.WithCutProgressWindow(root, window)
	// Queued behind a manual cut (CutTime DetachQ), the stop's own window
	// is held: the blocking cuts' steps raise its sequence, and its own
	// no-progress window starts at its actual capture admission
	// (storage.CutCaptureAdmitted), not at a blocker's end.
	if blocker != nil {
		storage.HoldCutProgressWindow(ctx)
	}
	c.opMu.Lock()
	h.ctx = ctx
	c.opMu.Unlock()
	if blocker == nil {
		if p, ok := c.p.(cutPreempter); ok {
			p.PreemptScheduledCapture(volume)
		}
	}
	// Link to a running blocker at admission, so every step it completes
	// after this admission renews the stop; mirrorBlockingCut links later
	// only if the blocker's context is not set yet.
	unlink, linked := func() {}, false
	if blocker != nil {
		c.opMu.Lock()
		bctx := blocker.ctx
		c.opMu.Unlock()
		if bctx != nil {
			unlink, linked = storage.LinkCutProgress(ctx, bctx), true
		}
	}
	mirrored := make(chan struct{})
	go func() {
		defer close(mirrored)
		if blocker != nil {
			c.mirrorBlockingCut(ctx, blocker, unlink, linked)
		}
	}()
	go func() {
		res, err := c.settlePlainDetach(ctx, volume, window)
		if !detachOutcomeUnknown(err) {
			err = storage.CutWindowError(ctx, err)
		}
		stopWindow()
		stopDeadline()
		<-mirrored
		c.opMu.Lock()
		h.detach, h.err, h.ended = res, err, time.Now()
		close(h.done)
		c.opAdmissions--
		c.maybeJoinSnapshotOperationsLocked()
		c.opMu.Unlock()
		if err == nil {
			c.tellSealed(res) // on the worker's confirmed seal, not on a poll: no observer is needed
		}
	}()
	return h, nil
}

// detachReadBacker is the provider's count of completed settlement
// read-backs of a volume's unknown stop outcome.
type detachReadBacker interface {
	DetachReadBacks(volumeID string) uint64
}

// settlePlainDetach runs the plain detach and, while its outcome is unknown
// (a lost publish answer), settles it on the same handle by running it
// again: the provider's seal replay or read-back, inside the detach's
// no-progress window (CutTime r8b Settle/SettleStall). Each read-back the
// provider completes is reported as one completed step, which both renews
// the window and raises the handle's sequence; a read-back that does not
// complete reports nothing. It answers outcome_unknown, typed, only when
// that settlement makes no progress for the window.
func (c *chunkControl) settlePlainDetach(ctx context.Context, volume string, window time.Duration) (ChunkDetachResponse, error) {
	rb, _ := c.p.(detachReadBacker)
	readBacks := func() uint64 {
		if rb == nil {
			return 0
		}
		return rb.DetachReadBacks(volume)
	}
	seen := readBacks()
	backoff, ceiling := 50*time.Millisecond, min(time.Second, max(window/4, 10*time.Millisecond))
	for {
		res, err := c.DetachPlain(ctx, volume)
		if !detachOutcomeUnknown(err) {
			return res, err
		}
		if n := readBacks(); n > seen {
			seen = n
			storage.MirrorCutStep(ctx)
		}
		select {
		case <-ctx.Done():
			return res, err
		case <-time.After(min(backoff, ceiling)):
		}
		if n := readBacks(); n > seen {
			seen = n
			storage.MirrorCutStep(ctx)
		}
		backoff = min(2*backoff, ceiling)
	}
}

// detachOutcomeUnknown reports whether err leaves a detach's outcome unknown.
func detachOutcomeUnknown(err error) bool {
	if err == nil {
		return false
	}
	_, code, _ := chunkErrorCode(err)
	return code == chunkstore.CodeOutcomeUnknown
}

// mirrorBlockingCut links the detach's window to the manual cut it is
// queued behind (the capture owner): each step that cut completes from now
// on also renews the detach and raises its sequence; steps before the link
// are not credited. At that cut's end, whichever outcome, the link is
// removed and the end counts as one step. The detach's own cancellation
// removes it too.
// mirrorBlockingCut mirrors the manual cut a queued stop waits behind: its
// steps after the link, plus one at its end, raise the stop's sequence.
// No manual cut starts while the stop is live (detach priority, CutTime
// r8d), so the stop is admitted next; its own window starts at that capture
// admission (storage.CutCaptureAdmitted).
func (c *chunkControl) mirrorBlockingCut(ctx context.Context, blocker *manualCutHandle, unlink func(), linked bool) {
	tick := time.NewTicker(mirrorPoll)
	defer tick.Stop()
	for {
		if !linked {
			c.opMu.Lock()
			bctx := blocker.ctx
			c.opMu.Unlock()
			if bctx != nil {
				unlink, linked = storage.LinkCutProgress(ctx, bctx), true
			}
		}
		select {
		case <-blocker.done:
			unlink()
			storage.MirrorCutStep(ctx) // the blocking cut's end, whichever outcome
			return
		case <-ctx.Done():
			unlink()
			return
		case <-tick.C:
		}
	}
}
