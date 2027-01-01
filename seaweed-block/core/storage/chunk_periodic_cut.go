package storage

import "context"

// ChunkPeriodicCutter is the chunk layer's cut for a periodic timer. The
// timer decides a cut is due from the last successful cut it saw; another
// cut (explicit, snapshot, detach, no-op) may still be running then and
// complete before this one gets the capture lock. That cut restarted the
// timer, so the due cut is not taken.
type ChunkPeriodicCutter interface {
	// CutUnlessCutSince cuts unless a cut succeeded since the timer decided
	// (CutSeq is no longer seq, the CutSeq it decided on); skipped reports
	// that it did not cut. Cuts are ordered by CutSeq, never by their wall
	// stamps.
	CutUnlessCutSince(ctx context.Context, seq uint64) (r ChunkCutResult, skipped bool, err error)
}

var _ ChunkPeriodicCutter = (*chunkLayerImpl)(nil)

func (l *chunkLayerImpl) CutUnlessCutSince(ctx context.Context, seq uint64) (chunkCutResult, bool, error) {
	ctx, stop := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
	defer stop()
	ctx, endPreempt := preemptibleCapture(ctx)
	defer endPreempt()
	if err := l.lockPrecopy(ctx); err != nil {
		return chunkCutResult{}, false, CutWindowError(ctx, err)
	}
	defer l.unlockCap() // delivers the cut's OnPublishSettled report after the lock
	l.stMu.Lock()
	cur := l.stats.CutSeq
	l.stMu.Unlock()
	if cur != seq {
		return chunkCutResult{}, true, nil
	}
	r, err := l.captureLocked(ctx, false)
	return r, false, err
}

// ChunkStagedDiscarder yields stalled uploads to cleaning. A pending publication
// is never discarded, and progress made by another cut invalidates the request.
type ChunkStagedDiscarder interface {
	DiscardStagedIfUnchanged(staged, seq uint64) bool
}

// ChunkSessionKeeper is a remote whose cleaning never waits for a session
// (an object-named volume): its sessions are never yielded to cleaning.
type ChunkSessionKeeper interface {
	SessionsNeedNoYield() bool
}

func (l *chunkLayerImpl) DiscardStagedIfUnchanged(staged, seq uint64) bool {
	if k, ok := l.remote.(ChunkSessionKeeper); ok && k.SessionsNeedNoYield() {
		return false
	}
	if !l.capMu.TryLock() {
		return false
	}
	defer l.unlockCap()
	l.stMu.Lock()
	safe := !l.closed && l.pending == nil && !l.fenced && l.detached == nil && l.stats.StagedChunks == staged && l.stats.CutSeq == seq
	l.stMu.Unlock()
	if !safe {
		return false
	}
	l.discardStaged()
	return true
}
