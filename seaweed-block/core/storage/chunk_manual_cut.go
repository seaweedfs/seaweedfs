package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

// CutBusyError identifies the current capture owner, or a full handle table.
// Neither refusal admits work or evicts an earlier answer.
type CutBusyError struct {
	CutID  string
	Reason string
}

func (e *CutBusyError) Error() string {
	return fmt.Sprintf("storage: cut_busy: %s (%s)", e.Reason, e.CutID)
}

// captureMutex publishes the lock's identity atomically with its ownership.
// A failed manual admission can therefore name the holder without a gap
// between acquiring a mutex and recording its owner. Internal callers wait
// as before; only a manual caller uses tryManual.
type captureMutex struct {
	mu      sync.Mutex
	changed *sync.Cond
	held    bool
	id      string
	// preempt cancels the holder when it is a scheduled cut (CutTime r7: a
	// plain detach preempts it); nil for any other holder. Cleared on unlock.
	preempt context.CancelCauseFunc
}

func (m *captureMutex) Lock() {
	m.mu.Lock()
	if m.changed == nil {
		m.changed = sync.NewCond(&m.mu)
	}
	for m.held {
		m.changed.Wait()
	}
	m.held = true
	m.id = rand.Text()
	m.mu.Unlock()
}
func (m *captureMutex) TryLock() bool { ok, _ := m.tryManual(""); return ok }
func (m *captureMutex) tryManual(id string) (bool, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held {
		return false, m.id
	}
	if id == "" {
		id = rand.Text()
	}
	m.held = true
	m.id = id
	return true, id
}
func (m *captureMutex) Unlock() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.held {
		panic("storage: unlock of free capture mutex")
	}
	m.held = false
	m.id = ""
	m.preempt = nil
	if m.changed != nil {
		m.changed.Broadcast()
	}
}

// AdmitManualChunkCut reserves the capture lock without waiting. Its returned
// function must be invoked exactly once, also on cancellation, to join and
// release the reservation. Scheduled cuts use their existing waiting path.
func AdmitManualChunkCut(ctx context.Context, layer ChunkLayer, id string) (func(context.Context) (ChunkCutResult, error), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l, ok := layer.(*chunkLayerImpl)
	if !ok {
		return nil, errors.New("storage: manual cut admission unsupported")
	}
	if id == "" {
		return nil, errors.New("storage: manual cut requires an identity")
	}
	if ok, running := l.capMu.tryManual(id); !ok {
		return nil, &CutBusyError{CutID: running, Reason: "capture_held"}
	}
	return func(ctx context.Context) (ChunkCutResult, error) {
		defer l.unlockCap()
		ctx, stop := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
		defer stop()
		if err := ctx.Err(); err != nil {
			return ChunkCutResult{}, CutWindowError(ctx, err)
		}
		return l.captureManualCut(ctx)
	}, nil
}

// The capture reservation stays owned while an uncertain publication is
// settled. Retrying the same pending proposal cannot create a second cut.
func (l *chunkLayerImpl) captureManualCut(ctx context.Context) (ChunkCutResult, error) {
	done, err := l.register()
	if err != nil {
		return ChunkCutResult{}, err
	}
	defer done()
	ctx, cancel := l.opCtx(ctx)
	defer cancel()
	l.stMu.Lock()
	inherited := l.pending != nil
	l.stMu.Unlock()
	definiteFence := func(err error) bool {
		return errors.Is(err, errChunkLayerFenced) && !errors.Is(err, errChunkCASOutcomeUnknown)
	}
	invocation := new(cutInvocation)
	var r ChunkCutResult
	if inherited {
		err = l.resolvePending(ctx)
		if err == nil {
			reportCompletedCutStep(ctx) // SettleInherited is one completed step.
		}
	}
	if err == nil {
		r, err = l.captureInvocationLocked(ctx, false, invocation)
	}
	for err != nil {
		if definiteFence(err) {
			return r, err
		}
		l.stMu.Lock()
		if l.pending == nil {
			l.stMu.Unlock()
			return r, CutWindowError(ctx, err)
		}
		proposal, base := copyHead(*l.pending), l.pendingBase
		own := l.pendingInvocation == invocation
		changes, marked, result := l.pendingChanges, l.pendingMarked, l.pendingCut
		l.stMu.Unlock()
		if ctx.Err() != nil {
			// Do not wrap the stalled cause: publication may already have landed.
			return ChunkCutResult{}, fmt.Errorf("%w: manual cut settlement stopped: %v", errChunkCASOutcomeUnknown, context.Cause(ctx))
		}
		var completedRead func()
		if own {
			completedRead = func() { reportCompletedCutStep(ctx) }
		}
		err = l.resolvePendingWithProgress(ctx, completedRead)
		if err == nil {
			if !own {
				reportCompletedCutStep(ctx) // settled inherited work, not our result
			}
			l.stMu.Lock()
			head := l.wholeHeadLocked()
			landed := proposalLanded(head, proposal, base.Gen, changes, marked)
			result.Head = l.resultHead(head)
			l.stMu.Unlock()
			if landed && own {
				return result, nil
			}
			// Recovery of an inherited proposal is not this invocation's cut.
			// Take our own barrier even when that earlier publication landed.
			r, err = l.captureInvocationLocked(ctx, false, invocation)
			continue
		}
		if definiteFence(err) {
			return ChunkCutResult{}, err
		}
		// Failed reads do not renew the window. Avoid a hot retry loop when
		// an unavailable remote answers immediately rather than timing out.
		timer := time.NewTimer(chunkHeadSettleTime)
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	return r, nil
}
