package storage

import "time"

// CurrentCutStatus is an in-memory observation, never authority or a progress
// guarantee. StartedAt is when this phase began; Attempt is local to this layer.
type CurrentCutStatus struct {
	AttemptStartedAt time.Time `json:"attempt_started_at"` // start of the whole attempt, unchanged across phase visits
	Phase            string    `json:"phase"`              // current pipeline phase
	StartedAt        time.Time `json:"started_at"`         // UTC start of the current phase visit
	Attempt          uint64    `json:"attempt"`            // attachment-local attempt identity, including failed attempts
}

func (l *chunkLayerImpl) startCutStatus() {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	l.cutAttempt++
	now := time.Now().UTC()
	l.currentCut = &CurrentCutStatus{Phase: "admit", StartedAt: now, AttemptStartedAt: now, Attempt: l.cutAttempt}
}
func (l *chunkLayerImpl) clearCutStatus() {
	l.stMu.Lock()
	l.currentCut = nil
	l.stMu.Unlock()
}
func (l *chunkLayerImpl) cutPhase(phase string) string {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if l.currentCut == nil {
		return ""
	}
	previous := l.currentCut.Phase
	if previous != phase {
		l.currentCut.Phase = phase
		l.currentCut.StartedAt = time.Now().UTC()
	}
	return previous
}
