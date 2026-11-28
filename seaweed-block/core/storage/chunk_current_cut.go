package storage

import "time"

// CurrentCutStatus is an in-memory observation, never authority or a progress
// guarantee. StartedAt is when this phase began; Attempt is local to this layer.
type CurrentCutStatus struct {
	Phase     string    `json:"phase"`
	StartedAt time.Time `json:"started_at"`
	Attempt   uint64    `json:"attempt"`
}

func (l *chunkLayerImpl) startCutStatus() {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	l.cutAttempt++
	l.currentCut = &CurrentCutStatus{Phase: "admit", StartedAt: time.Now().UTC(), Attempt: l.cutAttempt}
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
