package durable

import "github.com/seaweedfs/seaweed-block/core/storage"

// PreemptScheduledCapture requests the cancellation of volumeID's scheduled
// capture (a timer cut or a scheduled snapshot), if one holds its capture
// lock, and reports whether it did; it never waits for the release (CutTime
// r7: a plain detach preempts a scheduled cut, never a manual one). Its
// completed uploads stay staged and the detach's final cut reuses them.
func (p *DurableProvider) PreemptScheduledCapture(volumeID string) bool {
	layer, err := p.chunkLayer(volumeID)
	if err != nil {
		return false
	}
	return storage.PreemptScheduledCapture(layer)
}

// DetachReadBacks reports how many read-backs the settlement of volumeID's
// unknown stop outcome has completed (CutTime r8b Settle). A plain detach
// waiting on that settlement reports each new one as a completed step, so
// one report both renews its window and raises its sequence.
func (p *DurableProvider) DetachReadBacks(volumeID string) uint64 {
	p.mu.Lock()
	h, ok := p.volumes[volumeID]
	p.mu.Unlock()
	if !ok {
		return 0
	}
	return h.readBacks.Load()
}
