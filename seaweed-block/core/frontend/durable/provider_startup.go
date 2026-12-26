package durable

import (
	"errors"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// ChunkStartupUpdates wakes the process owner when a startup wait ends. It is
// not an event queue: the owner must read ChunkStartupOutcome for its volume.
// INV-WS-STARTUP-RETRY-001 keeps stale recoveries from terminating a newer one.
func (p *DurableProvider) ChunkStartupUpdates() <-chan struct{} { return p.startupUpdates }

// ChunkStartupOutcome is a latched, generation-bound startup failure. A new
// recovery or Close invalidates it; reading it does not consume it. It grants
// no assignment and makes no claim about whether this holder was superseded.
func (p *DurableProvider) ChunkStartupOutcome(volumeID string) (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	if p.closed || h == nil || h.startupEnded == 0 || h.startupEnded != h.recoverGen {
		return 0, false
	}
	return h.startupEnded, true
}

// ChunkStartupSuperseded reports only a proven foreign-holder claim refusal
// for this exact recovery. Selection still rechecks gen under the provider lock.
func (p *DurableProvider) ChunkStartupSuperseded(volumeID string, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && gen != 0 && h.recoverGen == gen && h.startupEnded == gen && h.startupSuperseded
}

// ChunkStartupIdentityRefused reports a definite VOLUME/HEAD identity mismatch
// for this recovery only. The process must not retry the same launcher value.
func (p *DurableProvider) ChunkStartupIdentityRefused(volumeID string, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && gen != 0 && h.recoverGen == gen && h.startupEnded == gen && h.startupIdentityRefused
}

// ChunkStartupNewerVersion reports that this recovery's startup ended on a
// HEAD written by a newer version: no restart of this binary can read it.
func (p *DurableProvider) ChunkStartupNewerVersion(volumeID string, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && gen != 0 && h.recoverGen == gen && h.startupEnded == gen && h.startupNewerVersion
}

// ChunkStartupOpeningStopped reports that the ended startup gen stopped on
// this process's opening write refused or unanswered (ErrOpeningStopped).
func (p *DurableProvider) ChunkStartupOpeningStopped(volumeID string, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && gen != 0 && h.recoverGen == gen && h.startupEnded == gen && h.startupOpeningStopped
}

func (p *DurableProvider) endChunkStartup(h *volHandle, gen uint64, cause error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || gen != h.recoverGen || h.startupEnded != 0 {
		return
	}
	h.startupEnded = gen
	h.startupSuperseded = errors.Is(cause, errChunkForeignClaim)
	h.startupIdentityRefused = errors.Is(cause, layout.ErrIdentity)
	h.startupNewerVersion = errors.Is(cause, layout.ErrHeadNewerVersion)
	h.startupOpeningStopped = errors.Is(cause, ErrOpeningStopped)
	h.startupNamedRefused = errors.Is(cause, ErrNamedOpeningRefused)
	h.startupCure = ""
	switch {
	case errors.Is(cause, layout.ErrStaleLocalRoot):
		h.startupCure = layout.StaleLocalRootCure
	case errors.Is(cause, layout.ErrMissingLocalRoot):
		h.startupCure = layout.MissingLocalRootCure
	case errors.Is(cause, ErrChunkStaleLocalRoot):
		h.startupCure = ChunkStaleLocalRootCure
	}
	select {
	case p.startupUpdates <- struct{}{}:
	default:
	}
}

// ChunkStaleLocalRootCure is the operator's cure of a stale local root. Like
// layout.StaleLocalRootCure it never advises clearing the root.
const ChunkStaleLocalRootCure = "the local root may hold acknowledged writes the published image lacks: do not delete it; with its process stopped, move it aside under a new name, report it, and start again to attach fresh from HEAD"

// ChunkStartupCure is the operator's cure of this exact recovery's startup
// end ("" when none), for the process's final exit line.
func (p *DurableProvider) ChunkStartupCure(volumeID string, gen uint64) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	if p.closed || h == nil || gen == 0 || h.recoverGen != gen || h.startupEnded != gen {
		return ""
	}
	return h.startupCure
}

// ChooseChunkStartupExit validates and selects an outcome in one provider-lock
// section, so recovery cannot change generation between observation and choice.
// choose must only latch the process outcome; it must not block or call back
// into the provider. No remote work or resource cleanup belongs in this call.
func (p *DurableProvider) ChooseChunkStartupExit(volumeID string, gen uint64, choose func()) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	if p.closed || h == nil || h.startupEnded != gen || gen == 0 || h.recoverGen != gen {
		return false
	}
	choose()
	return true
}

// ChunkFenceWatchInterval bounds how long after a runtime fence the backend
// reports not operational and the process owner is woken. I/O is refused
// from the fence itself (readyCheck reads the layer's latched flag).
const ChunkFenceWatchInterval = 50 * time.Millisecond

// watchChunkFence waits for the attached layer to fence after startup (its
// publication found HEAD owned by another holder or epoch: the layer latches
// fenced only on supersede or owner change, never on a clean detach), then
// latches the backend not operational with that evidence and marks the
// volume runtime-fenced (INV-FE-PRIMARY-READY-OPERATIONAL-001). It ends when
// the provider closes or the layer is no longer this volume's; Close joins it
// through p.inflight (counted when it starts) after cancelling closeCtx.
func (p *DurableProvider) watchChunkFence(volumeID string, h *volHandle, layer storage.ChunkLayer) {
	defer p.inflight.Done()
	t := time.NewTicker(ChunkFenceWatchInterval)
	defer t.Stop()
	for {
		select {
		case <-p.closeCtx.Done():
			return
		case <-t.C:
		}
		p.mu.Lock()
		current := !p.closed && p.volumes[volumeID] == h && h.chunk == layer
		lost := h.bindingLost
		p.mu.Unlock()
		if !current {
			return
		}
		// A loss only the background settler saw ends the process as a
		// run-time fence does (its binding is lost; guest admission closed).
		if !layer.Fenced() && (lost == nil || lost() == nil) {
			continue
		}
		h.backend.SetOperational(false, "chunk layer fenced after startup: HEAD has another publication owner")
		p.mu.Lock()
		if !p.closed && p.volumes[volumeID] == h && h.chunk == layer {
			h.runtimeFenced = true
			select {
			case p.fenceUpdates <- struct{}{}:
			default:
			}
		}
		p.mu.Unlock()
		return
	}
}

// ChunkRuntimeFenceUpdates wakes the process owner when a volume's attached
// layer fenced after startup; read ChunkRuntimeFenced for the volume.
func (p *DurableProvider) ChunkRuntimeFenceUpdates() <-chan struct{} { return p.fenceUpdates }

// ChunkRuntimeFenced reports a latched runtime fence of the volume's
// attached layer (HEAD has another publication owner).
func (p *DurableProvider) ChunkRuntimeFenced(volumeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && h.runtimeFenced
}

// ChunkStartupNamedRefused reports that the ended startup gen met a named
// volume's final opening refusal (ErrNamedOpeningRefused).
func (p *DurableProvider) ChunkStartupNamedRefused(volumeID string, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	return !p.closed && h != nil && gen != 0 && h.recoverGen == gen && h.startupEnded == gen && h.startupNamedRefused
}
