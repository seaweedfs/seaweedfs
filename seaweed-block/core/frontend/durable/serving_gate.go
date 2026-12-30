package durable

import (
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// ServingGate says if a volume serves now, and keeps it so while a frontend
// gives it to another host. It has no state of its own: it reads the volume's.
type ServingGate struct {
	p        *DurableProvider
	volumeID string
	// Fault, if set, is closed by a disk fault before the store says that it
	// has stopped.
	Fault *frontend.FaultGate
}

func (p *DurableProvider) ServingGate(volumeID string) *ServingGate {
	return &ServingGate{p: p, volumeID: volumeID}
}

// Serves is false from the moment a detach stops the volume's I/O until it is
// proved that the detach did not happen and the I/O goes on, and after a fence.
func (g *ServingGate) Serves() bool {
	g.p.mu.Lock()
	h := g.p.volumes[g.volumeID]
	serves := !g.p.closed && h != nil && !h.fenced()
	g.p.mu.Unlock()
	return serves && !g.Fault.Closed() && h.backend.AdmitsIO() == nil
}

// Faulted: the volume's local store has stopped after an I/O error. It does not
// go on in this process.
func (g *ServingGate) Faulted() bool {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	h := g.p.volumes[g.volumeID]
	if h == nil {
		return false
	}
	s, ok := h.storage.(interface{ Stopped() error })
	return ok && s.Stopped() != nil
}

// fenced: the caller holds p.mu.
func (h *volHandle) fenced() bool {
	return h.runtimeFenced || (h.chunk != nil && h.chunk.Fenced())
}

// Hold keeps every detach, settlement and recovery of the volume waiting until
// release. It does not wait itself. frontend.ErrNotReady: one of them is at
// work, or the outcome of a detach is not known yet. frontend.ErrBackendClosed:
// the volume is detached, fenced or closed, or its disk failed.
func (g *ServingGate) Hold() (release func(), err error) {
	p := g.p
	p.mu.Lock()
	h := p.volumes[g.volumeID]
	if p.closed || h == nil || g.Fault.Closed() {
		p.mu.Unlock()
		return nil, frontend.ErrBackendClosed
	}
	fenced := h.fenced()
	p.inflight.Add(1) // Close waits for the release
	p.mu.Unlock()
	if !h.attachMu.TryLock() {
		p.inflight.Done()
		return nil, frontend.ErrNotReady
	}
	release = func() {
		h.attachMu.Unlock()
		p.inflight.Done()
	}
	switch {
	case h.chunkDetach && h.settling:
		err = fmt.Errorf("%w: %w", frontend.ErrNotReady, ErrDetachOutcomeUnknown)
	case h.chunkDetach || fenced:
		err = frontend.ErrBackendClosed
	case !g.Serves():
		err = frontend.ErrNotReady
	default:
		return release, nil
	}
	release()
	return nil, err
}
