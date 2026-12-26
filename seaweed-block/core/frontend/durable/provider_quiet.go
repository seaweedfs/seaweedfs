package durable

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// quietVolume reports a named volume's quiet opening: its layer's head
// position equals its remote position and the position at its attach
// (storage.ChunkQuiet). While it holds, no NEW automatic attempt is
// admitted (cut, scheduled take, retention); an attempt admitted before
// finishes. Commands, the opening's own writes and settlements are not
// automatic. Not quiet unless the volume is named and the layer reads both
// equalities true.
func (p *DurableProvider) quietVolume(volumeID string, layer storage.ChunkLayer) bool {
	p.mu.Lock()
	h := p.volumes[volumeID]
	named := h != nil && h.born
	p.mu.Unlock()
	q, ok := layer.(storage.ChunkQuiet)
	return named && ok && q.Quiet()
}

type quietPassKey struct{}

// QuietPass reports that ctx is a maintenance pass of a quiet volume (the
// timer's, a kick's or a probe's): its retention (an automatic record
// write) is not admitted; its cleaning runs.
func QuietPass(ctx context.Context) bool {
	quiet, _ := ctx.Value(quietPassKey{}).(bool)
	return quiet
}
