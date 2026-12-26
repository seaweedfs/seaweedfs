package durable

import (
	"context"
	"errors"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// StopCutVerdict says what a graceful stop's final cut did for the writes
// this holder acknowledged (Block 1.2).
type StopCutVerdict int

const (
	// StopCutCovered: every acknowledged write is covered by a committed
	// image of the record (this cut committed it, or an earlier one had: a
	// no-op is coverage too; no extra write is required).
	StopCutCovered StopCutVerdict = iota
	// StopCutNotCommitted: PROVED: the final commit was never issued, or the
	// store refused it. No image of this stop is in the record; its
	// generation may still have moved (the cut's session may have opened).
	StopCutNotCommitted
	// StopCutOutcomeUnknown: the final commit was issued and its outcome is
	// not known: it may have landed, or may land later. An unchanged record
	// does not prove an abort.
	StopCutOutcomeUnknown
)

// StopCutVolume is a graceful stop's final cut: THE ORDINARY CUT (not a
// detach: the record stays Live and names this holder), run once, after the
// caller closed guest admission. It first joins the volume's periodic owner
// (the timer, the schedule, the maintenance), so it is the only cut; ctx is
// the stop's limit.
//
// The verdict never guesses. Covered: the cut returned (a no-op is coverage:
// nothing acknowledged was left outside a committed image). Otherwise the
// layer's own classification decides: an error that carries
// storage.ErrChunkCASOutcomeUnknown means the commit was ISSUED and is not
// resolved (it may have landed; an unchanged record proves nothing):
// outcome unknown. Any other error is not committed, PROVED: the commit was
// never issued, or the store refused it.
func (p *DurableProvider) StopCutVolume(ctx context.Context, volumeID string) (StopCutVerdict, storage.ChunkCutResult, error) {
	h, layer, err := p.chunkHandle(volumeID)
	if err != nil {
		return StopCutNotCommitted, storage.ChunkCutResult{}, err // no attached layer: nothing was issued
	}
	p.stopChunkLoop(h)
	r, err := layer.Cut(ctx)
	switch {
	case err == nil:
		return StopCutCovered, r, nil
	case errors.Is(err, storage.ErrChunkCASOutcomeUnknown):
		return StopCutOutcomeUnknown, r, err
	}
	return StopCutNotCommitted, r, err
}
