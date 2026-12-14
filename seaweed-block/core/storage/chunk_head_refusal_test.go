package storage

import (
	"context"
	"errors"
	"testing"
)

type refusingHeadRemote struct {
	*fakeChunkRemote
	refuse bool
}

func (r *refusingHeadRemote) CASHead(ctx context.Context, expected chunkHeadVersion, next chunkHead) (uint64, error) {
	if r.refuse {
		return 0, errChunkHeadWriteRefused
	}
	return r.fakeChunkRemote.CASHead(ctx, expected, next)
}
func (r *refusingHeadRemote) CASHeadDelta(ctx context.Context, expected chunkHeadVersion, next chunkHead, changes map[uint64]*chunkRef) (uint64, error) {
	if r.refuse {
		return 0, errChunkHeadWriteRefused
	}
	return r.fakeChunkRemote.CASHeadDelta(ctx, expected, next, changes)
}

func TestARefusedReproposalDoesNotSettleAnEarlierUnknownWrite(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	f := newFakeChunkRemote()
	r := &refusingHeadRemote{fakeChunkRemote: f}
	layer := mustAttach(t, s, r, ctConfig(1))
	newWriteLog().write(t, s, 2, 0x72)
	f.casModes = []fakeCASMode{casUnknownNotApplied}
	if _, err := layer.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
		t.Fatalf("setup did not leave an uncertain publication: %v", err)
	}
	r.refuse = true
	if _, err := layer.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) || !layer.Stats().PendingUnresolved {
		t.Fatalf("a refused retry cannot settle the earlier write: %v; pending=%t", err, layer.Stats().PendingUnresolved)
	}
}

func TestARefusedConfirmationReadDoesNotUnpublishTheSuccessfulWrite(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	f := newFakeChunkRemote()
	layer := mustAttach(t, s, f, ctConfig(1))
	newWriteLog().write(t, s, 2, 0x73)
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errChunkHeadWriteRefused }
	if _, err := layer.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) || !layer.Stats().PendingUnresolved {
		t.Fatalf("the write may be published despite the read refusal: %v; pending=%t", err, layer.Stats().PendingUnresolved)
	}
	if layer.RemoteLSN() != 0 {
		t.Fatal("an unconfirmed publication advanced the acknowledged frontier")
	}
}
