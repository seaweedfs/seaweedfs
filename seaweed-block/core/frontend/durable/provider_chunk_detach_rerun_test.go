package durable_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A detach whose CAS reply was lost settles as aborted (its session aborted
// on HEAD) and the volume serves again. The next detach request then
// completes on the same holder: the aborted detach is never proposed again,
// and the new one commits what the first uploaded without sending it again.
func TestADetachAfterAnAbortedDetachCompletesWithoutSendingItsChunksAgain(t *testing.T) {
	remote, p, _ := detachFixture(t)
	remote.set(func(r *faultRemote) { r.casMode = "lost" })
	if _, _, err := p.DetachVolume(context.Background(), "v1"); !errors.Is(err, durable.ErrDetachAborted) {
		t.Fatalf("setup: detach with a lost, unapplied CAS: %v; want ErrDetachAborted", err)
	}
	before := remote.fixture.Blobs.Puts()
	r, _, err := p.DetachVolume(context.Background(), "v1")
	if err != nil {
		t.Fatalf("the detach after an aborted one: %v", err)
	}
	if head := layoutHead(t, remote.fixture); head.State != layout.StateDetached {
		t.Fatalf("HEAD after the second detach: %q; want detached", head.State)
	}
	if !bytesEqual(layoutHeadBlock(t, remote.fixture, 2), block(2)) {
		t.Fatal("the second detach lost the block the first one uploaded")
	}
	// Its root and segment are new objects; the chunk is not sent again.
	if sent := remote.fixture.Blobs.Puts() - before; sent > 2 {
		t.Fatalf("the second detach sent %d objects; want at most its root and segment (2)", sent)
	}
	_ = r
}
