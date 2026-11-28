package durable_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// pacingCounter is a chunk budget that admits every cut and counts the
// bytes the upload pacing is asked for.
type pacingCounter struct {
	mu    sync.Mutex
	paced int
}

func (b *pacingCounter) Admit(context.Context, int64, func(error)) (uint64, error) { return 1, nil }
func (b *pacingCounter) ReserveCOW(uint64, int64) error                            { return nil }
func (b *pacingCounter) Release(uint64)                                            {}
func (b *pacingCounter) WaitUpload(_ context.Context, n int) error {
	b.mu.Lock()
	b.paced += n
	b.mu.Unlock()
	return nil
}

func (b *pacingCounter) take() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := b.paced
	b.paced = 0
	return n
}

// failFirstCAS is the layout remote whose first HEAD CAS fails after the
// cut's chunks are stored; every other method is the layout remote's own.
type failFirstCAS struct {
	*chunkstore.LayoutRemote
	failed bool
}

func (r *failFirstCAS) CASHead(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) (uint64, error) {
	if !r.failed {
		r.failed = true
		return 0, errors.New("injected HEAD CAS failure")
	}
	return r.LayoutRemote.CASHead(ctx, e, n)
}

// A cut paces only the bytes it sends. After a cut whose CAS failed, the
// holder restarts; its first cut uploads the same chunk again and finds the
// object the failed cut stored, so it is paced nothing for it.
func TestUploadPacingChargesOnlySentBytes(t *testing.T) {
	ctx := context.Background()
	fixture := newLayoutCase(t, pcBlocks, pcChunkBlocks)
	root := t.TempDir()
	budget := &pacingCounter{}
	configure := func(failCAS bool) func(*durable.ProviderConfig) {
		return func(cfg *durable.ProviderConfig) {
			cfg.ChunkBudget = budget
			cfg.ChunkLayoutRemoteFor = func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				inner, err := chunkstore.NewLayoutRemote(fixture.cat, fixture.ref, me)
				if err != nil {
					return nil, err
				}
				return &failFirstCAS{LayoutRemote: inner, failed: !failCAS}, nil
			}
		}
	}
	a := fixture.provider(t, root, v1View(), "s/r1", configure(true))
	s := openRecovered(t, a)
	if _, err := s.Write(1, block(0x5A)); err != nil {
		t.Fatal(err)
	}
	budget.take() // anything the attach sent
	if _, err := a.CaptureVolume(ctx, "v1"); err == nil {
		t.Fatal("setup: the cut whose CAS failed published")
	}
	if got := budget.take(); got < pcChunkBlocks*4096 {
		t.Fatalf("setup: the failed cut was paced %d bytes, want at least one chunk (%d)", got, pcChunkBlocks*4096)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	b := fixture.provider(t, root, v1View(), "s/r1", configure(false))
	openRecovered(t, b)
	budget.take()
	if _, err := b.CaptureVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if got := budget.take(); got >= pcChunkBlocks*4096 {
		t.Errorf("the cut after the restart was paced %d bytes for a chunk already stored, want less than one chunk (%d)", got, pcChunkBlocks*4096)
	}
	if !bytes.Equal(fixture.block(t, 1), block(0x5A)) {
		t.Fatal("the published HEAD lost the write")
	}
}
