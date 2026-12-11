package durable_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// pacingCounter is a chunk budget that admits every cut and counts the
// bytes the upload pacing is asked for; while refuse is set, the pacing
// refuses with it.
type pacingCounter struct {
	mu     sync.Mutex
	paced  int
	refuse error
}

func (b *pacingCounter) Admit(context.Context, int64, func(error)) (uint64, error) { return 1, nil }
func (b *pacingCounter) ReserveCOW(uint64, int64) error                            { return nil }
func (b *pacingCounter) Release(uint64)                                            {}
func (b *pacingCounter) WaitUpload(_ context.Context, n int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.refuse != nil {
		return b.refuse
	}
	b.paced += n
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

// A pacing refusal on the layout path sends no chunk: the create is not
// made, and the cut fails with the limiter's cause under its own name.
func TestUploadPacingRefusalSendsNoChunk(t *testing.T) {
	ctx := context.Background()
	fixture := newLayoutCase(t, pcBlocks, pcChunkBlocks)
	errRefused := errors.New("limiter refused")
	budget := &pacingCounter{}
	p := fixture.provider(t, t.TempDir(), v1View(), "s/r1", func(cfg *durable.ProviderConfig) {
		cfg.ChunkBudget = budget
		// The persistent pacing refusal retries until the silence window;
		// its cause and zero-upload assertion do not need five real minutes.
		cfg.ChunkCutTimeout = time.Second
	})
	s := openRecovered(t, p)
	if _, err := s.Write(1, block(0x6B)); err != nil {
		t.Fatal(err)
	}
	chunks := func() int {
		fixture.blobs.Lock()
		defer fixture.blobs.Unlock()
		n := 0
		for _, b := range fixture.blobs.blobs {
			if len(b) == pcChunkBlocks*4096 {
				n++
			}
		}
		return n
	}
	before := chunks()
	budget.mu.Lock()
	budget.refuse = errRefused
	budget.mu.Unlock()
	_, err := p.CaptureVolume(ctx, "v1")
	if !errors.Is(err, errRefused) || !strings.Contains(err.Error(), "hostlimit: upload pacing before put ") {
		t.Fatalf("refused cut: %v; want the limiter's cause under the pacing name", err)
	}
	if got := chunks() - before; got != 0 {
		t.Fatalf("a refused pacing sent %d chunks, want 0", got)
	}
	// Control: the same cut publishes the chunk once the pacing admits it.
	budget.mu.Lock()
	budget.refuse = nil
	budget.mu.Unlock()
	if _, err := p.CaptureVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if got := chunks() - before; got != 1 {
		t.Fatalf("the admitted cut sent %d chunks, want 1", got)
	}
}
