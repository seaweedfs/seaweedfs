package durable

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// lostThenRefusedFiler: once armed, the next HEAD update gets no answer (not
// applied) and the one after it is refused (not applied): a resend refused
// while the record has not moved.
type lostThenRefusedFiler struct {
	*chunkstore.MemFiler
	armed atomic.Bool
	n     atomic.Int64
}

func (f *lostThenRefusedFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.armed.Load() && isRecordEntry(dir, e.GetName()) {
		switch f.n.Add(1) {
		case 1:
			return errors.New("connection reset: no answer")
		case 2:
			return chunkstore.ErrPrecondition
		}
	}
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// A resend refused while the record
// has not moved ends the binding (a stated limit: guest writes are refused
// from then on); a fresh start of the same copy opens through the opening
// routine and serves, its acknowledged data intact.
func TestBlock12RefusedResendThenAFreshStartServes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &lostThenRefusedFiler{MemFiler: chunkstore.NewMemFiler()}
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/r9")
	if err != nil {
		t.Fatal(err)
	}
	// A named volume: the record binding (and its settler) is a named
	// record's; a volume without a name keeps the public line's writer.
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	root := t.TempDir()
	kz := &kzLayout{cat: cat, ref: ref, blobs: b}
	openNamedAtCurrent := func(p *DurableProvider) error {
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			return err
		}
		return p.OpenAt(ctx, "v1", layout.At{VolumeID: h.VolumeID, Gen: h.Gen})
	}
	p := kzProviderAt(t, root, kz, "r1", 0) // no master: OpenAt takes its line from the record
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := openNamedAtCurrent(p); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x7a}, 4096)
	if _, err := p.Backend("v1").Write(ctx, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(ctx); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	_, _ = p.CutVolume(ctx, "v1", 0) // the begin's answer is lost; the settler's resend is refused: the binding ends
	p.mu.Lock()
	lost := p.volumes["v1"].bindingLost
	p.mu.Unlock()
	wctx, wcancel := context.WithTimeout(ctx, 20*time.Second)
	defer wcancel()
	if err := waits.Poll(wctx, "the refused resend ends the binding", 20*time.Millisecond, func(context.Context) (bool, error) {
		return lost != nil && lost() != nil, nil
	}); err != nil {
		t.Fatalf("%v (armed HEAD updates: %d)", err, f.n.Load())
	}
	if f.n.Load() < 2 {
		t.Fatalf("setup: %d armed HEAD updates; want the lost one and the refused resend", f.n.Load())
	}
	if _, err := p.Backend("v1").Write(ctx, 4096, data); !errors.Is(err, frontend.ErrStalePrimary) {
		t.Fatalf("a guest write after the refused resend: %v; want ErrStalePrimary (the stated limit)", err)
	}
	f.armed.Store(false)
	_ = p.Close()
	q := kzProviderAt(t, root, kz, "r1", 0) // the same copy starts again, at the record's current version
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := openNamedAtCurrent(q); err != nil {
		t.Fatalf("the fresh start did not open: %v", err)
	}
	got := make([]byte, 4096)
	if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("after the fresh start the acknowledged write reads %v (%v)", got[:4], err)
	}
	if _, err := q.Backend("v1").Write(ctx, 4096, data); err != nil {
		t.Fatalf("a guest write after the fresh start: %v; want it served", err)
	}
}
