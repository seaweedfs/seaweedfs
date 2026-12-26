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
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// heldResendFiler: once armed, the first HEAD update gets no answer (not
// applied) and the second (the settler's resend) is held, IGNORING its
// cancellation, until release.
type heldResendFiler struct {
	*chunkstore.MemFiler
	armed   atomic.Bool
	n       atomic.Int64
	held    atomic.Bool
	release chan struct{}
}

func (f *heldResendFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.armed.Load() && isRecordEntry(dir, e.GetName()) {
		switch f.n.Add(1) {
		case 1:
			return errors.New("connection reset: no answer")
		case 2:
			f.held.Store(true)
			<-f.release
			return errors.New("connection reset: no answer")
		}
	}
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// The host lock is released only after the binding's settlement has ended
// (F6; the release timer only returns control): a provider closed while its
// settler's resend is held past the release bound keeps the host lock, so a
// second process of this copy cannot start, until the settlement ends.
func TestBlock12HostLockWaitsForTheSettlement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f := &heldResendFiler{MemFiler: chunkstore.NewMemFiler(), release: make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(f.release)
		}
	}()
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/hostlock")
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
	lockDir := t.TempDir()
	cfg := func(root string) ProviderConfig {
		return ProviderConfig{
			Impl: ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16,
			HostVolumeLock: true, VolumeLockDirTestOnly: lockDir,
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, ref, me)
			},
		}
	}
	view := precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 0, EndpointVersion: 1}} // no master: OpenAt takes the line from the record
	root := t.TempDir()
	p, err := NewDurableProvider(cfg(root), view)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	born, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x11}, 4096)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	_, _ = p.CutVolume(ctx, "v1", 0) // the begin's answer is lost; the settler's resend is held
	wctx, wcancel := waits.Deadline(t, ctx, 80*time.Second)
	defer wcancel()
	if err := waits.Poll(wctx, "the settler's resend is held", 20*time.Millisecond, func(context.Context) (bool, error) { return f.held.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { _ = p.Close(); close(closed) }()
	if err := waits.Closed(wctx, "close returns at the release bound", closed); err != nil {
		t.Fatal(err)
	}
	second, err := NewDurableProvider(cfg(t.TempDir()), view)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err := second.EnsureStorage("v1"); err == nil {
		t.Fatal("a second process of this copy took the host lock while the first one's settlement still runs")
	}
	close(f.release)
	released = true
	third, err := NewDurableProvider(cfg(t.TempDir()), view)
	if err != nil {
		t.Fatal(err)
	}
	defer third.Close()
	if err := waits.Poll(wctx, "the host lock is released once the settlement ends", 50*time.Millisecond, func(context.Context) (bool, error) {
		_, err := third.EnsureStorage("v1")
		return err == nil, nil
	}); err != nil {
		t.Fatal(err)
	}
}
