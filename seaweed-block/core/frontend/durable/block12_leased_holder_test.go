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

// lapsingView is the master's view of a volume without a name, whose lease
// can be made to lapse: only the completion checks ask it. When paused, the
// next ask holds the operation there (admitted, its effect taken, not yet
// acknowledged) until resumed.
type lapsingView struct {
	precopyQueueView
	lapsed  atomic.Bool
	paused  atomic.Bool
	entered chan struct{}
	resume  chan struct{}
}

func (v *lapsingView) LeaseLapsed() bool {
	if v.paused.CompareAndSwap(true, false) {
		close(v.entered)
		<-v.resume
	}
	return v.lapsed.Load()
}

func leasedProvider(t *testing.T, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, view frontend.ProjectionView) *DurableProvider {
	t.Helper()
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16,
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, ref, me)
		},
	}, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// The lease reaches the completion checks through the real provider: a
// volume WITHOUT a name, its write admitted, has its lease lapse before the
// write is acknowledged: the write (and a flush, and a nonempty read) is
// refused as a stale primary whose effect is uncertain. A NAMED volume under
// the same lapsing view is served: its record binds it, it has no lease.
func TestALapsedLeaseRefusesAtCompletionThroughTheProvider(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	geo := layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}
	data := bytes.Repeat([]byte{0x5c}, 4096)
	t.Run("without a name", func(t *testing.T) {
		cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &kzLayoutBlobs{b: map[string][]byte{}}, "/leased")
		if err != nil {
			t.Fatal(err)
		}
		id, err := layout.NewVolumeID()
		if err != nil {
			t.Fatal(err)
		}
		ref := chunkstore.VolumeRef{Name: "v1", ID: id}
		if _, err := cat.CreateVolume(ctx, ref, geo); err != nil {
			t.Fatal(err)
		}
		view := &lapsingView{precopyQueueView: precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}}}
		p := leasedProvider(t, cat, ref, view)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
			t.Fatal(err)
		}
		b := p.Backend("v1")
		if _, err := b.Write(ctx, 0, data); err != nil {
			t.Fatalf("a write within the lease: %v", err)
		}
		// A real write, admitted and taking effect, is paused before its
		// acknowledgement; the lease lapses meanwhile; then it resumes.
		view.entered, view.resume = make(chan struct{}), make(chan struct{})
		view.paused.Store(true)
		done := make(chan error, 1)
		go func() { _, err := b.Write(ctx, 4096, data); done <- err }()
		wctx, wcancel := waits.Deadline(t, ctx, 30*time.Second)
		defer wcancel()
		if err := waits.Closed(wctx, "the admitted write paused before its acknowledgement", view.entered); err != nil {
			t.Fatal(err)
		}
		view.lapsed.Store(true)
		close(view.resume)
		if err, rerr := waits.Recv(wctx, "the resumed write's answer", done); rerr != nil || !errors.Is(err, frontend.ErrStalePrimary) || !errors.Is(err, frontend.ErrEffectUncertain) {
			t.Fatalf("a write whose lease lapsed while it was in flight: %v (%v); want a stale primary, effect uncertain", err, rerr)
		}
		if err := b.Sync(ctx); !errors.Is(err, frontend.ErrStalePrimary) {
			t.Fatalf("a flush after the lease lapsed: %v; want a stale primary", err)
		}
		if _, err := b.Read(ctx, 0, make([]byte, 4096)); !errors.Is(err, frontend.ErrStalePrimary) {
			t.Fatalf("a nonempty read after the lease lapsed: %v; want a stale primary", err)
		}
	})
	t.Run("named", func(t *testing.T) {
		cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &kzLayoutBlobs{b: map[string][]byte{}}, "/named-lapse")
		if err != nil {
			t.Fatal(err)
		}
		res, err := cat.CreateNamed(ctx, "v1", geo)
		if err != nil {
			t.Fatal(err)
		}
		view := &lapsingView{precopyQueueView: precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 0, EndpointVersion: 1}}}
		view.lapsed.Store(true) // a named volume has no lease: a lapsed master lease means nothing to it
		p := leasedProvider(t, cat, res.Ref, view)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		born, _, err := cat.ReadHead(ctx, res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Backend("v1").Write(ctx, 0, data); err != nil {
			t.Fatalf("a named volume's write under a lapsed master lease: %v; want served (its record binds it)", err)
		}
		if err := p.Backend("v1").Sync(ctx); err != nil {
			t.Fatalf("a named volume's flush: %v; want served", err)
		}
	})
}

// holdingRecordFiler holds the first record write after it is armed until
// release, then sends it as it was built and keeps its answer.
type holdingRecordFiler struct {
	*chunkstore.MemFiler
	armed    atomic.Bool
	held     chan struct{}
	release  chan struct{}
	answered chan error
}

func (f *holdingRecordFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if isRecordEntry(dir, e.GetName()) && f.armed.CompareAndSwap(true, false) {
		close(f.held)
		<-f.release
		err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
		f.answered <- err
		return err
	}
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// A holder of a record WITHOUT a name keeps the public line's writer: a
// refused record write proves no other holder. Its record write built at g is
// held; an older master's restore from the Live volume records a dependent on
// its snapshot at g+1 without changing its holder; the held write is sent: it
// is refused on its precondition. The holder is NOT fenced: it admits I/O,
// its guest write is served, and a fresh cut commits and keeps the dependent.
func TestALeasedHolderIsNotFencedByADependentAddedToItsLiveRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f := &holdingRecordFiler{MemFiler: chunkstore.NewMemFiler(), held: make(chan struct{}), release: make(chan struct{}), answered: make(chan error, 1)}
	cat, err := chunkstore.NewBCatalog(f, &kzLayoutBlobs{b: map[string][]byte{}}, "/restore-from-live")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}); err != nil {
		t.Fatal(err)
	}
	p := leasedProvider(t, cat, ref, precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}})
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	b := p.Backend("v1")
	if _, err := b.Write(ctx, 0, bytes.Repeat([]byte{0x01}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SnapshotVolume(ctx, "v1", "s", layout.SnapshotMeta{}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(ctx, 4096, bytes.Repeat([]byte{0x02}, 4096)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	cutDone := make(chan error, 1)
	go func() { _, err := p.CutVolume(ctx, "v1", 0); cutDone <- err }()
	wctx, wcancel := waits.Deadline(t, ctx, 30*time.Second)
	defer wcancel()
	if err := waits.Closed(wctx, "the holder's record write built at g is held", f.held); err != nil {
		t.Fatal(err)
	}
	// The older master is another process: its own catalog on the same store.
	master, err := chunkstore.NewBCatalog(f, &kzLayoutBlobs{b: map[string][]byte{}}, "/restore-from-live")
	if err != nil {
		t.Fatal(err)
	}
	st, err := master.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	next, changed, err := h.AddDependent("s", layout.Dependent{Target: "restored", TargetID: target, Root: h.Snapshots["s"].Root}, h.Snapshots["s"].Root)
	if err != nil || !changed {
		t.Fatalf("the restore's dependent: %v %t", err, changed)
	}
	next.Gen = h.Gen + 1
	if err := st.UpdateHead(ctx, h.Gen, next, layout.CauseDependentAdd); err != nil {
		t.Fatalf("the older master's dependent write at g+1: %v", err)
	}
	close(f.release)
	if got, err := waits.Recv(wctx, "the held write's answer", f.answered); err != nil || !errors.Is(got, chunkstore.ErrPrecondition) {
		t.Fatalf("the held record write: %v (%v); want refused on its precondition", got, err)
	}
	if _, err := waits.Recv(wctx, "the cut that carried the held write", cutDone); err != nil {
		t.Fatal(err)
	}
	if err := b.AdmitsIO(); err != nil {
		t.Fatalf("the holder after its refused record write: %v; want not fenced (a refused write proves no other holder)", err)
	}
	if _, err := b.Write(ctx, 8192, bytes.Repeat([]byte{0x03}, 4096)); err != nil {
		t.Fatalf("the guest's write after the refused record write: %v; want served", err)
	}
	if _, err := p.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("a fresh cut: %v; want it committed", err)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Gen <= next.Gen || after.Holder != h.Holder || len(after.Snapshots["s"].Dependents) != 1 {
		t.Fatalf("after the fresh cut: gen %d (dependent at %d), holder %q, dependents %v; want committed above it, the same holder, the dependent kept", after.Gen, next.Gen, after.Holder, after.Snapshots["s"].Dependents)
	}
}
