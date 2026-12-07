package durable_test

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// stopBoundaryFiler holds the scheduled snapshot's commit HEAD write until
// the snapshot's pass context ends: the detach stopping the periodic loop,
// its stop boundary. At that moment a write whose own context ended with
// the pass was cancelled mid-flight: it is recorded and answers the
// cancellation without landing. Otherwise the write lands. A detach that
// never reaches the boundary fails the test at the safety bound.
type stopBoundaryFiler struct {
	chunkstore.Filer
	armed     atomic.Bool
	once      atomic.Bool
	entered   chan struct{}
	pass      atomic.Value // the context of the scheduled snapshot's pass
	cancelled atomic.Bool
	noStop    atomic.Bool
}

const stopBoundarySafety = 10 * time.Second

func (f *stopBoundaryFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.armed.Load() && e.Name == layout.HeadName && bytes.Contains(e.Content, []byte(`"interrupted"`)) && f.once.CompareAndSwap(false, true) {
		close(f.entered)
		pass, _ := f.pass.Load().(context.Context)
		if pass == nil {
			pass = context.Background()
		}
		select {
		case <-pass.Done():
		case <-time.After(stopBoundarySafety):
			f.noStop.Store(true)
		}
		if ctx.Err() != nil {
			f.cancelled.Store(true)
			return ctx.Err()
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

// CutTime r9: a detach preempts the holder's scheduled snapshot only at a
// request boundary. The snapshot's HEAD write already in flight is not
// cancelled; it answers within P, and the detach's capture CAS reads HEAD
// after it. The write is held until the detach's stop boundary, so the
// overlap does not depend on how long the guest's write takes. Here the snapshot's cut had nothing to publish, so the write is
// the snapshot's own commit; the guest writes while it is in flight, so the
// detach's final cut has data to publish. On a volume never cut, the first
// scheduled snapshot runs right after the attach, by itself.
func TestDetachDoesNotCancelTheSnapshotHeadWriteInFlight(t *testing.T) {
	if !durable.InBoundedChildForTest(t) {
		return
	}
	for _, plain := range []bool{true, false} {
		for _, cutFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("plain=%t/cutFirst=%t", plain, cutFirst), func(t *testing.T) {
				testDetachWithSnapshotHeadInFlight(t, plain, cutFirst)
			})
		}
	}
}

func testDetachWithSnapshotHeadInFlight(t *testing.T, plain, cutFirst bool) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	f := &stopBoundaryFiler{Filer: fixture.Filer, entered: make(chan struct{})}
	cat, err := chunkstore.NewBCatalog(f, fixture.Blobs, "/provider-test")
	if err != nil {
		t.Fatal(err)
	}
	fixture.Catalog = cat
	var p *durable.DurableProvider
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkSnapshotPeriod: time.Hour}
	cfg.ChunkScheduledSnapshot = func(ctx context.Context, volume string, _ time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
		if !f.armed.Load() {
			return &durable.SnapshotSkip{Reason: "fixture not armed"}
		}
		f.pass.Store(ctx)
		_, err := p.SnapshotVolume(ctx, volume, "interrupted", layout.SnapshotMeta{Class: layout.ClassScheduled})
		return err
	}
	fixture.Configure(&cfg)
	p, err = durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if !cutFirst {
		f.armed.Store(true)
	}
	openRecovered(t, p)
	b, err := p.Open(context.Background(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	if cutFirst {
		if _, err = b.Write(context.Background(), 4096, block(1)); err != nil {
			t.Fatal(err)
		}
		if _, err = p.CutVolume(context.Background(), "v1", 0); err != nil {
			t.Fatal(err)
		}
		f.armed.Store(true)
		if !p.ScheduleSnapshotNow("v1") {
			t.Fatal("snapshot not scheduled")
		}
	}
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot never reached its HEAD write")
	}
	if _, err = b.Write(context.Background(), 8*4096, block(2)); err != nil {
		t.Fatal(err)
	}
	if err = b.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var r storage.ChunkCutResult
	if plain {
		r, _, err = p.DetachVolumePlain(ctx, "v1")
	} else {
		r, _, err = p.DetachVolume(ctx, "v1")
	}
	if f.noStop.Load() {
		t.Errorf("the detach never stopped the snapshot's pass while its HEAD write was held")
	}
	if f.cancelled.Load() {
		t.Errorf("the detach cancelled the snapshot's HEAD write in flight")
	}
	if err != nil || r.Head.State != storage.ChunkHeadDetached {
		t.Fatalf("detach with a snapshot HEAD write in flight and a new write: state=%q err=%v", r.Head.State, err)
	}
	h, found, err := cat.ReadHead(ctx, fixture.Ref)
	if err != nil || !found || h.State != layout.StateDetached {
		t.Fatalf("remote seal: %+v found=%v err=%v", h, found, err)
	}
	if _, named := h.Snapshots["interrupted"]; !named {
		t.Fatalf("the snapshot whose HEAD write was in flight is not in the sealed HEAD: %v", h.Snapshots)
	}
}
