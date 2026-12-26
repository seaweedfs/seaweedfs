package durable

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// settlerLossExitBound is the liveness bound for a settler-only loss to end
// the process (the watcher's tick, ChunkFenceWatchInterval, plus slack). It
// proves nothing about safety: guest admission closed at once (F4).
const settlerLossExitBound = 2 * time.Second

// A loss seen ONLY by the settler ends the
// process: the run-time fence latches (ChunkRuntimeFenced, the process's 78
// head_fenced, as for any run-time end of a binding) within a stated bound.
func TestBlock12SettlerLossEndsTheProcess(t *testing.T) {
	for _, named := range []bool{true} { // named only: a volume without a name has no record binding (its lease is its stop)
		t.Run(map[bool]string{false: "unnamed", true: "named"}[named], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f := &lostBeginFiler{MemFiler: chunkstore.NewMemFiler()}
			b := &kzLayoutBlobs{b: map[string][]byte{}}
			cat, err := chunkstore.NewBCatalog(f, b, "/settler-exit")
			if err != nil {
				t.Fatal(err)
			}
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			ref := chunkstore.VolumeRef{Name: "v1", ID: id}
			f.volume = id
			geo := layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}
			if named { // the one create: the record's id is the volume's
				var res chunkstore.NamedCreateResult
				if res, err = cat.CreateNamed(ctx, "v1", geo); err == nil {
					ref = res.Ref
					f.volume = ref.ID
				}
			} else {
				_, err = cat.CreateVolume(ctx, ref, geo)
			}
			if err != nil {
				t.Fatal(err)
			}
			epoch := uint64(3)
			if named {
				epoch = 0 // no master: OpenAt takes its line from the record
			}
			p := kzProviderAt(t, t.TempDir(), &kzLayout{cat: cat, ref: ref, blobs: b}, "r1", epoch)
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if named { // the birth decides the path: the born record opens at its version
				born, _, err := cat.ReadHead(ctx, ref)
				if err != nil {
					t.Fatal(err)
				}
				if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
					t.Fatal(err)
				}
			} else if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x11}, 4096)); err != nil {
				t.Fatal(err)
			}
			p.mu.Lock()
			lost, layer := p.volumes["v1"].bindingLost, p.volumes["v1"].chunk
			p.mu.Unlock()
			f.armed.Store(true)
			_, _ = p.CutVolume(ctx, "v1", 0)
			wctx, wcancel := waits.Deadline(t, ctx, 20*time.Second)
			defer wcancel()
			if err := waits.Poll(wctx, "the settler records the loss", 20*time.Millisecond, func(context.Context) (bool, error) {
				return lost != nil && lost() != nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			if layer.Fenced() {
				t.Fatal("setup: the layer was fenced by another path")
			}
			seen := time.Now()
			ectx, ecancel := context.WithTimeout(ctx, settlerLossExitBound)
			defer ecancel()
			if err := waits.Poll(ectx, "the settler-only loss ends the process (runtime fence)", 10*time.Millisecond, func(context.Context) (bool, error) {
				return p.ChunkRuntimeFenced("v1"), nil
			}); err != nil {
				t.Fatalf("%v: the process stays up after a loss only the settler saw", err)
			}
			t.Logf("runtime fence latched %s after the settler's loss", time.Since(seen).Round(time.Millisecond))
		})
	}
}
