package durable

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The provider's record binding is the ONE source of "who serves this
// volume" for a named host. RecordLine is its one read from outside: nothing
// before the process's own opening write is accepted; after it, the bound
// line: this volume and replica, healthy, at the record's epoch. It answers
// so whatever the provider's own (inner) view says: here that view says
// "no line, not healthy" throughout.
func TestBlock12RecordLineIsTheBindingOfANamedHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	p := openAtProvider(t, t.TempDir(), cat, res.Ref, "srv-a", awayView{id: frontend.Identity{VolumeID: "v1", ReplicaID: "r1"}})
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if line, ok := p.RecordLine(); ok {
		t.Fatalf("before the opening write the provider answers a bound line %+v", line)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatalf("OpenAt: %v", err)
	}
	h, _, err := cat.ReadHead(ctx, res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	line, ok := p.RecordLine()
	want := frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Epoch: h.Epoch, EndpointVersion: recordBoundEndpointVersion, Healthy: true}
	if !ok || line != want {
		t.Fatalf("after the accepted opening write: %+v, bound %t; want %+v (the record's epoch %d)", line, ok, want, h.Epoch)
	}
	if h.State != layout.StateLive || h.Epoch == 0 {
		t.Fatalf("the record after the opening: %q epoch %d", h.State, h.Epoch)
	}
}

// awayView is a provider's inner view with no master behind it: no line, not healthy.
type awayView struct{ id frontend.Identity }

func (v awayView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: v.id.VolumeID, ReplicaID: v.id.ReplicaID}
}
