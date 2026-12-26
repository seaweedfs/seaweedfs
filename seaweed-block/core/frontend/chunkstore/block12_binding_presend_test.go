package chunkstore

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// F2: a record write that failed BEFORE any request was
// issued (a cause outside the census, another volume's identity) is not an
// unknown result: nothing is in flight, so nothing is recorded as pending; the
// caller gets the error and the next valid write is accepted. Today it stays
// pending and blocks every other write until a stop.
func TestBlock12PreSendFailureIsNotPending(t *testing.T) {
	for _, c := range []struct {
		name  string
		write func(h layout.Head) (layout.Head, layout.HeadWriteCause)
	}{
		{"cause outside the census", func(h layout.Head) (layout.Head, layout.HeadWriteCause) {
			return h, layout.HeadWriteCause("not-a-census-row")
		}},
		{"another volume's identity", func(h layout.Head) (layout.Head, layout.HeadWriteCause) {
			other, _ := layout.NewVolumeID()
			h.VolumeID = other
			return h, layout.CauseCommit
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			ff := newFakeFiler()
			cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
			if err != nil {
				t.Fatal(err)
			}
			geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
			v := newRef(t, "v")
			if _, err := cat.CreateVolume(ctx, v, geo); err != nil {
				t.Fatal(err)
			}
			raw, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			h, err := layout.Start(ctx, raw, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: anyStart})
			if err != nil {
				t.Fatal(err)
			}
			defer cat.BindVolume(v, h)()
			s, err := cat.Store(v) // bound: writes go through the binding
			if err != nil {
				t.Fatal(err)
			}
			next, cause := c.write(h)
			if err := s.UpdateHead(ctx, h.Gen, next, cause); err == nil {
				t.Fatal("the malformed write was accepted")
			}
			b, _ := cat.bindings.Load(v.Dir())
			if b.(*layout.Binding).Pending() {
				t.Fatal("a write that never left the process is recorded as pending (an unknown result)")
			}
			me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}
			if _, err := layout.RunBegin(ctx, s, me, "s1"); err != nil {
				t.Fatalf("the next valid write after a pre-send failure: %v; want it accepted", err)
			}
		})
	}
}
