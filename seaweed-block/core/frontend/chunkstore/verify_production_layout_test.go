package chunkstore

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type verifyProductionStore struct {
	Filer
	Blobs
}

// Use the production creators, not a hand-written name-only directory: a
// restored image borrows the source's chunks while owning copied metadata.
func TestVerifyProductionLayoutCurrentAndRestored(t *testing.T) {
	ctx := context.Background()
	c, source, _, _ := cleanFixture(t)
	target := newRef(t, "restored")
	if _, err := c.Restore(ctx, source, "s", target); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cleanVia(ctx, c, source, cleanHolder); err != nil {
		t.Fatal(err)
	}
	for _, v := range []VolumeRef{source, target} {
		for _, depth := range []string{layout.DepthNames, layout.DepthFull} {
			t.Run(v.Name+"/"+depth, func(t *testing.T) {
				res, err := VerifyLayout(ctx, verifyProductionStore{c.f, c.b}, c.base, v.Dir(), layout.VerifyOptions{Depth: depth, Orphans: true})
				if err != nil || !res.Complete || !res.OrphansChecked || len(res.Findings) != 0 || res.Chunks != 1 {
					t.Fatalf("healthy production volume: %+v %v", res, err)
				}
			})
		}
	}
}
