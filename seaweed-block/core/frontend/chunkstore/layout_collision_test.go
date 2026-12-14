package chunkstore

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

func TestDirectoryCollisionIsOnlyAnExclusiveCreateRefusal(t *testing.T) {
	ctx := context.Background()
	f := NewMemFiler()
	cat, _ := NewBCatalog(f, newFakeBlobs(), "/blocks")
	v := VolumeRef{Name: "v", ID: layout.VolumeID{1}}
	foreign := v
	foreign.ID[15] = 2
	g := layout.Geometry{SizeBytes: 1 << 20, BlockSize: 4096, ChunkBytes: 4 << 20}
	if _, e := cat.CreateVolume(ctx, foreign, g); e != nil {
		t.Fatal(e)
	}
	st, _ := cat.Store(v)
	if _, _, e := st.ReadVolumeRecord(ctx); !errors.Is(e, layout.ErrIdentity) || errors.Is(e, layout.ErrDirectoryCollision) {
		t.Fatalf("read allowed redraw: %v", e)
	}
	if _, e := cat.CreateVolume(ctx, v, g); !errors.Is(e, layout.ErrDirectoryCollision) || !errors.Is(e, layout.ErrIdentity) {
		t.Fatalf("collision not classified: %v", e)
	}
	// A wrong full identity that does not belong in the selected id8 path is
	// corruption, not evidence that a new random directory would heal it.
	wrong := foreign
	wrong.ID[0] = 3
	raw, e := (layout.Volume{ID: wrong.ID, Name: wrong.Name, Format: layout.VolumeFormat, Geometry: g}).Encode()
	if e != nil {
		t.Fatal(e)
	}
	entry, e := f.LookupEntry(ctx, "/blocks/"+v.Dir(), layout.VolumeName)
	if e != nil {
		t.Fatal(e)
	}
	entry.Content = raw
	if e = f.UpdateEntry(ctx, "/blocks/"+v.Dir(), entry, nil); e != nil {
		t.Fatal(e)
	}
	if _, e = cat.CreateVolume(ctx, v, g); !errors.Is(e, layout.ErrIdentity) || errors.Is(e, layout.ErrDirectoryCollision) {
		t.Fatalf("corruption allowed redraw: %v", e)
	}
}
