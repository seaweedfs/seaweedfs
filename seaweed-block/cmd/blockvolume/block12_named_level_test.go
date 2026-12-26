package main

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// writeCountingFiler counts every record write the attach check sends.
type writeCountingFiler struct {
	*layoutAttachFiler
	writes int
}

func (f *writeCountingFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	f.writes++
	return f.layoutAttachFiler.CreateEntry(ctx, dir, e, excl)
}

func (f *writeCountingFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.writes++
	return f.layoutAttachFiler.UpdateEntry(ctx, dir, e, expected)
}

func (f *writeCountingFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.writes++
	return f.layoutAttachFiler.DeleteEntry(ctx, dir, name, expected)
}

// The attach check of a holder process (before the claim) refuses a volume
// object of the old named layout (format 2), typed, with no write, at either
// level; an unnamed volume attaches. A holder process attaches no named volume
// yet: it would open the record by name (Block 1.2).
func TestBlock12AttachCheckRefusesTheOldNamedLayout(t *testing.T) {
	ctx := context.Background()
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096}
	for _, old := range []bool{true, false} {
		f := &writeCountingFiler{layoutAttachFiler: &layoutAttachFiler{MemFiler: chunkstore.NewMemFiler()}}
		cat, err := chunkstore.NewBCatalog(f, f, defaultChunkPath)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
		ref := chunkstore.VolumeRef{Name: "v1", ID: id}
		if old {
			s, serr := cat.Store(ref)
			if serr != nil {
				t.Fatal(serr)
			}
			// No code creates this layout any more: the two objects are written as they were.
			if err = s.CreateVolumeRecord(ctx, layout.Volume{ID: id, Name: "v1", Format: layout.VolumeFormatNamed, Geometry: geo}); err == nil {
				err = s.CreateHead(ctx, layout.Unclaimed(id, nil), layout.CauseCreate)
			}
		} else {
			_, err = cat.CreateVolume(ctx, ref, geo)
		}
		if err != nil {
			t.Fatal(err)
		}
		check := chunkAttachCheck(cat, ref)
		for _, level := range []uint8{0, 1} {
			f.writes = 0
			err = check(ctx, "v1", durable.ChunkGeometry{NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 8, FormatLevel: level})
			if old && (!errors.Is(err, chunkstore.ErrNamedVolume) || f.writes != 0) {
				t.Fatalf("old named layout at level %d: %v, %d writes; want ErrNamedVolume and none", level, err, f.writes)
			}
			if !old && (err != nil || f.writes != 0) {
				t.Fatalf("unnamed volume at level %d: %v, %d writes", level, err, f.writes)
			}
		}
	}
}
