package chunkstore

import (
	"bytes"
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"google.golang.org/protobuf/proto"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type verifyProductionStore struct {
	Filer
	Blobs
}

func (f verifyProductionStore) HeadBlob(ctx context.Context, fid string) (uint64, error) {
	return f.Blobs.(BlobHeaders).HeadBlob(ctx, fid)
}

// Use the production creators, not a hand-written name-only directory: a
// restored image borrows the source's chunks while owning copied metadata.
func TestVerifyProductionLayoutCurrentAndRestored(t *testing.T) {
	ctx := context.Background()
	c, source := verifyProductionFixture(t)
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

type verifyMovingDependent struct {
	verifyProductionStore
	target string
	reads  int
}

func (f *verifyMovingDependent) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	e, err := f.Filer.LookupEntry(ctx, dir, name)
	if err == nil && dir == f.target && name == layout.HeadName {
		f.reads++
		if f.reads == 2 {
			e = proto.Clone(e).(*filerpb.Entry)
			e.Extended[layoutGen] = []byte("99")
		}
	}
	return e, err
}
func TestVerifyConfirmsDependentHeadBeforeReportingOrphans(t *testing.T) {
	ctx := context.Background()
	c, source := verifyProductionFixture(t)
	target := newRef(t, "restored")
	if _, err := c.Restore(ctx, source, "s", target); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cleanVia(ctx, c, source, cleanHolder); err != nil {
		t.Fatal(err)
	}
	extra := layout.NameChunk(99, []byte("unused"))
	if err := c.f.CreateEntry(ctx, path.Join(c.base, source.Dir(), path.Dir(extra.Path())), &filerpb.Entry{Name: path.Base(extra.Path()), Content: []byte("unused")}, true); err != nil {
		t.Fatal(err)
	}
	stable, err := VerifyLayout(ctx, verifyProductionStore{c.f, c.b}, c.base, source.Dir(), layout.VerifyOptions{Orphans: true})
	if err != nil || !stable.Complete || len(stable.Findings) != 1 || stable.Findings[0].Class != layout.FindOrphan {
		t.Fatalf("stable: %+v %v", stable, err)
	}
	f := &verifyMovingDependent{verifyProductionStore: verifyProductionStore{c.f, c.b}, target: path.Join(c.base, target.Dir())}
	r, err := VerifyLayout(ctx, f, c.base, source.Dir(), layout.VerifyOptions{Orphans: true})
	if err != nil || r.Complete || r.OrphansChecked || len(r.Findings) != 0 || f.reads != 2 {
		t.Fatalf("moving dependent: %+v %v reads=%d", r, err, f.reads)
	}
}

// Unlike catalog-only fixtures, a verifier fixture stores full geometry-sized chunks.
func verifyProductionFixture(t *testing.T) (*BCatalog, VolumeRef) {
	t.Helper()
	c, err := NewBCatalog(NewMemFiler(), newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	source := newRef(t, "source")
	if _, err := c.CreateVolume(context.Background(), source, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, c, source, bytes.Repeat([]byte{7}, 4*4096), "s")
	if err := c.f.CreateEntry(context.Background(), path.Join(c.base, source.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
	return c, source
}
