package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// What a named volume's process does BEFORE anything local exists. It
// reads the record BY NAME (the only way to its reference), takes the
// geometry from the record's birth, and names the local directory by the
// record's FULL id. Every refusal here is final and leaves the durable root
// untouched.

// 3072 blocks of 4096 in chunks of 1024 blocks: not the flags' default size (2048 blocks).
var namedOpenTestGeo = layout.Geometry{SizeBytes: 3072 * 4096, BlockSize: 4096, ChunkBytes: 1024 * 4096}

func namedOpenFixture(t *testing.T) (context.Context, *chunkstore.BCatalog, chunkstore.NamedCreateResult, flags) {
	t.Helper()
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "n1", namedOpenTestGeo)
	if err != nil {
		t.Fatal(err)
	}
	f := flags{namedVolume: "n1", volumeID: "n1", durableRoot: t.TempDir(), serverID: "s1", replicaID: "r1",
		namedOpen: layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}, durableBlocks: 2048, durableBlockSize: 4096}
	return ctx, cat, res, f
}

func rootIsEmpty(t *testing.T, root string) {
	t.Helper()
	es, err := os.ReadDir(root)
	if err != nil || len(es) != 0 {
		t.Fatalf("the durable root holds %d entries (%v): a refused or a mere read created something", len(es), err)
	}
}

func TestOpenNamedVolumeReadsTheRecordByNameBeforeAnythingLocal(t *testing.T) {
	ctx, cat, res, f := namedOpenFixture(t)
	o, err := openNamedVolume(ctx, cat, f)
	if err != nil {
		t.Fatalf("a Detached record at the version named: %v", err)
	}
	if !o.ref.IsNamed() || o.ref.ID != res.Ref.ID || o.ref.Name != "n1" {
		t.Fatalf("the reference %+v; want the named reference of %s", o.ref, res.Ref.ID)
	}
	if o.geometry != namedOpenTestGeo || o.blocks != 3072 || o.blockSize != 4096 {
		t.Fatalf("geometry %+v, %d blocks of %d; want the record's birth (3072 of 4096), not the flags' defaults", o.geometry, o.blocks, o.blockSize)
	}
	if want := filepath.Join(f.durableRoot, res.Ref.ID.String()); o.root != want {
		t.Fatalf("the local directory %q; want %q (the record's FULL id)", o.root, want)
	}
	rootIsEmpty(t, f.durableRoot) // the read creates nothing
}

func TestOpenNamedVolumeRefusalsAreFinalAndCreateNothing(t *testing.T) {
	another, _ := layout.NewVolumeID()
	for name, c := range map[string]struct {
		change func(ctx context.Context, cat *chunkstore.BCatalog, res chunkstore.NamedCreateResult, f *flags)
		want   string
		is     error
	}{
		"no record under the name": {func(_ context.Context, _ *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			f.namedVolume, f.volumeID = "absent", "absent"
		}, "absent", layout.ErrHeadAbsent},
		"--at names another id": {func(_ context.Context, _ *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			f.namedOpen.VolumeID = another
		}, another.String(), layout.ErrNotAtVersion},
		"the record is Detached at another generation": {func(_ context.Context, _ *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			f.namedOpen.Gen = 9
		}, "generation 1", layout.ErrNotAtVersion},
		"a geometry flag that differs from the birth": {func(_ context.Context, _ *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			f.durableGeometryGiven, f.durableBlocks = true, 512
		}, "birth", layout.ErrGeometryMismatch},
		"another size than the one counted for it": {func(_ context.Context, _ *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			f.expectSize = namedOpenTestGeo.SizeBytes - 1
		}, "expects", layout.ErrGeometryMismatch},
		"a Live record and no local copy here": {func(ctx context.Context, cat *chunkstore.BCatalog, res chunkstore.NamedCreateResult, _ *flags) {
			s, err := cat.Store(res.Ref)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := layout.StartAt(ctx, s, "another-host", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k", Fresh: true}, layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
				t.Fatalf("another host's claim: %v", err)
			}
		}, "live", layout.ErrNotAtVersion},
		"a birth with more blocks than this process addresses": {func(ctx context.Context, cat *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			big, err := cat.CreateNamed(ctx, "big", layout.Geometry{SizeBytes: (1 << 32) * 512, BlockSize: 512, ChunkBytes: 1024 * 512})
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			f.namedVolume, f.volumeID, f.namedOpen = "big", "big", layout.At{VolumeID: big.Ref.ID, Gen: big.Gen}
		}, "birth", layout.ErrGeometryMismatch},
		"a birth with another chunk size than this process runs": {func(ctx context.Context, cat *chunkstore.BCatalog, _ chunkstore.NamedCreateResult, f *flags) {
			other, err := cat.CreateNamed(ctx, "other", layout.Geometry{SizeBytes: 3072 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			f.namedVolume, f.volumeID, f.namedOpen = "other", "other", layout.At{VolumeID: other.Ref.ID, Gen: other.Gen}
		}, "chunk", layout.ErrGeometryMismatch},
		"a deleted volume": {func(ctx context.Context, cat *chunkstore.BCatalog, res chunkstore.NamedCreateResult, _ *flags) {
			if _, err := cat.DeleteNamedVolume(ctx, res.Ref, layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
				t.Fatal(err)
			}
		}, "deleted", layout.ErrNotAtVersion},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cat, res, f := namedOpenFixture(t)
			c.change(ctx, cat, res, &f)
			_, err := openNamedVolume(ctx, cat, f)
			if err == nil || !errors.Is(err, c.is) || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(c.want)) {
				t.Fatalf("%v; want a refusal that is %v and names %q", err, c.is, c.want)
			}
			rootIsEmpty(t, f.durableRoot)
		})
	}
}

// A data disk that is not mounted looks like no local copy. The refusal says
// where to look for the copy, and only then speaks of a restore.
func TestOpenNamedVolumeNamesTheUnmountedDiskBeforeARestore(t *testing.T) {
	ctx, cat, res, f := namedOpenFixture(t)
	s, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	at := layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}
	if _, err := layout.StartAt(ctx, s, f.serverID+"/"+f.replicaID, layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k", Fresh: true}, at); err != nil {
		t.Fatal(err)
	}
	_, err = openNamedVolume(ctx, cat, f)
	if !errors.Is(err, layout.ErrNotAtVersion) {
		t.Fatalf("%v; want a refusal that is %v", err, layout.ErrNotAtVersion)
	}
	look, restore := strings.Index(err.Error(), layout.WhereACopyMayBe), strings.Index(err.Error(), "A restore gives up")
	if look < 0 || restore < look || !strings.Contains(err.Error(), f.durableRoot) {
		t.Fatalf("the refusal must name %s, then where the copy may be, then a restore: %v", f.durableRoot, err)
	}
}

// A geometry flag equal to the birth is accepted; a Live record WITH a local
// copy here goes on to the opening (rule 4 is the opening's to judge).
func TestOpenNamedVolumeAcceptsAnEqualGeometryFlagAndARestart(t *testing.T) {
	ctx, cat, res, f := namedOpenFixture(t)
	f.durableGeometryGiven, f.durableBlocks, f.durableBlockSize = true, 3072, 4096
	f.expectSize = namedOpenTestGeo.SizeBytes
	if _, err := openNamedVolume(ctx, cat, f); err != nil {
		t.Fatalf("geometry flags equal to the birth: %v", err)
	}
	s, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.StartAt(ctx, s, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k", Fresh: true}, layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(f.durableRoot, res.Ref.ID.String()), 0o755); err != nil { // this host's copy
		t.Fatal(err)
	}
	if _, err := openNamedVolume(ctx, cat, f); err != nil {
		t.Fatalf("a Live record with a local copy here (a restart): %v; want it passed on to the opening", err)
	}
}
