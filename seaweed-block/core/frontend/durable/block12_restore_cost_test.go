package durable

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// deadLiveImage: holder A (srv-a) claims a new named volume, writes one
// block in each of chunks chunks, cuts, and is gone with no detach. It
// returns the store's blob counter with the rest.
func deadLiveImage(t *testing.T, f *openAtFiler, chunks int) (*chunkstore.BCatalog, chunkstore.VolumeRef, *kzLayoutBlobs, layout.Restore, layout.Head, map[int64][]byte) {
	t.Helper()
	ctx := context.Background()
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/restore-cost")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := cat.ReadHead(ctx, res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	a := openAtProvider(t, t.TempDir(), cat, res.Ref, "srv-a", noMaster)
	if _, err := a.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
		t.Fatal(err)
	}
	image := map[int64][]byte{}
	for c := 0; c < chunks; c++ {
		block := int64(c * 16) // one block in each chunk of 16 blocks
		image[block] = bytes.Repeat([]byte{byte(0x40 + c)}, 4096)
		if _, err := a.Backend("v1").Write(ctx, block*4096, image[block]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("setup: A's cut: %v", err)
	}
	_ = a.Close()
	h, _, err := cat.ReadHead(ctx, res.Ref)
	if err != nil || h.State != layout.StateLive || h.Position == 0 {
		t.Fatalf("setup: the dead holder's record %+v (%v)", h, err)
	}
	return cat, res.Ref, b, layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: "srv-a", Fenced: layout.FencedOff}, h, image
}

// THE COST OF A RESTORE, COUNTED AT THE STORE (the acceptance line
// 5: "a hundred volumes of a dead host cost a hundred full seeds or a hundred
// record writes"). The restore reads the store only, never the dead host,
// and IT SEEDS NO DATA: the target's copy is prepared at the record's
// position and chunks are fetched ON DEMAND, by the guest's reads.
//
// With an image of N chunks, counted at the store's blob reads:
//
//	up to "serving", before any guest I/O   the SAME number of blob reads for
//	                                        an image of 2 chunks and of 12: it
//	                                        does not grow with the image (no
//	                                        chunk is fetched), and ONE record
//	                                        write: the restore;
//	the first guest read of one block       one more blob read: that chunk;
//	a read of every block                   one blob read for each other
//	                                        chunk, once;
//	restore, stop, delete, no guest I/O     no chunk is fetched at all: the
//	                                        blob reads again do not grow with
//	                                        the image.
//
// The numbers are printed.
func TestBlock12ARestoreSeedsNoData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	type cost struct{ beforeIO, firstRead, wholeRead, writes int64 }
	measure := func(chunks int) cost {
		t.Helper()
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, blobs, r, shown, image := deadLiveImage(t, f, chunks)
		g0, w0 := blobs.gets.Load(), sentCount(f)
		p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.RecoverAt(ctx, "v1", r); err != nil {
			t.Fatalf("the restore of an image of %d chunks: %v", chunks, err)
		}
		if err := p.Backend("v1").AdmitsIO(); err != nil {
			t.Fatalf("the restored volume does not serve: %v", err)
		}
		var c cost
		c.beforeIO, c.writes = blobs.gets.Load()-g0, int64(sentCount(f)-w0)
		got := make([]byte, 4096)
		if _, err := p.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, image[0]) {
			t.Fatalf("the first guest read after the restore: %v", err)
		}
		c.firstRead = blobs.gets.Load() - g0 - c.beforeIO
		wholeVolume(t, ctx, p, image)
		c.wholeRead = blobs.gets.Load() - g0 - c.beforeIO - c.firstRead
		if h, _, _ := cat.ReadHead(ctx, ref); h.Position != shown.Position {
			t.Fatalf("the restore moved the position: %d, was %d", h.Position, shown.Position)
		}
		_ = p.Close()
		return c
	}
	small, large := measure(2), measure(12)
	t.Logf("RESTORE-COST up to serving, before any guest I/O: %d blob reads for an image of 2 chunks, %d for 12; record writes %d and %d; the first guest read: %d and %d blob reads; reading every block: %d and %d more",
		small.beforeIO, large.beforeIO, small.writes, large.writes, small.firstRead, large.firstRead, small.wholeRead, large.wholeRead)
	if small.beforeIO != large.beforeIO {
		t.Fatalf("before any guest I/O the restore read %d blobs for an image of 2 chunks and %d for 12: it grows with the image, so it seeds data", small.beforeIO, large.beforeIO)
	}
	if small.writes != 1 || large.writes != 1 {
		t.Fatalf("up to serving the restore sent %d and %d record writes; want one each", small.writes, large.writes)
	}
	if small.firstRead != 1 || large.firstRead != 1 {
		t.Fatalf("the first guest read of one block fetched %d and %d blobs; want that one chunk", small.firstRead, large.firstRead)
	}
	if small.wholeRead != 1 || large.wholeRead != 11 {
		t.Fatalf("reading every block fetched %d and %d more blobs; want each other chunk once: 1 and 11", small.wholeRead, large.wholeRead)
	}

	// Restore, stop, delete, with no guest I/O between.
	gone := func(chunks int) (blobReads, recordWrites int64) {
		t.Helper()
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, blobs, r, _, _ := deadLiveImage(t, f, chunks)
		g0, w0 := blobs.gets.Load(), sentCount(f)
		p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.RecoverAt(ctx, "v1", r); err != nil {
			t.Fatalf("the restore: %v", err)
		}
		at := detachedAt(t, ctx, p, cat, ref)
		blobReads, recordWrites = blobs.gets.Load()-g0, int64(sentCount(f)-w0)
		if _, err := cat.DeleteNamedVolume(ctx, ref, at); err != nil {
			t.Fatalf("the delete after the restore and the stop: %v", err)
		}
		if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateDeleted {
			t.Fatalf("after the delete the record is %s", layout.StateName(h.State))
		}
		return blobReads, recordWrites
	}
	r2, w2 := gone(2)
	r12, w12 := gone(12)
	t.Logf("RESTORE-COST restore then stop, no guest I/O: %d blob reads and %d record writes for an image of 2 chunks, %d and %d for 12; then the delete", r2, w2, r12, w12)
	if r2 != r12 || w2 != w12 {
		t.Fatalf("restore and stop with no guest I/O cost %d blob reads and %d record writes for 2 chunks, %d and %d for 12: the cost grows with the image", r2, w2, r12, w12)
	}
}
