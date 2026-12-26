package durable

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE LIMIT "A LOCAL COPY EXISTS ONCE" (Block 1.2), DEMONSTRATED. This test
// shows a limit; it is not a mechanism and proves no protection. The model
// counts one local copy for one holder. A CLONE of the disk (the same server
// id, the same copy id) is a second copy the record cannot tell from the
// first, and the two can publish an image that NEITHER copy holds:
//
//	the disk is cloned at P, blocks X and Y clean;
//	copy A commits X1;
//	copy B writes Y1, restarts (the same host and copy, and not behind:
//	its local end is at the record's position), writes Y2 and commits:
//	its cut sends its own change (Y) over the record's current image,
//	which is A's;
//	the published image is (X1, Y2); A holds (X1, Y), B holds (X, Y2).
//
// Every write in this trace is accepted by the rules as they are. The limit
// is stated, not closed: a deployment gives one holder one disk. If a step
// of this test is ever REFUSED, the limit has been narrowed: read the rule
// again and change this test with it.
func TestBlock12Limit_ALocalCopyExistsOnce_ACloneCanPublishAnImageNeitherCopyHolds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	const blockX, blockY = int64(0), int64(16 * 4096) // two chunks
	fill := func(v byte) []byte { return bytes.Repeat([]byte{v}, 4096) }
	x0, y0, x1, y1, y2 := fill(0xa0), fill(0xb0), fill(0xa1), fill(0xb1), fill(0xb2)
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	blobs := &kzLayoutBlobs{b: map[string][]byte{}}
	catalog := func() *chunkstore.BCatalog { // each process has its own catalog over the one store
		c, err := chunkstore.NewBCatalog(f, blobs, "/open-at")
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := catalog()
	res, err := first.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	record := func() layout.Head {
		h, _, err := catalog().ReadHead(ctx, res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	open := func(root string) *DurableProvider {
		t.Helper()
		p := openAtProvider(t, root, catalog(), res.Ref, "srv-a", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		h := record()
		if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: h.VolumeID, Gen: h.Gen}); err != nil {
			t.Fatalf("the start on %s: %v", filepath.Base(root), err)
		}
		return p
	}
	write := func(p *DurableProvider, off int64, data []byte) {
		t.Helper()
		if _, err := p.Backend("v1").Write(ctx, off, data); err != nil {
			t.Fatal(err)
		}
		if err := p.Backend("v1").Sync(ctx); err != nil { // the acknowledgement
			t.Fatal(err)
		}
	}
	local := func(p *DurableProvider, off int64) []byte {
		t.Helper()
		got := make([]byte, 4096)
		if _, err := p.Backend("v1").Read(ctx, off, got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	published := func(chunk uint64) []byte {
		t.Helper()
		h := record()
		st, err := catalog().Store(res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		rd, err := layout.NewNamedReader("/open-at/"+layout.NamedObjectsDir, res.Ref.ID, st.Fetch)
		if err != nil {
			t.Fatal(err)
		}
		img, err := rd.Open(ctx, *h.Current)
		if err != nil {
			t.Fatal(err)
		}
		ref, zero, err := img.Resolve(ctx, chunk)
		if err != nil || zero {
			t.Fatalf("the published image has no chunk %d (zero %t): %v", chunk, zero, err)
		}
		c, err := rd.ReadRef(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		return c[:4096]
	}

	// The disk, with X and Y, published at P; then cloned while stopped.
	rootA, rootB := filepath.Join(t.TempDir(), "disk"), filepath.Join(t.TempDir(), "clone")
	a := open(rootA)
	write(a, blockX, x0)
	write(a, blockY, y0)
	if _, err := a.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("the cut at P: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	copyTree(t, rootA, rootB)

	// Both copies run: B starts, then A (each a restart of "this copy").
	b := open(rootB)
	a = open(rootA)
	// A commits X1.
	write(a, blockX, x1)
	if _, err := a.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("copy A's commit of X1: %v", err)
	}
	// B writes Y1, restarts, writes Y2 and commits.
	write(b, blockY, y1)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = open(rootB) // the same host and copy; its local end is at the record's position: not behind
	write(b, blockY, y2)
	if _, err := b.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("copy B's commit of Y2 over A's image: %v (if this is refused now, the limit has been narrowed: read the rule again)", err)
	}

	gotX, gotY := published(0), published(1)
	if !bytes.Equal(gotX, x1) || !bytes.Equal(gotY, y2) {
		t.Fatalf("the published image holds X=%#x Y=%#x; this demonstration expects (X1 %#x, Y2 %#x)", gotX[0], gotY[0], x1[0], y2[0])
	}
	bX, bY := local(b, blockX), local(b, blockY)
	if !bytes.Equal(bX, x0) || !bytes.Equal(bY, y2) {
		t.Fatalf("copy B holds X=%#x Y=%#x; want (X %#x, Y2 %#x)", bX[0], bY[0], x0[0], y2[0])
	}
	aX, aY := local(a, blockX), local(a, blockY)
	if !bytes.Equal(aX, x1) || !bytes.Equal(aY, y0) {
		t.Fatalf("copy A holds X=%#x Y=%#x; want (X1 %#x, Y %#x)", aX[0], aY[0], x1[0], y0[0])
	}
	_ = y1
	t.Logf("THE LIMIT, DEMONSTRATED: the published image is (X1, Y2) = (%#x, %#x); copy A holds (%#x, %#x), copy B holds (%#x, %#x): NEITHER copy holds the published image. One holder, one disk: a clone is outside the rules.", gotX[0], gotY[0], aX[0], aY[0], bX[0], bY[0])
}
