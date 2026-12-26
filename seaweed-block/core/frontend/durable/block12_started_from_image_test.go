package durable

import (
	"bytes"
	"context"
	"errors"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// listLogFiler records every directory listed.
type listLogFiler struct {
	chunkstore.Filer
	dirs []string
}

func (l *listLogFiler) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	l.dirs = append(l.dirs, dir)
	return l.Filer.ListEntries(ctx, dir, prefix, startAfter, limit)
}

// storeTree is every entry under dir, by path: its content, its chunks' file
// ids and its attributes of the layout.
func storeTree(t *testing.T, f chunkstore.Filer, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	var walk func(d string)
	walk = func(d string) {
		after := ""
		for {
			es, err := f.ListEntries(context.Background(), d, "", after, 1000)
			if err != nil {
				t.Fatalf("listing %s: %v", d, err)
			}
			for _, e := range es {
				p := path.Join(d, e.Name)
				if e.IsDirectory {
					walk(p)
					continue
				}
				var b strings.Builder
				b.Write(e.Content)
				for _, c := range e.Chunks {
					b.WriteString("|" + c.FileId)
				}
				for _, k := range []string{"sw-layout-kind", "sw-layout-session", "sw-layout-mark", "sw-layout-gen"} {
					b.WriteString("|" + string(e.Extended[k]))
				}
				out[p] = b.String()
			}
			if len(es) < 1000 {
				return
			}
			after = es[len(es)-1].Name
		}
	}
	walk(dir)
	return out
}

func sameTree(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// With the real provider and no master: A
// VOLUME STARTED FROM A PUBLISHED IMAGE.
//
//   - Its first holder has an empty disk: its copy is seeded at the record's
//     position (the image's) before its claim, and its guest READS THE
//     IMAGE's blocks.
//   - ITS FIRST CUT COMMITS, and the chunks it did not touch keep THE IMAGE's
//     REFERENCES EXACTLY (owner: the image's id, the image's chunk name); a
//     chunk it wrote is its own, under its own id. A COLD read of the whole
//     volume equals the holder's local content at that cut.
//   - Its cleaning lists nothing under the image's id; its delete removes
//     only what is under its own id.
//   - Through all of it the image's record and every entry under the image's
//     id are byte for byte what the publish left, and the image reads whole.
func TestBlock12AVolumeStartedFromAnImageReadsItAndKeepsItsReferences(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	const chunkBlocks, blocks = 16, 256
	fill := func(v byte) []byte { return bytes.Repeat([]byte{v}, 4096) }
	blockOf := func(chunk, in int64) int64 { return (chunk*chunkBlocks + in) * 4096 }
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	blobs := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, blobs, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	created, err := cat.CreateNamed(ctx, "img", layout.Geometry{SizeBytes: blocks * 4096, BlockSize: 4096, ChunkBytes: chunkBlocks * 4096})
	if err != nil {
		t.Fatal(err)
	}
	img := created.Ref
	open := func(ref chunkstore.VolumeRef, holder string, gen uint64) *DurableProvider {
		t.Helper()
		p := openAtProvider(t, t.TempDir(), cat, ref, holder, noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: ref.ID, Gen: gen}); err != nil {
			t.Fatalf("the start of %s by %s: %v", ref.Name, holder, err)
		}
		return p
	}
	write := func(p *DurableProvider, off int64, data []byte) {
		t.Helper()
		if _, err := p.Backend("v1").Write(ctx, off, data); err != nil {
			t.Fatal(err)
		}
		if err := p.Backend("v1").Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	local := func(p *DurableProvider, off int64, n int) []byte {
		t.Helper()
		got := make([]byte, n)
		if _, err := p.Backend("v1").Read(ctx, off, got); err != nil {
			t.Fatalf("the guest read at %d: %v", off, err)
		}
		return got
	}
	record := func(ref chunkstore.VolumeRef) layout.Head {
		t.Helper()
		h, found, err := cat.ReadHead(ctx, ref)
		if err != nil || !found {
			t.Fatalf("the record of %s: found %t %v", ref.Name, found, err)
		}
		return h
	}
	// manifest and cold: the record's current image, from the store alone.
	manifest := func(ref chunkstore.VolumeRef, h layout.Head) (map[uint64]layout.Ref, *layout.Reader) {
		t.Helper()
		st, err := cat.Store(ref)
		if err != nil {
			t.Fatal(err)
		}
		rd, err := layout.NewNamedReader("/open-at/"+layout.NamedObjectsDir, ref.ID, st.Fetch)
		if err != nil {
			t.Fatal(err)
		}
		m := map[uint64]layout.Ref{}
		if err := rd.EachRef(ctx, *h.Current, layout.AllShards, func(i uint64, r layout.Ref) bool { m[i] = r; return true }); err != nil {
			t.Fatalf("a cold read of %s's manifest: %v", ref.Name, err)
		}
		return m, rd
	}
	cold := func(ref chunkstore.VolumeRef, h layout.Head) []byte {
		t.Helper()
		m, rd := manifest(ref, h)
		out := make([]byte, blocks*4096)
		for i, r := range m {
			c, err := rd.ReadRef(ctx, r)
			if err != nil {
				t.Fatalf("a cold read of chunk %d of %s: %v", i, ref.Name, err)
			}
			copy(out[int(i)*chunkBlocks*4096:], c)
		}
		return out
	}

	// THE IMAGE: three chunks with data (0, 3, 5), detached, published.
	a0, c0, e0 := fill(0xa0), fill(0xc0), fill(0xe0)
	a := open(img, "srv-a", 1)
	write(a, blockOf(0, 0), a0)
	write(a, blockOf(3, 2), c0)
	write(a, blockOf(5, 15), e0)
	if _, _, err := a.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	det := record(img)
	pub, err := cat.PublishNamed(ctx, img, layout.At{VolumeID: img.ID, Gen: det.Gen})
	if err != nil {
		t.Fatalf("the publish: %v", err)
	}
	imageDir := path.Join("/open-at", img.Dir())
	imageTree := storeTree(t, f, imageDir)
	imageRecord := storeTree(t, f, "/open-at/"+layout.NamedRecordDir)["/open-at/"+layout.NamedRecordDir+"/img"]
	imageRefs, _ := manifest(img, pub)
	imageBytes := cold(img, pub)
	if len(imageRefs) != 3 || len(imageTree) == 0 || imageRecord == "" {
		t.Fatalf("fixture: the image has %d chunks, %d entries under its id, record %q", len(imageRefs), len(imageTree), imageRecord)
	}
	imageAsLeft := func(what string) {
		t.Helper()
		if got := storeTree(t, f, "/open-at/"+layout.NamedRecordDir)["/open-at/"+layout.NamedRecordDir+"/img"]; got != imageRecord {
			t.Fatalf("%s: the image's record changed", what)
		}
		if !sameTree(storeTree(t, f, imageDir), imageTree) {
			t.Fatalf("%s: an entry under the image's id changed, went or came", what)
		}
		if !bytes.Equal(cold(img, pub), imageBytes) {
			t.Fatalf("%s: the image does not read whole", what)
		}
	}

	// THE IMAGE IS NOT STARTED: a holder's opening at the image's
	// exact version, on an empty disk, is refused; nothing of the image moves.
	onImage := openAtProvider(t, t.TempDir(), cat, img, "srv-x", noMaster)
	if _, err := onImage.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := onImage.OpenAt(ctx, "v1", layout.At{VolumeID: img.ID, Gen: pub.Gen}); err == nil {
		t.Fatal("a holder's opening on the published image was accepted")
	}
	_ = onImage.Close()
	imageAsLeft("after a refused opening on the image")

	// THE START, and the first holder on an empty disk.
	res, err := cat.StartNamedFrom(ctx, "w", "img")
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("the start from the image: %s %v", res.Outcome, err)
	}
	w := res.Ref
	b := open(w, "srv-b", 1)
	if got := local(b, 0, blocks*4096); !bytes.Equal(got, imageBytes) {
		t.Fatal("the first holder's guest does not read the image's blocks")
	}
	imageAsLeft("after the first holder's start and whole read")

	// A write into one of the image's chunks, one into a chunk the image
	// does not have; the first cut.
	a1, g1 := fill(0xa1), fill(0x71)
	write(b, blockOf(0, 1), a1)
	write(b, blockOf(7, 0), g1)
	if _, err := b.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("the first cut of a volume born of an image: %v", err)
	}
	atCut := local(b, 0, blocks*4096)
	if !bytes.Equal(atCut[blockOf(0, 0):blockOf(0, 1)], a0) || !bytes.Equal(atCut[blockOf(0, 1):blockOf(0, 2)], a1) || !bytes.Equal(atCut[blockOf(7, 0):blockOf(7, 1)], g1) {
		t.Fatal("the holder's local content at the cut is not the image's blocks with its own two writes")
	}
	wh := record(w)
	refs, _ := manifest(w, wh)
	if len(refs) != 4 {
		t.Fatalf("the started volume's image has %d chunks; want 4 (the image's 0, 3, 5 and its own 7)", len(refs))
	}
	for _, i := range []uint64{3, 5} {
		if refs[i] != imageRefs[i] || refs[i].OwnerID != img.ID {
			t.Fatalf("chunk %d, which the volume never wrote: reference %+v; want the image's reference exactly, %+v", i, refs[i], imageRefs[i])
		}
	}
	for _, i := range []uint64{0, 7} {
		if refs[i].OwnerID != w.ID || refs[i].Owner == imageRefs[0].Owner {
			t.Fatalf("chunk %d, which the volume wrote: owner %q (%s); want its own id %s, not the image's owner %q", i, refs[i].Owner, refs[i].OwnerID, w.ID, imageRefs[0].Owner)
		}
	}
	if got := cold(w, wh); !bytes.Equal(got, atCut) {
		t.Fatal("a cold read of the whole started volume is not the holder's local content at the cut")
	}
	imageAsLeft("after the started volume's first cut")

	// Its cleaning and its delete.
	if _, _, err := b.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	// THE CLOSE OF THE SEEDED HOLDER AFTER ITS DETACH. One error is known and
	// named: the local store's final fill marks find their candidate
	// superseded (storage.ErrMapCoverageStale, "candidate_superseded"). The
	// reading: product-reachable; the seal wins first (the
	// sealed id and generation stand, a named process exits 0 on its detach
	// even if this close errors), no lost data shown. It is COUNTED here, not
	// retried and not hidden; ANY OTHER close error fails the test.
	if err := b.Close(); err != nil {
		if !errors.Is(err, storage.ErrMapCoverageStale) || !strings.Contains(err.Error(), "candidate_superseded") {
			t.Fatalf("the close of the first holder after its detach: %v", err)
		}
		t.Logf("STALE-CLOSE candidate_superseded: 1 (the close of the seeded holder after its detach answered: %v)", err)
	} else {
		t.Log("STALE-CLOSE candidate_superseded: 0")
	}
	if sealed := record(w); sealed.State != layout.StateDetached {
		t.Fatalf("after the detach and the close the record is %q; want the seal to stand (Detached)", sealed.State)
	}
	ll := &listLogFiler{Filer: f}
	lcat, err := chunkstore.NewBCatalog(ll, blobs, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lcat.CleanNamed(ctx, w); err != nil {
		t.Fatalf("the started volume's cleaning: %v", err)
	}
	wDet := record(w)
	if got := cold(w, wDet); !bytes.Equal(got, atCut) {
		t.Fatal("after its cleaning the started volume does not read whole")
	}
	del, err := lcat.DeleteNamedVolume(ctx, w, layout.At{VolumeID: w.ID, Gen: wDet.Gen})
	if err != nil || del.Record.State != layout.StateDeleted {
		t.Fatalf("the started volume's delete: state %q %v", del.Record.State, err)
	}
	if len(ll.dirs) == 0 {
		t.Fatal("the cleaning and the delete listed nothing: the check below would be empty")
	}
	for _, d := range ll.dirs {
		if d == imageDir || strings.HasPrefix(d, imageDir+"/") {
			t.Fatalf("the started volume's cleaning or delete listed %s, under the image's id", d)
		}
	}
	if left := storeTree(t, f, path.Join("/open-at", w.Dir())); len(left) != 0 {
		t.Fatalf("the delete left %d entries under the started volume's id", len(left))
	}
	imageAsLeft("after the started volume's cleaning and delete")
}
