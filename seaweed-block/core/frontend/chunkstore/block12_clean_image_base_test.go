package chunkstore

import (
	"context"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// dirLog records every directory listed.
type dirLog struct {
	Filer
	dirs []string
}

func (d *dirLog) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	d.dirs = append(d.dirs, dir)
	return d.Filer.ListEntries(ctx, dir, prefix, startAfter, limit)
}

// A VOLUME STARTED FROM AN IMAGE NEVER CLEANS UNDER THE IMAGE'S u:
// the volume's root names a chunk of the image (owner: the
// image's id, under ids/<image id>/). Its named cleaning lists only its own
// directory, deletes its own garbage, and never lists, deletes or counts
// an object under the image's directory: the image's chunk the new root
// names stays, and so does one no root names. (No product path starts a
// volume from an image yet: the birth and the root are planted.)
func TestBlock12CleaningAVolumeBornOfAnImageNeverTouchesTheImagesObjects(t *testing.T) {
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: lrBlocks * 4096, BlockSize: 4096, ChunkBytes: lrChunkBlocks * 4096}
	img := createNamed(t, ctx, cat, "img", geo)
	imgDir := "/blocks/" + img.Dir() + "/"
	referenced := layout.NameChunk(0, []byte("image chunk"))
	referenced.SessionGen = 1
	unreferenced := layout.NameChunk(1, []byte("image chunk no root of v names"))
	unreferenced.SessionGen = 1
	poolDirs(t, ff, img)
	plantBytes(ff, imgDir+referenced.Path(), []byte("image chunk"))
	plantFile(ff, imgDir+unreferenced.Path())

	// v, born of img: its root names the image's chunk and one of its own.
	vID, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	birth, err := layout.NamedBirthFrom(vID, geo, img.ID)
	if err != nil {
		t.Fatal(err)
	}
	plantRecordAt(t, ff, "/blocks/names", "v", birth, 1)
	v, _, err := cat.OpenNamed(ctx, "v")
	if err != nil {
		t.Fatal(err)
	}
	vDir := "/blocks/" + v.Dir() + "/"
	own := layout.NameChunk(1, []byte("v's own chunk"))
	own.SessionGen = 2
	ownGarbage := layout.NameChunk(2, []byte("v's aborted upload"))
	ownGarbage.SessionGen = 2
	root, segs, err := layout.BuildAt(map[uint64]layout.Ref{
		0: {Owner: img.ID.String(), OwnerID: img.ID, Chunk: referenced},
		1: {Owner: v.ID.String(), OwnerID: v.ID, Chunk: own},
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRootAt(root, 2)
	if err != nil {
		t.Fatal(err)
	}
	poolDirs(t, ff, v)
	plantBytes(ff, vDir+rn.Path(), rb)
	for sn, b := range segs {
		plantBytes(ff, vDir+sn.Path(), b)
	}
	plantFile(ff, vDir+own.Path())
	plantFile(ff, vDir+ownGarbage.Path())
	detached := birth
	detached.State = layout.StateDetached
	detached.Current = &rn
	detached.Gen = 3
	plantRecordAt(t, ff, "/blocks/names", "v", detached, 3)

	dl := &dirLog{Filer: ff}
	lcat, err := NewBCatalog(dl, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := lcat.CleanNamed(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("cleaned %s: deleted %v; listed %d directories", v.ID, res.Deleted, len(dl.dirs))
	for _, d := range dl.dirs {
		if strings.HasPrefix(d+"/", imgDir) {
			t.Fatalf("the cleaning of v listed %s, under the image's directory", d)
		}
	}
	for _, rel := range res.Deleted {
		if strings.Contains(rel, img.ID.String()) {
			t.Fatalf("the cleaning of v reports deleting %s", rel)
		}
	}
	has := func(p string) bool {
		ff.mu.Lock()
		defer ff.mu.Unlock()
		_, ok := ff.entries[p]
		return ok
	}
	if !has(imgDir+referenced.Path()) || !has(imgDir+unreferenced.Path()) {
		t.Fatalf("an image object was deleted: referenced kept %t, unreferenced kept %t", has(imgDir+referenced.Path()), has(imgDir+unreferenced.Path()))
	}
	if !has(vDir+own.Path()) || has(vDir+ownGarbage.Path()) {
		t.Fatalf("v's own objects: named kept %t, garbage deleted %t; want the cleaning to have run on v", has(vDir+own.Path()), !has(vDir+ownGarbage.Path()))
	}
	// The image reads whole after the cleaning: v's chunk 0, read through
	// v's named reader, is the image's bytes under the image's id.
	fetch := func(_ context.Context, p string) ([]byte, bool, error) {
		ff.mu.Lock()
		defer ff.mu.Unlock()
		e, ok := ff.entries[p]
		if !ok {
			return nil, false, nil
		}
		return e.Content, true, nil
	}
	rd, err := layout.NewNamedReader(path.Join("/blocks", layout.NamedObjectsDir), v.ID, fetch)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rd.ReadRef(ctx, layout.Ref{Owner: img.ID.String(), OwnerID: img.ID, Chunk: referenced}); err != nil || string(got) != "image chunk" {
		t.Fatalf("v's read of the image's chunk after the cleaning: %q %v; want the image's bytes", got, err)
	}
}

func plantBytes(ff *fakeFiler, p string, b []byte) {
	ff.mu.Lock()
	ff.entries[p] = &filerpb.Entry{Name: p[strings.LastIndexByte(p, '/')+1:], Content: b}
	ff.mu.Unlock()
}
