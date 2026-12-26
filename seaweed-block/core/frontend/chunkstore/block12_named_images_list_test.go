package chunkstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE LISTING OF PUBLISHED IMAGES IS A READ. It returns
// every published image by name, with its id, generation and geometry, from
// the records under names/; a volume that is not published (plain, or started
// from an image) is not in it. It writes nothing and lists nothing under
// ids/. A record under names/ that cannot be read as a record fails the
// listing by its name: an image is never silently left out.
func TestBlock12ListPublishedImagesIsARead(t *testing.T) {
	ctx := context.Background()
	lh, det := publishFixture(t)
	dl := &dirLog{Filer: lh.ff}
	cat, err := NewBCatalog(dl, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := cat.ListPublishedImages(ctx); err != nil || len(got) != 0 {
		t.Fatalf("the listing before any publish: %+v %v; want none", got, err)
	}
	img, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen})
	if err != nil {
		t.Fatal(err)
	}
	geo, _ := img.Birth()
	createNamed(t, ctx, lh.cat, "plain", geo)
	if _, err := lh.cat.StartNamedFrom(ctx, "started", "v"); err != nil {
		t.Fatal(err)
	}
	before, updates := lh.entriesUnder("/"), lh.ff.updates
	dl.dirs = nil
	got, err := cat.ListPublishedImages(ctx)
	if err != nil {
		t.Fatalf("the listing: %v", err)
	}
	if len(got) != 1 || got[0].Name != "v" || got[0].ID != lh.v.ID || got[0].Gen != img.Gen || got[0].Geometry != geo {
		t.Fatalf("the listing: %+v; want exactly the image v (id %s, generation %d, geometry %+v)", got, lh.v.ID, img.Gen, geo)
	}
	if !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
		t.Fatal("the listing wrote to the store")
	}
	for _, d := range dl.dirs {
		if d != "/blocks/"+layout.NamedRecordDir {
			t.Fatalf("the listing listed %s; want only the records' directory", d)
		}
	}
	plantBytes(lh.ff, "/blocks/"+layout.NamedRecordDir+"/broken", []byte("not a record"))
	if got, err := cat.ListPublishedImages(ctx); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("the listing over a record that cannot be read: %+v %v; want an error naming it", got, err)
	}
}

// THE LIST CHAIN's PUBLISH (layout RunPublishList) HAS
// NO PRODUCT CALLER, and gets none here: the listing of images is a read of
// records and never that transition.
func TestBlock12RunPublishListKeepsNoProductCaller(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	for _, top := range []string{"core", "cmd"} {
		err := filepath.Walk(filepath.Join(root, top), func(p string, fi os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if fi.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			for i, line := range bytes.Split(src, []byte("\n")) {
				if bytes.Contains(line, []byte("RunPublishList(")) && !bytes.HasPrefix(line, []byte("func RunPublishList(")) {
					t.Errorf("%s:%d calls RunPublishList: %s", filepath.ToSlash(p), i+1, bytes.TrimSpace(line))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
