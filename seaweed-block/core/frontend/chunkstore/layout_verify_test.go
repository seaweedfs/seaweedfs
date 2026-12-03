package chunkstore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/protobuf/proto"
)

type filerBlobs struct {
	*fakeFiler
	*fakeBlobs
}

func putFile(t *testing.T, f *fakeFiler, p string, b []byte) {
	t.Helper()
	if err := f.CreateEntry(context.Background(), path.Dir(p), &filerpb.Entry{Name: path.Base(p), Content: b}, true); err != nil {
		t.Fatal(err)
	}
}

func putDir(t *testing.T, f *fakeFiler, p string) {
	t.Helper()
	if err := f.CreateEntry(context.Background(), path.Dir(p), &filerpb.Entry{Name: path.Base(p), IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
}

// a layout volume "v" under /blocks: VOLUME, HEAD, one root naming chunks 0 and 5
func verifyFixtureVolume(t *testing.T) (filerBlobs, layout.VolumeID) {
	f, b := newFakeFiler(), newFakeBlobs()
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	vb, err := layout.Volume{ID: id, Name: "v", Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: layout.VolumeFormat}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	putFile(t, f, path.Join("/blocks", layout.VolumeDir("v", id))+"/"+layout.VolumeName, vb)
	manifest := map[uint64]layout.Ref{}
	putDir(t, f, path.Join("/blocks", layout.VolumeDir("v", id), "pool/0"))
	for _, i := range []uint64{0, 5} {
		d := []byte(strings.Repeat(string(rune('a'+i)), 4*4096))
		c := layout.NameChunk(i, d)
		putFile(t, f, path.Join(path.Join("/blocks", layout.VolumeDir("v", id)), c.Path()), d)
		manifest[i] = layout.Ref{Owner: "v", OwnerID: id, Chunk: c}
	}
	root, segs, err := layout.Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for n, sb := range segs {
		putFile(t, f, path.Join(path.Join("/blocks", layout.VolumeDir("v", id)), n.Path()), sb)
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	putFile(t, f, path.Join(path.Join("/blocks", layout.VolumeDir("v", id)), rn.Path()), rb)
	hb, err := layout.Head{VolumeID: id, Epoch: 1, Holder: "s/r", ClaimID: "c", Activity: layout.Activity{Kind: layout.ActIdle}, Current: &rn}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	putFile(t, f, path.Join("/blocks", layout.VolumeDir("v", id))+"/"+layout.HeadName, hb)
	f.entries[path.Join("/blocks", layout.VolumeDir("v", id), layout.HeadName)].Extended = map[string][]byte{layoutKind: []byte("head"), layoutVolume: []byte(id.String()), layoutGen: []byte("1")}
	return filerBlobs{f, b}, id
}

func TestVerifyLayoutThroughTheAdapter(t *testing.T) {
	fb, id := verifyFixtureVolume(t)
	ctx := context.Background()
	before := snapshotStore(fb)
	r, err := VerifyLayout(ctx, fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthFull, Orphans: true})
	if err != nil || !r.Complete || len(r.Findings) != 0 || r.Chunks != 2 || !r.OrphansChecked {
		t.Fatalf("clean: %+v %v", r, err)
	}
	if after := snapshotStore(fb); after != before {
		t.Fatalf("verify changed the store:\nbefore %s\nafter  %s", before, after)
	}
	extra := layout.NameChunk(9, []byte("zz"))
	putFile(t, fb.fakeFiler, path.Join(path.Join("/blocks", layout.VolumeDir("v", id)), extra.Path()), []byte("zz"))
	c0 := layout.NameChunk(0, []byte(strings.Repeat("a", 4*4096)))
	delete(fb.fakeFiler.entries, path.Join(path.Join("/blocks", layout.VolumeDir("v", id)), c0.Path()))
	before = snapshotStore(fb)
	r, err = VerifyLayout(ctx, fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Orphans: true})
	if err != nil {
		t.Fatal(err)
	}
	if after := snapshotStore(fb); after != before {
		t.Fatalf("verify with findings changed the store: before %s after %s", before, after)
	}
	got := map[string]string{}
	for _, f := range r.Findings {
		got[f.Path] = f.Class
	}
	if got[layout.VolumeDir("v", id)+"/"+c0.Path()] != layout.FindMissing || got[layout.VolumeDir("v", id)+"/"+extra.Path()] != layout.FindOrphan || len(got) != 2 {
		t.Fatalf("findings: %+v", r.Findings)
	}
}

func TestLayoutStoreListPagesAndStaysInBase(t *testing.T) {
	fb, id := verifyFixtureVolume(t)
	s, err := NewLayoutStore(fb.fakeFiler, fb.fakeBlobs, path.Join("/blocks", layout.VolumeDir("v", id)), id)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < verifyListPage+3; i++ {
		putFile(t, fb.fakeFiler, path.Join(path.Join("/blocks", layout.VolumeDir("v", id), "seg"), strings.Repeat("x", 4)+string(rune('A'+i%26))+string(rune('a'+i/26%26))+string(rune('a'+i/676))), []byte("s"))
	}
	names, err := s.List(context.Background(), path.Join("/blocks", layout.VolumeDir("v", id), "seg"))
	if err != nil {
		t.Fatal(err)
	}
	segs := 0
	for n := range fb.fakeFiler.entries {
		if path.Dir(n) == path.Join("/blocks", layout.VolumeDir("v", id), "seg") {
			segs++
		}
	}
	if len(names) != segs || segs <= verifyListPage {
		t.Fatalf("listed %d of %d entries (page %d)", len(names), segs, verifyListPage)
	}
	if _, err := s.List(context.Background(), "/elsewhere"); err == nil {
		t.Fatal("a path outside the store base must be refused")
	}
}

func TestVerifyLayoutNeedsBlobs(t *testing.T) {
	if _, err := VerifyLayout(context.Background(), newFakeFiler(), "/blocks", "v", layout.VerifyOptions{}); err == nil {
		t.Fatal("a filer without blobs must be refused")
	}
}

// snapshotStore is every filer entry (path and bytes) and the blob counters
// except reads, as one comparable string.
func snapshotStore(fb filerBlobs) string {
	fb.fakeFiler.mu.Lock()
	var keys []string
	for p, e := range fb.fakeFiler.entries {
		raw, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(e)
		keys = append(keys, fmt.Sprintf("%s=%x", p, sha256.Sum256(raw)))
	}
	fb.fakeFiler.mu.Unlock()
	sort.Strings(keys)
	puts, _, stored := fb.fakeBlobs.counts()
	return fmt.Sprintf("puts=%d stored=%d %s", puts, stored, strings.Join(keys, ","))
}

type verifyChangingHead struct {
	filerBlobs
	reads int
	mode  string
}

func (f *verifyChangingHead) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	e, err := f.filerBlobs.LookupEntry(ctx, dir, name)
	if name != layout.HeadName || err != nil {
		return e, err
	}
	f.reads++
	e = proto.Clone(e).(*filerpb.Entry)
	if f.mode == "initial-unknown" {
		delete(e.Extended, layoutGen)
	}
	if f.reads >= 2 {
		switch f.mode {
		case "advance":
			e.Extended[layoutGen] = []byte("2")
		case "absent":
			return nil, ErrNotFound
		case "error":
			return nil, fmt.Errorf("injected confirmation failure")
		case "unknown":
			delete(e.Extended, layoutGen)
		}
	}
	return e, nil
}
func TestVerifyLayoutRequiresStableHeadForMissingAndOrphans(t *testing.T) {
	for _, mode := range []string{"stable", "advance", "absent", "error", "unknown", "initial-unknown"} {
		t.Run(mode, func(t *testing.T) {
			fb, id := verifyFixtureVolume(t)
			hp := path.Join("/blocks", layout.VolumeDir("v", id), layout.HeadName)
			fb.fakeFiler.entries[hp].Extended = map[string][]byte{layoutKind: []byte("head"), layoutVolume: []byte(id.String()), layoutGen: []byte("1")}
			c := layout.NameChunk(0, []byte(strings.Repeat("a", 4*4096)))
			delete(fb.fakeFiler.entries, path.Join("/blocks", layout.VolumeDir("v", id), c.Path()))
			extra := layout.NameChunk(9, []byte("orphan"))
			putFile(t, fb.fakeFiler, path.Join("/blocks", layout.VolumeDir("v", id), extra.Path()), []byte("orphan"))
			f := &verifyChangingHead{filerBlobs: fb, mode: mode}
			r, err := VerifyLayout(context.Background(), f, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Orphans: true})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "stable" {
				if !r.Complete || len(r.Findings) != 2 || f.reads != 2 {
					t.Fatalf("stable: %+v reads=%d", r, f.reads)
				}
			} else {
				for _, finding := range r.Findings {
					if finding.Class == layout.FindMissing || finding.Class == layout.FindOrphan {
						t.Fatalf("unstable HEAD published finding: %+v reads=%d", r, f.reads)
					}
				}
				if r.Complete || r.OrphansChecked || r.Incomplete == "" {
					t.Fatalf("unstable pass looks complete: %+v", r)
				}
			}
		})
	}
}

// One directory listed in several pages renews a verify pass's window on
// every page, not only once the whole directory is listed: listPages calls
// onPage after each page.
func TestLayoutStoreListRenewsOnEveryPage(t *testing.T) {
	fb, id := verifyFixtureVolume(t)
	dir := path.Join("/blocks", layout.VolumeDir("v", id), "seg")
	s, err := NewLayoutStore(fb.fakeFiler, fb.fakeBlobs, path.Join("/blocks", layout.VolumeDir("v", id)), id)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < verifyListPage+3; i++ {
		putFile(t, fb.fakeFiler, path.Join(dir, strings.Repeat("x", 4)+string(rune('A'+i%26))+string(rune('a'+i/26%26))+string(rune('a'+i/676))), []byte("s"))
	}
	pages := 0
	names, err := s.listPages(context.Background(), dir, func() { pages++ })
	if err != nil {
		t.Fatal(err)
	}
	want := len(names)/verifyListPage + 1
	if len(names) <= verifyListPage || pages != want {
		t.Fatalf("listed %d names in %d renewals, want one renewal per page (%d pages of %d)", len(names), pages, want, verifyListPage)
	}
}
