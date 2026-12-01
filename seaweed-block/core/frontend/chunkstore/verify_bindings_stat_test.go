package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func verifyBlobFixture(t *testing.T) (filerBlobs, layout.VolumeID) {
	t.Helper()
	fb, id := verifyFixtureVolume(t)
	for p, e := range fb.fakeFiler.entries {
		if !strings.Contains(p, "/pool/") || e.IsDirectory {
			continue
		}
		fid, err := fb.fakeBlobs.Put(context.Background(), e.Content)
		if err != nil {
			t.Fatal(err)
		}
		e.Attributes = &filerpb.FuseAttributes{FileSize: uint64(len(e.Content))}
		e.Chunks = []*filerpb.FileChunk{{FileId: fid, Size: uint64(len(e.Content))}}
		e.Content = nil
	}
	return fb, id
}

func TestVerifyBindingsNeverReadsChunkBodies(t *testing.T) {
	fb, id := verifyBlobFixture(t)
	_, before, _ := fb.fakeBlobs.counts()
	res, err := VerifyLayout(context.Background(), fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthNames})
	if err != nil || !res.Complete || len(res.Findings) != 0 || res.Chunks != 2 {
		t.Fatalf("bindings: %+v, %v", res, err)
	}
	_, after, _ := fb.fakeBlobs.counts()
	if after != before {
		t.Fatalf("bindings read %d chunk bodies; want zero", after-before)
	}
	// Data depth must continue to fetch the two bodies and verify their hashes.
	res, err = VerifyLayout(context.Background(), fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthFull})
	_, full, _ := fb.fakeBlobs.counts()
	if err != nil || !res.Complete || len(res.Findings) != 0 || full-after != 2 {
		t.Fatalf("data: %+v, %v, body reads=%d", res, err, full-after)
	}
	// Same-size damage is invisible to bindings, but must be caught by data depth.
	e := fb.fakeFiler.entries[path.Join("/blocks", layout.VolumeDir("v", id), layout.NameChunk(0, []byte(strings.Repeat("a", 64))).Path())]
	fb.fakeBlobs.data[e.Chunks[0].FileId] = []byte(strings.Repeat("z", 64))
	res, err = VerifyLayout(context.Background(), fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthFull})
	if err != nil || len(res.Findings) != 1 || res.Findings[0].Class != layout.FindCorrupt {
		t.Fatalf("damaged data: %+v, %v", res, err)
	}
}

type verifyLookupCounter struct {
	filerBlobs
	reads map[string]int
}

func (f *verifyLookupCounter) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	f.reads[path.Join(dir, name)]++
	return f.filerBlobs.LookupEntry(ctx, dir, name)
}

func TestVerifyBindingsChecksEachDistinctObjectOnce(t *testing.T) {
	fb, id := verifyBlobFixture(t)
	dir := path.Join("/blocks", layout.VolumeDir("v", id))
	refs := map[uint64]layout.Ref{}
	for _, i := range []uint64{0, 5} {
		refs[i] = layout.Ref{Owner: "v", OwnerID: id, Chunk: layout.NameChunk(i, []byte(strings.Repeat(string(rune('a'+i)), 64)))}
	}
	index := uint64(layout.ShardSize + 1)
	n := layout.NameChunk(index, []byte("snapshot-only"))
	putFile(t, fb.fakeFiler, path.Join(dir, n.Path()), []byte("snapshot-only"))
	refs[index] = layout.Ref{Owner: "v", OwnerID: id, Chunk: n}
	root, segs, err := layout.Build(refs)
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range segs {
		if fb.fakeFiler.entries[path.Join(dir, n.Path())] == nil {
			putFile(t, fb.fakeFiler, path.Join(dir, n.Path()), b)
		}
	}
	rn, raw, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	putFile(t, fb.fakeFiler, path.Join(dir, rn.Path()), raw)
	e := fb.fakeFiler.entries[path.Join(dir, layout.HeadName)]
	h, err := layout.DecodeHead(e.Content, 0, id)
	if err != nil {
		t.Fatal(err)
	}
	h.Snapshots = map[string]layout.Snapshot{"s": {Root: rn}}
	e.Content, err = h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	f := &verifyLookupCounter{filerBlobs: fb, reads: map[string]int{}}
	res, err := VerifyLayout(context.Background(), f, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthNames})
	if err != nil || !res.Complete || len(res.Findings) != 0 || res.Roots != 2 {
		t.Fatalf("shared snapshot objects: %+v, %v", res, err)
	}
	for p, count := range f.reads {
		want := 1
		if path.Base(p) == layout.HeadName {
			want = 2
		}
		if count != want {
			t.Errorf("%s: %d lookups; want %d", p, count, want)
		}
	}
	for _, ref := range refs {
		p := path.Join(dir, ref.Chunk.Path())
		if f.reads[p] != 1 {
			t.Errorf("reachable chunk %s: %d lookups", p, f.reads[p])
		}
	}
}

func TestVerifyBindingsChecksDeclaredSizesAndRefusals(t *testing.T) {
	for _, mode := range []string{"size", "no-attributes", "offset", "empty-fid", "nil-chunk", "multiple-chunks", "directory", "mixed-content", "inline-size", "missing"} {
		t.Run(mode, func(t *testing.T) {
			fb, id := verifyBlobFixture(t)
			p := path.Join("/blocks", layout.VolumeDir("v", id), layout.NameChunk(0, []byte(strings.Repeat("a", 64))).Path())
			e := fb.fakeFiler.entries[p]
			switch mode {
			case "size":
				e.Attributes.FileSize++
			case "no-attributes":
				e.Attributes = nil
			case "offset":
				e.Chunks[0].Offset = 1
			case "empty-fid":
				e.Chunks[0].FileId = ""
			case "nil-chunk":
				e.Chunks[0] = nil
			case "multiple-chunks":
				e.Chunks = append(e.Chunks, e.Chunks[0])
			case "directory":
				e.IsDirectory = true
			case "mixed-content":
				e.Content = []byte("mixed")
			case "inline-size":
				e.Chunks = nil
				e.Content = []byte("short")
			case "missing":
				delete(fb.fakeFiler.entries, p)
			}
			res, err := VerifyLayout(context.Background(), fb, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthNames})
			want := layout.FindCorrupt
			if mode == "missing" {
				want = layout.FindMissing
			}
			if err != nil || !res.Complete || len(res.Findings) != 1 || res.Findings[0].Class != want || res.Findings[0].Path != strings.TrimPrefix(p, "/blocks/") {
				t.Fatalf("%s: %+v, %v; want %s at %s", mode, res, err, want, p)
			}
			_, gets, _ := fb.fakeBlobs.counts()
			if gets != 0 {
				t.Fatalf("bindings read %d bodies", gets)
			}
		})
	}
}

type verifyLookupFailure struct {
	filerBlobs
	err error
}

func (f verifyLookupFailure) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if strings.Contains(dir, "/pool/") {
		return nil, f.err
	}
	return f.filerBlobs.LookupEntry(ctx, dir, name)
}
func TestVerifyBindingsLookupFailureIsNotAMissingObject(t *testing.T) {
	fb, id := verifyBlobFixture(t)
	injected := errors.New("injected filer unavailable")
	res, err := VerifyLayout(context.Background(), verifyLookupFailure{fb, injected}, "/blocks", layout.VolumeDir("v", id), layout.VerifyOptions{Depth: layout.DepthNames})
	if !errors.Is(err, injected) || res.Complete || len(res.Findings) != 0 {
		t.Fatalf("lookup failure: %+v, %v", res, err)
	}
}

type verifyPayloadCounter struct {
	Filer
	Blobs
	payloads                    map[string]bool
	payloadReads, metadataReads int
}

func (f *verifyPayloadCounter) Get(ctx context.Context, fid string) ([]byte, error) {
	if f.payloads[fid] {
		f.payloadReads++
	} else {
		f.metadataReads++
	}
	return f.Blobs.Get(ctx, fid)
}
func TestVerifyBindingsProductionMetadataStillDecodes(t *testing.T) {
	ctx := context.Background()
	c, source, _, _ := cleanFixture(t)
	target := newRef(t, "restored")
	if _, err := c.Restore(ctx, source, "s", target); err != nil {
		t.Fatal(err)
	}
	entries, err := c.f.ListEntries(ctx, path.Join(c.base, source.Dir(), layout.PoolDir, "0"), "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	f := &verifyPayloadCounter{Filer: c.f, Blobs: c.b, payloads: map[string]bool{}}
	for _, e := range entries {
		for _, chunk := range e.Chunks {
			f.payloads[chunk.FileId] = true
		}
	}
	if len(f.payloads) == 0 {
		t.Fatal("production fixture has no blob-backed chunks")
	}
	for _, v := range []VolumeRef{source, target} {
		res, err := VerifyLayout(ctx, f, c.base, v.Dir(), layout.VerifyOptions{Depth: layout.DepthNames})
		if err != nil || !res.Complete || len(res.Findings) != 0 || res.Chunks != 1 {
			t.Fatalf("%s bindings: %+v, %v", v.Name, res, err)
		}
	}
	if f.payloadReads != 0 || f.metadataReads == 0 {
		t.Fatalf("body reads: payload=%d metadata=%d; only manifests need body decoding", f.payloadReads, f.metadataReads)
	}
	res, err := VerifyLayout(ctx, f, c.base, target.Dir(), layout.VerifyOptions{Depth: layout.DepthFull})
	if err != nil || !res.Complete || len(res.Findings) != 0 || f.payloadReads != 1 {
		t.Fatalf("restore data: %+v, %v, payload reads=%d", res, err, f.payloadReads)
	}
}
