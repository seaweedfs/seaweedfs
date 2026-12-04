package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The v1.0.0 filer entries of one volume's life: what the layout store
// writes (VOLUME, HEAD and object entries) and the attributes that decide
// the commit check and cleaning (kind, volume, generation, session, mark).
// testdata/golden-v1.0.0/entries.json was written by this generator on the
// v1.0.0 tag checkout (see the README there); it is never regenerated on
// main.

const goldenEntriesFile = "testdata/golden-v1.0.0/entries.json"

const goldenFixMessage = "the filer entries or their attributes changed from v1.0.0. Fix it by restoring the writer, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

// goldenEntriesAtV100 is entries.json's git blob hash as written on the
// v1.0.0 tag checkout.
const goldenEntriesAtV100 = "84cf8a9781c7526919164ad8fd595fb53094e5d2"

// goldenEntry is one filer entry, without its times.
type goldenEntry struct {
	Path     string            `json:"path"`
	Dir      bool              `json:"dir,omitempty"`
	Content  string            `json:"content,omitempty"` // base64
	Chunks   []string          `json:"chunks,omitempty"`  // file ids
	Extended map[string]string `json:"extended,omitempty"`
}

// goldenVolumeLife runs one volume's life through the v1.0.0 kernel steps:
// create, claim, a snap session writing one chunk, its segment and root,
// the commit, then a cleaning mark on the chunk (the segment and root stay
// unmarked). It returns the filer.
func goldenVolumeLife(t *testing.T) (*fakeFiler, VolumeRef) {
	t.Helper()
	ctx := context.Background()
	f := newFakeFiler()
	c, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	var id layout.VolumeID
	for i := range id {
		id[i] = 0x20 + byte(i)
	}
	v := VolumeRef{Name: "gv", ID: id}
	g := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	if _, err := c.CreateVolume(ctx, v, g); err != nil {
		t.Fatal(err)
	}
	s, err := c.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "node-a/r1", ClaimID: "claim-1"}
	if _, err := layout.Start(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: me.Holder}, layout.LocalRoot{Geometry: g, ClaimID: me.ClaimID, Fresh: true, CanStartFrom: anyStart}); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunBegin(ctx, s, me, "s-1"); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x5a}, int(g.ChunkBytes))
	ch := layout.NameChunk(1, data)
	if err := layout.EnsureObject(ctx, s, ch.Path(), data, "s-1"); err != nil {
		t.Fatal(err)
	}
	next := map[uint64]layout.Ref{1: {Owner: v.Name, OwnerID: v.ID, Chunk: ch}}
	root, segs, err := layout.Build(next)
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range segs {
		if err := layout.EnsureObject(ctx, s, n.Path(), b, "s-1"); err != nil {
			t.Fatal(err)
		}
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := layout.EnsureObject(ctx, s, rn.Path(), rb, "s-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunCommit(ctx, s, s, v.Name, me, layout.CommitRequest{Session: "s-1", Next: next, Position: 1, Snapshot: "daily"}, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	meta, found, err := s.Stat(ctx, ch.Path())
	if err != nil || !found {
		t.Fatalf("stat the chunk: found=%t %v", found, err)
	}
	if err := s.Mark(ctx, ch.Path(), meta, "m-1"); err != nil {
		t.Fatal(err)
	}
	return f, v
}

func goldenDump(f *fakeFiler) []goldenEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []goldenEntry
	for p, e := range f.entries {
		g := goldenEntry{Path: p, Dir: e.IsDirectory}
		if len(e.Content) > 0 {
			g.Content = base64.StdEncoding.EncodeToString(e.Content)
		}
		for _, c := range e.Chunks {
			g.Chunks = append(g.Chunks, c.FileId)
		}
		if len(e.Extended) > 0 {
			g.Extended = map[string]string{}
			for k, v := range e.Extended {
				g.Extended[k] = string(v)
			}
		}
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func goldenJSON(t *testing.T, es []goldenEntry) []byte {
	t.Helper()
	b, err := json.MarshalIndent(es, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	return append(b, '\n')
}

// TestWriteGoldenV100Entries writes entries.json when SW_GOLDEN_WRITE names
// a directory. It is run once, on the v1.0.0 tag checkout; on main it is a
// no-op.
func TestWriteGoldenV100Entries(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixture")
	}
	f, _ := goldenVolumeLife(t)
	if err := os.WriteFile(filepath.Join(dir, "entries.json"), goldenJSON(t, goldenDump(f)), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readGoldenEntries(t *testing.T) ([]byte, []goldenEntry) {
	t.Helper()
	raw, err := os.ReadFile(goldenEntriesFile)
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n")) // a text fixture; git stores it with LF
	var es []goldenEntry
	if err := json.Unmarshal(raw, &es); err != nil {
		t.Fatalf("entries.json: %v", err)
	}
	return raw, es
}

// The fixture is the file written on the v1.0.0 tag.
func TestGoldenEntriesAreTheV100File(t *testing.T) {
	raw, _ := readGoldenEntries(t)
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(raw))
	h.Write(raw)
	if got := hex.EncodeToString(h.Sum(nil)); got != goldenEntriesAtV100 {
		t.Fatalf("entries.json: blob %s, written on v1.0.0 as %s: %s", got, goldenEntriesAtV100, goldenFixMessage)
	}
}

// Today's store writes the v1.0.0 entries and attributes for the same life.
func TestLayoutStoreWritesTheV100Entries(t *testing.T) {
	f, _ := goldenVolumeLife(t)
	got := goldenDump(f)
	_, want := readGoldenEntries(t)
	g, w := goldenJSON(t, got), goldenJSON(t, want)
	if !bytes.Equal(g, w) {
		t.Fatalf("%s\n got:\n%s\nwant:\n%s", goldenFixMessage, g, w)
	}
}

// Today's store reads the v1.0.0 entries: the VOLUME, the committed HEAD
// with its snapshot, and every object's attributes. v1.0.0 writes the mark
// attribute on every object, empty while unmarked: the segment and root read
// as unmarked, the chunk with its mark. An object with no mark attribute at
// all reads as unmarked too.
func TestLayoutStoreReadsTheV100Entries(t *testing.T) {
	ctx := context.Background()
	_, es := readGoldenEntries(t)
	f := newFakeFiler()
	for _, e := range es {
		pe := &filerpb.Entry{Name: filepath.Base(e.Path), IsDirectory: e.Dir}
		if e.Content != "" {
			b, err := base64.StdEncoding.DecodeString(e.Content)
			if err != nil {
				t.Fatal(err)
			}
			pe.Content = b
		}
		for _, id := range e.Chunks {
			pe.Chunks = append(pe.Chunks, &filerpb.FileChunk{FileId: id})
		}
		if e.Extended != nil {
			pe.Extended = map[string][]byte{}
			for k, v := range e.Extended {
				pe.Extended[k] = []byte(v)
			}
		}
		f.entries[e.Path] = pe
	}
	c, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	var id layout.VolumeID
	for i := range id {
		id[i] = 0x20 + byte(i)
	}
	s, err := c.Store(VolumeRef{Name: "gv", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	vol, found, err := s.ReadVolumeRecord(ctx)
	if err != nil || !found || vol.ID != id {
		t.Fatalf("VOLUME: %+v found=%t %v: %s", vol, found, err, goldenFixMessage)
	}
	h, found, err := s.ReadHead(ctx)
	if err != nil || !found || h.Current == nil || h.Position != 1 || h.Holder != "node-a/r1" || h.Activity.Kind != layout.ActIdle {
		t.Fatalf("HEAD: %+v found=%t %v: %s", h, found, err, goldenFixMessage)
	}
	if _, ok := h.Snapshots["daily"]; !ok {
		t.Fatalf("HEAD lost its snapshot: %+v: %s", h, goldenFixMessage)
	}
	marked, unmarked := 0, 0
	for _, e := range es {
		rel, ok := relOfObject(e.Path)
		if !ok {
			continue
		}
		meta, found, err := s.Stat(ctx, rel)
		if err != nil || !found || meta.Volume != id || meta.Session != "s-1" {
			t.Fatalf("object %s: %+v found=%t %v: %s", rel, meta, found, err, goldenFixMessage)
		}
		hasMark := e.Extended[layoutMark] != ""
		switch {
		case hasMark && meta.Mark == "m-1":
			marked++
		case !hasMark && meta.Mark == "":
			unmarked++
		default:
			t.Fatalf("object %s: mark %q, fixture has mark attribute %t: %s", rel, meta.Mark, hasMark, goldenFixMessage)
		}
	}
	if marked != 1 || unmarked < 2 {
		t.Fatalf("read %d marked and %d unmarked objects; the fixture has 1 marked and the segment and root unmarked", marked, unmarked)
	}
	// The same entries with the mark attribute removed from every unmarked
	// object read unmarked, not as an error.
	for p, e := range f.entries {
		if rel, ok := relOfObject(p); ok && string(e.Extended[layoutMark]) == "" {
			delete(e.Extended, layoutMark)
			meta, found, err := s.Stat(ctx, rel)
			if err != nil || !found || meta.Mark != "" || meta.Session != "s-1" {
				t.Fatalf("object %s with no mark attribute: %+v found=%t %v", rel, meta, found, err)
			}
		}
	}
}

// relOfObject is an object entry's path relative to the volume's directory
// (pool, segment and root objects).
func relOfObject(p string) (string, bool) {
	for _, kind := range []string{"/pool/", "/seg/", "/root/"} {
		if i := indexOf(p, kind); i >= 0 {
			return p[i+1:], true
		}
	}
	return "", false
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
