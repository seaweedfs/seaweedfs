package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"path"
	"sort"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestLayoutListAbsentHEAD(t *testing.T) {
	s, f, b := layoutStoreFixture(t)
	ctx := context.Background()
	me := layout.HolderID{Epoch: 1, Holder: "holder", ClaimID: "claim"}
	if _, err := layout.StageListPage(ctx, s, me, "s1", layout.ListPage{}); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	if _, err := layout.RunPublishList(ctx, s, me, "s1", 1, layout.ListCursor{}); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	if _, err := layout.ConsumeListPage(ctx, s, me, "clean", func(context.Context, layout.ListPage) error { t.Fatal("executor ran"); return nil }); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	puts, _, _ := b.counts()
	if len(f.written) != 0 || puts != 0 {
		t.Fatal("absent HEAD was recreated or uploaded")
	}
}

func TestLayoutDeleteIntentAbsentHEAD(t *testing.T) {
	s, f, b := layoutStoreFixture(t)
	ctx := context.Background()
	p := layout.ListPage{VolumeID: s.id, Kind: layout.ListSnapshotDeleteIntent, Producer: "delete-1", Generation: 1, Pages: 1, Target: &layout.SnapshotTarget{Name: "daily", Gen: 1}, Entries: []string{(layout.RootName{Hash: layout.Sum([]byte("root"))}).Path()}}
	ref, _ := p.Ref()
	c := layout.ListCursor{Ref: ref, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Target: p.Target}
	if _, err := layout.StageSnapshotDeletePage(ctx, s, 0, p); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	if _, err := layout.RunDeleteSnapshotWithIntent(ctx, s, 0, c); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	if _, err := layout.RunConsumeSnapshotDeleteIntent(ctx, s, nil); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatal(err)
	}
	puts, _, _ := b.counts()
	if len(f.written) != 0 || puts != 0 {
		t.Fatal("absent HEAD created metadata")
	}
}

func TestLayoutSnapshotDeleteIntentResumesWithoutReceipt(t *testing.T) {
	s, f, _ := layoutStoreFixture(t)
	ctx := context.Background()
	n := layout.NameChunk(1, []byte("old"))
	root, segs, err := layout.Build(map[uint64]layout.Ref{1: {Owner: "v", OwnerID: s.id, Chunk: n}})
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	entries := []string{n.Path(), rn.Path()}
	if err := s.Create(ctx, n.Path(), []byte("old"), "seed"); err != nil {
		t.Fatal(err)
	}
	if err := s.Create(ctx, rn.Path(), rb, "seed"); err != nil {
		t.Fatal(err)
	}
	for sn, raw := range segs {
		if err := s.Create(ctx, sn.Path(), raw, "seed"); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, sn.Path())
	}
	sort.Strings(entries)
	v := layout.Volume{ID: s.id, Name: "v", Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: layout.VolumeFormat}
	vr, err := v.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := f.CreateEntry(ctx, s.root, layoutEntry(layout.VolumeName, vr), true); err != nil {
		t.Fatal(err)
	}
	h := layout.Unclaimed(s.id, nil)
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"daily": {Root: rn, Gen: 1}}
	if err := s.UpdateHead(ctx, 0, h, layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	p := layout.ListPage{VolumeID: s.id, Kind: layout.ListSnapshotDeleteIntent, Producer: "delete-1", Generation: 2, Pages: 1, Target: &layout.SnapshotTarget{Name: "daily", Gen: 1}, Entries: entries}
	ref, err := layout.StageSnapshotDeletePage(ctx, s, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	c := layout.ListCursor{Ref: ref, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Target: p.Target}
	h, err = layout.RunDeleteSnapshotWithIntent(ctx, s, 1, c)
	if err != nil || h.List == nil || len(h.Snapshots) != 0 {
		t.Fatalf("unlink/intent: %+v %v", h, err)
	}
	// A fresh adapter/reader has no receipt store or original executor state.
	reopened, err := NewLayoutStore(s.f, s.b, s.root, s.id)
	if err != nil {
		t.Fatal(err)
	}
	r, err := layout.NewReader("/blocks", "v", reopened.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	h, err = layout.RunConsumeSnapshotDeleteIntent(ctx, reopened, r)
	if err != nil || h.List != nil || h.Holder != "" || h.Epoch != 0 {
		t.Fatalf("resume claimed or incomplete: %+v %v", h, err)
	}
	for _, rel := range entries {
		if _, found, err := reopened.Stat(ctx, rel); err != nil || found {
			t.Fatalf("not reclaimed %s: %v %v", rel, found, err)
		}
	}
}

func TestLayoutStoreListPageDataBeforeEntryAndBoundedRead(t *testing.T) {
	s, f, b := layoutStoreFixture(t)
	ctx := context.Background()
	p := layout.ListPage{VolumeID: s.id, Kind: layout.ListDrop, Producer: "s1", Generation: 2, Pages: 1,
		Entries: []string{(layout.RootName{Hash: layout.Sum([]byte("candidate"))}).Path()}}
	raw, _ := p.Encode()
	ref, _ := p.Ref()
	rel, _ := ref.Path()
	if err := layout.EnsureObject(ctx, s, rel, raw, "s1"); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.ReadListPage(ctx, ref)
	if err != nil || !found || !bytes.Equal(got, raw) {
		t.Fatalf("readback: %v %v", found, err)
	}
	if _, err := layout.DecodeListPage(got, ref, s.id); err != nil {
		t.Fatal(err)
	}
	puts, _, _ := b.counts()
	if err := layout.EnsureObject(ctx, s, rel, raw, "s1"); err != nil {
		t.Fatal(err)
	}
	after, _, _ := b.counts()
	if puts != after {
		t.Fatal("replayed page reuploaded")
	}
	e, err := f.LookupEntry(ctx, path.Join(s.root, layout.ListDir), ref.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if len(e.Chunks) != 1 || len(e.Content) != 0 || string(e.Extended[layoutSession]) != "s1" {
		t.Fatalf("not a session-owned filer file: %+v", e)
	}
	// A dishonest size declaration is rejected before fetching its payload.
	e.Chunks[0].Size = layout.MaxListPageBytes + 1
	e.Attributes.FileSize = e.Chunks[0].Size
	if err := f.UpdateEntry(ctx, path.Join(s.root, layout.ListDir), e, nil); err != nil {
		t.Fatal(err)
	}
	_, gets, _ := b.counts()
	if _, _, err := s.ReadListPage(ctx, ref); err == nil {
		t.Fatal("accepted excessive blob")
	}
	_, nextGets, _ := b.counts()
	if gets != nextGets {
		t.Fatal("fetched excessive blob before bound check")
	}
}

func TestLayoutStoreListPublishConsumeAndRetire(t *testing.T) {
	s, _, _ := layoutStoreFixture(t)
	ctx := context.Background()
	h := layout.Unclaimed(s.id, nil)
	h.Epoch, h.Holder, h.ClaimID = 1, "holder", "claim"
	h.Activity = layout.Activity{Kind: layout.ActSnap, Session: "s1"}
	if err := s.UpdateHead(ctx, 0, h, layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "holder", ClaimID: "claim"}
	p := layout.ListPage{VolumeID: s.id, Kind: layout.ListDrop, Producer: "s1", Generation: 2, Pages: 1,
		Entries: []string{(layout.RootName{Hash: layout.Sum([]byte("candidate"))}).Path()}}
	r, err := layout.StageListPage(ctx, s, me, "s1", p)
	if err != nil {
		t.Fatal(err)
	}
	c := layout.ListCursor{Ref: r, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation}
	if _, err := layout.RunPublishList(layout.WithFormatLevel(ctx, 1), s, me, "s1", 1, c); err != nil { // a v1.1 writer runs at level 1
		t.Fatal(err)
	}
	if _, err := layout.RunAbort(ctx, s, me, "s1", layout.CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	cleaner := layout.NewCleaner(s, nil, s, me, "clean")
	if out, err := cleaner.Page(ctx, layout.ListDir, 0, []string{r.Hash}); err != nil || len(out.Names) != 0 {
		t.Fatalf("early retirement: %+v %v", out, err)
	}
	applied := false
	done, err := layout.ConsumeListPage(ctx, s, me, "clean", func(_ context.Context, got layout.ListPage) error {
		if got.Entries[0] != p.Entries[0] {
			t.Fatal("wrong work")
		}
		applied = true
		return nil
	})
	if err != nil || !done || !applied {
		t.Fatalf("consume: %v %v", done, err)
	}
	if out, err := cleaner.Page(ctx, layout.ListDir, 0, []string{r.Hash}); err != nil || len(out.Names) != 1 {
		t.Fatalf("retirement: %+v %v", out, err)
	}
	if _, found, err := s.ReadListPage(ctx, r); err != nil || found {
		t.Fatalf("not retired: %v %v", found, err)
	}
	h, found, err := s.ReadHead(ctx)
	if err != nil || !found || h.Gen != 5 || h.List != nil {
		t.Fatalf("final HEAD: %+v %v", h, err)
	}
}
