package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"path"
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
	if _, err := layout.RunPublishList(ctx, s, me, "s1", 1, c); err != nil {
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
