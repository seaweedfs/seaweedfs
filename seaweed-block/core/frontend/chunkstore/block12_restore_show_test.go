package chunkstore

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// everyWrite counts every write of any kind sent to the store.
type everyWrite struct {
	*MemFiler
	n atomic.Int64
}

func (w *everyWrite) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	w.n.Add(1)
	return w.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (w *everyWrite) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	w.n.Add(1)
	return w.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

func (w *everyWrite) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	w.n.Add(1)
	return w.MemFiler.UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}

func (w *everyWrite) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	w.n.Add(1)
	return w.MemFiler.DeleteEntry(ctx, dir, name, expected)
}

// THE SHOW IS A READ (the module's Show): for a record in any
// state it returns the record as read by name and sends NO WRITE of any
// kind: not to the record, not to an object.
func TestShowNamedRestoreIsARead(t *testing.T) {
	ctx := context.Background()
	w := &everyWrite{MemFiler: NewMemFiler()}
	cat, err := NewBCatalog(w, w.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	res, err := cat.CreateNamed(ctx, "v1", geo)
	if err != nil {
		t.Fatal(err)
	}
	shown := func(what string) NamedRestoreShow {
		t.Helper()
		want, _, err := cat.ReadHead(ctx, res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		before := w.n.Load()
		s, err := cat.ShowNamedRestore(ctx, "v1")
		if err != nil {
			t.Fatalf("the show of %s: %v", what, err)
		}
		if n := w.n.Load() - before; n != 0 {
			t.Fatalf("the show of %s sent %d writes; want none", what, n)
		}
		wantRaw, _ := want.Encode()
		gotRaw, _ := s.Head.Encode()
		if string(gotRaw) != string(wantRaw) || s.Ref != res.Ref {
			t.Fatalf("the show of %s returned\n %s\nfor %+v; the record is\n %s\nfor %+v", what, gotRaw, s.Ref, wantRaw, res.Ref)
		}
		return s
	}
	shown("a paused volume")
	st, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	live, err := layout.StartAt(ctx, st, "srv-a", layout.Endpoint{Data: "a:1", Control: "a:2"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true}, layout.At{VolumeID: res.Ref.ID, Gen: res.Gen})
	if err != nil {
		t.Fatal(err)
	}
	if s := shown("a live volume"); s.Head.Holder != "srv-a" || s.Head.ClaimID != "k-a" || s.Head.Gen != live.Gen {
		t.Fatalf("the show of a live volume: holder %q copy %q generation %d", s.Head.Holder, s.Head.ClaimID, s.Head.Gen)
	}
	before := w.n.Load()
	if _, err := cat.ShowNamedRestore(ctx, "no-such-volume"); !errors.Is(err, layout.ErrHeadAbsent) || w.n.Load() != before {
		t.Fatalf("the show of a name with no record: %v, %d writes; want layout.ErrHeadAbsent and none", err, w.n.Load()-before)
	}
}
