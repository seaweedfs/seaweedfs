package volume

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Block 1.2: the control entry of a NAMED volume
// writes the record only through the binding this process holds. A named
// snapshot delete that reaches the entry BEFORE the opening bound the record,
// or AFTER the binding was released at teardown, is refused and the record's
// bytes are unchanged; while bound it is the one conditional write it was.
func TestBlock12NamedControlWritesOnlyWhileBound(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	res, err := cat.CreateNamed(ctx, "v1", geo)
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	raw, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	record := func() []byte {
		t.Helper()
		e, err := mf.LookupEntry(ctx, path.Join("/blocks", layout.NamedRecordDir), "v1")
		if err != nil {
			t.Fatal(err)
		}
		return append([]byte(nil), e.Content...)
	}
	// plant writes snapshot s at generation gen into the record, as its
	// holder's commit would (through whichever store the test holds).
	plant := func(s *chunkstore.LayoutStore, gen uint64) {
		t.Helper()
		h, _, err := s.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		h.Snapshots = map[string]layout.Snapshot{"s": {Root: layout.RootName{Hash: layout.Sum([]byte("root")), SessionGen: 3}, Gen: gen}}
		if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
			t.Fatal(err)
		}
	}
	snapGen := func() uint64 {
		h, _, err := raw.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return h.Snapshots["s"].Gen
	}
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)

	// Before the opening. The record is Detached and carries s@10.
	plant(raw, 10)
	before := record()
	if _, err := ctl.DeleteSnapshotAt(ctx, "v1", "s", 10); !errors.Is(err, chunkstore.ErrNotHolder) {
		t.Fatalf("a named snapshot delete at the entry before the record is bound: %v; want ErrNotHolder", err)
	}
	if !bytes.Equal(record(), before) {
		t.Fatal("the unbound entry changed the record")
	}
	if status, code, retryable := chunkErrorCode(chunkstore.ErrNotHolder); status != http.StatusConflict || code != "not_holder" || retryable {
		t.Fatalf("the refusal answers %d %s retryable=%t; want 409 not_holder, not retryable", status, code, retryable)
	}

	// The opening: this process claims the record and binds it.
	born, _, err := raw.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	live, err := layout.StartAt(ctx, raw, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	unbind := cat.BindVolume(ref, live)
	if _, err := ctl.DeleteSnapshotAt(ctx, "v1", "s", 10); err != nil || snapGen() != 0 {
		t.Fatalf("the same delete while bound: %v, snapshot at %d; want it gone", err, snapGen())
	}

	// Teardown. s exists again (the holder's own write), then the unbind.
	held, err := cat.HolderStore(ref)
	if err != nil {
		t.Fatal(err)
	}
	plant(held, 14)
	unbind()
	before = record()
	if _, err := ctl.DeleteSnapshotAt(ctx, "v1", "s", 14); !errors.Is(err, chunkstore.ErrNotHolder) {
		t.Fatalf("a named snapshot delete at the entry after the unbind: %v; want ErrNotHolder", err)
	}
	if !bytes.Equal(record(), before) || snapGen() != 14 {
		t.Fatal("the entry changed the record after the unbind")
	}
}
