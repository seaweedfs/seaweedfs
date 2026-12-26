package chunkstore

import (
	"errors"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The one moment an IDLE holder can learn
// that its record was taken is its maintenance pass, which reads the record.
// A record NEWER than this process's binding that names ANOTHER holder is
// refused with ErrNotHolder BEFORE ANY LISTING OR DELETE: nothing is cleaned
// by a record this process does not hold, and the refusal is the one a cut
// would get (it latches the same fence). On a record this process still
// holds the cleaning is as it was.
func TestNamedCleanRefusesARecordThisProcessNoLongerHolds(t *testing.T) {
	for _, taken := range []bool{false, true} {
		t.Run(map[bool]string{false: "still held", true: "taken by another holder"}[taken], func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			poolDirs(t, ff, v)
			old := namedPut(t, ctx, r, 1, "old")
			if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &old}); err != nil {
				t.Fatal(err)
			}
			cur := namedPut(t, ctx, r, 1, "current")
			if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &cur}); err != nil {
				t.Fatal(err)
			}
			// "old" is now an object no root of the record names: garbage.
			if taken {
				other, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
				if err != nil {
					t.Fatal(err)
				}
				os, err := other.Store(v)
				if err != nil {
					t.Fatal(err)
				}
				h, _, err := other.ReadHead(ctx, v) // a raw read: that catalog holds no binding
				if err != nil {
					t.Fatal(err)
				}
				moved := h
				moved.Epoch, moved.Holder, moved.ClaimID = h.Epoch+1, "b", "k-b"
				if err := os.UpdateHead(ctx, h.Gen, moved, layout.CauseClaim); err != nil {
					t.Fatalf("the takeover: %v", err)
				}
			}
			w := &writeCounts{}
			w.install(ff, path.Join("/blocks", v.Dir()))
			_, held := cat.HeldRecord(ctx, v)
			res, err := cat.CleanNamed(ctx, v)
			heads, others, deletes, _ := w.get()
			if !taken {
				if held != nil || err != nil || deletes == 0 || objectPresent(t, cat, v, objectOf(t, old)) {
					t.Fatalf("a record this process still holds: check %v, clean %v, %d deletes, the garbage still there %t; want the cleaning as it was", held, err, deletes, objectPresent(t, cat, v, objectOf(t, old)))
				}
				return
			}
			if !errors.Is(held, layout.ErrNotHolder) {
				t.Fatalf("the holder's check on a taken record: %v; want ErrNotHolder", held)
			}
			if !errors.Is(err, layout.ErrNotHolder) || !errors.Is(LayoutErr(err), storage.ErrChunkLayerFenced) {
				t.Fatalf("the cleaning on a taken record: %v; want ErrNotHolder, classified as the fence a cut gets", err)
			}
			if deletes != 0 || heads != 0 || others != 0 || len(res.Deleted) != 0 || !objectPresent(t, cat, v, objectOf(t, old)) {
				t.Fatalf("the cleaning on a taken record: %d deletes, %d record writes, %d other writes, reported %v; want nothing touched", deletes, heads, others, res.Deleted)
			}
		})
	}
}

// The holder's read is its HOLDER's: a process with no binding is refused
// (so a holder's pass never reads the store's record and writes on it
// unbound); and an absent record is ErrHeadAbsent, nothing written.
func TestHeldRecordNeedsTheBindingAndTheRecord(t *testing.T) {
	ctx, ff, cat, v, _ := namedVolume(t)
	other, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.HeldRecord(ctx, v); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("a process that holds no binding: %v; want ErrNotHolder", err)
	}
	if r, err := cat.HeldRecord(ctx, v); err != nil || r.Holder != namedHolder.Holder {
		t.Fatalf("the holder's read of the record it holds: %+v %v", r, err)
	}
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	delete(ff.entries, path.Join("/blocks", layout.NamedRecordDir, "v")) // the record is gone from the store
	_, err = cat.HeldRecord(ctx, v)
	if heads, others, deletes, _ := w.get(); !errors.Is(err, layout.ErrHeadAbsent) || heads+others+deletes != 0 {
		t.Fatalf("an absent record: %v, %d writes; want ErrHeadAbsent and nothing written", err, heads+others+deletes)
	}
}
