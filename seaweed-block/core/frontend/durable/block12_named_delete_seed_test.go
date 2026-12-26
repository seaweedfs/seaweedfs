package durable

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Premise (iv) of the named delete: A SEED THAT READ UNDER AN ID WHICH
// IS THEN SWEPT ENDS IN A REFUSED CLAIM. A fresh copy is seeded at P for
// (id, g); the delete at (id, g) lands and sweeps everything under the id;
// the copy's claim at (id, g) is refused and that copy never serves. The
// same arguments again are refused with no record write.
func TestBlock12ASeededCopyWhoseVolumeIsDeletedBeforeItsClaimNeverServes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	prev := seedTargetCopy
	t.Cleanup(func() { seedTargetCopy = prev })
	var (
		seededTo uint64
		deleted  chunkstore.NamedDeleteResult
		delErr   error
		seeds    int
	)
	seedTargetCopy = func(ws *storage.WALStore, pos uint64) error {
		if err := prev(ws, pos); err != nil {
			return err
		}
		if seeds++; seeds == 1 { // the delete lands after the seed, before the claim
			seededTo, _, _ = ws.Boundaries()
			deleted, delErr = cat.DeleteNamedVolume(ctx, ref, at)
		}
		return nil
	}
	if err := p.OpenAt(ctx, "v1", at); err == nil {
		t.Fatal("a seeded copy claimed a volume deleted before its claim")
	}
	if seeds == 0 || seededTo == 0 {
		t.Fatalf("the copy was not seeded before its claim (seeds %d, position %d): the test proves nothing", seeds, seededTo)
	}
	if delErr != nil || !deleted.WroteMark || !deleted.WroteDeleted || len(deleted.Removed) == 0 {
		t.Fatalf("the delete at the seed's version: %v, wrote %t/%t, removed %d; want it to land and sweep", delErr, deleted.WroteMark, deleted.WroteDeleted, len(deleted.Removed))
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil || h.State != layout.StateDeleted || h.Gen != deleted.Record.Gen {
		t.Fatalf("the record after the refused claim: %q at %d (%v); want the delete's Deleted record at %d, untouched", h.State, h.Gen, err, deleted.Record.Gen)
	}
	if b := p.Backend("v1"); b != nil {
		if _, err := b.Write(ctx, 0, data); err == nil {
			t.Fatal("the refused copy served a guest write")
		}
		if _, err := b.Read(ctx, 0, bytes.Repeat([]byte{0}, 4096)); err == nil {
			t.Fatal("the refused copy served a guest read")
		}
	}
	sends := f.heads.Load()
	if err := p.OpenAt(ctx, "v1", at); err == nil {
		t.Fatal("the same arguments again claimed a deleted volume")
	}
	if n := f.heads.Load() - sends; n != 0 {
		t.Fatalf("the second refused opening sent %d record writes", n)
	}
	if h2, _, _ := cat.ReadHead(ctx, ref); h2.State != layout.StateDeleted || h2.Gen != h.Gen {
		t.Fatalf("the record moved: %q at %d", h2.State, h2.Gen)
	}
}
