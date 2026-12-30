package durable

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// restoredFrom: Y, on a fresh root on host, restores the volume from the
// record as it stands (Live, held by the dead X on srv-t), by the REAL
// restore: no record is written by the test.
func restoredFrom(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, host string) (*DurableProvider, layout.Head) {
	t.Helper()
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil || h.State != layout.StateLive {
		t.Fatalf("setup: the record before the restore: %q (%v); want Live", layout.StateName(h.State), err)
	}
	p := openAtProvider(t, t.TempDir(), cat, ref, host, noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	r := layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: h.Holder, Fenced: layout.FencedOff}
	if err := p.RecoverAt(ctx, "v1", r); err != nil {
		t.Fatalf("the restore by %s: %v", host, err)
	}
	n, _, _ := cat.ReadHead(ctx, ref)
	if n.Holder != host || n.History() != h.History()+1 || n.Epoch != h.Epoch+1 || n.Position != h.Position {
		t.Fatalf("after the restore: holder %q history %d epoch %d position %d; want %s, %d, %d, %d", n.Holder, n.History(), n.Epoch, n.Position, host, h.History()+1, h.Epoch+1, h.Position)
	}
	return p, h
}

// THE CONTENT RULE ACROSS A REAL RESTORE (with the record left
// by the restore itself, not written by the test).
//
// (a) X's claim landed and MARKED its store; X crashed before its Fresh
// clear. X is fenced; Y RESTORES the volume, serves a block X never had, and
// detaches. X never claims again:
//
//	while Y holds the volume, X started by name is refused for good, zero
//	record writes, told what the record shows (Y's host and copy id);
//	after Y's detach, X's claim of Y's version is refused BEFORE ANY RECORD
//	WRITE: a claim with X's local coverage would hide Y's bytes.
func TestBlock12AfterARestoreTheMarkedOldCopyNeverClaimsAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	rootX := t.TempDir()
	crashedAfterItsClaim(t, ctx, rootX, cat, ref, at)

	py, _ := restoredFrom(t, ctx, cat, ref, "srv-u")
	held, _, _ := cat.ReadHead(ctx, ref)
	before := sentCount(f)
	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if !errors.Is(err, ErrNamedOpeningRefused) || sentCount(f) != before {
		t.Fatalf("X started by name while the restored holder serves: %v (%d record writes); want refused for good and none", err, sentCount(f)-before)
	}
	for _, shown := range []string{`host "srv-u"`, "copy id " + held.ClaimID, "history 1"} {
		if !strings.Contains(err.Error(), shown) {
			t.Fatalf("X's refusal does not show %q: %v", shown, err)
		}
	}
	_ = px.Close()

	yBlock := bytes.Repeat([]byte{0x59}, 4096)
	const hole = 200 * 4096 // a block X never had
	if _, err := py.Backend("v1").Write(ctx, hole, yBlock); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d := detachedAt(t, ctx, py, cat, ref)

	before = sentCount(f)
	px, err = openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if errors.Is(err, ErrNamedOpeningRefused) && sentCount(f) == before {
		if !strings.Contains(err.Error(), "do not reuse it); start the claim with a fresh --durable-root; keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it") {
			t.Fatalf("the refusal %v does not state the operator rule", err)
		}
		return
	}
	got := make([]byte, 4096)
	if err == nil {
		_, _ = px.Backend("v1").Read(ctx, hole, got)
	}
	t.Fatalf("X's claim of Y's version after the restore: %v (%d record writes; Y's block reads Y's bytes: %t); want refused before any record write", err, sentCount(f)-before, bytes.Equal(got, yBlock))
}

// (b) X's claim LANDED in the record and X stopped BEFORE its local mark (its
// answer was lost; nothing was attached, nothing served). X is fenced; Y
// RESTORES, writes a block and detaches. X, not marked, is admitted at Y's
// version: its copy holds only the store's image at a position at or below
// the record's and is seeded again when behind, so EVERY block reads the
// record's bytes, cold: Y's block and the first holder's, none of X's own.
func TestBlock12AfterARestoreAnUnmarkedOldCopyReadsTheRecordsBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	f.armed.Store(true) // the claim lands, its answer is lost
	p1, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err == nil {
		t.Fatal("setup: the lost claim answer reported success")
	}
	if localMarked(t, p1) || !localFresh(t, p1) {
		t.Fatal("setup: X is marked or not fresh although its claim's answer was lost")
	}
	_ = p1.Close()

	py, _ := restoredFrom(t, ctx, cat, ref, "srv-u")
	yBlock := bytes.Repeat([]byte{0x59}, 4096)
	const hole = 200 * 4096
	if _, err := py.Backend("v1").Write(ctx, hole, yBlock); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d := detachedAt(t, ctx, py, cat, ref)

	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if err != nil {
		t.Fatalf("X's claim of Y's version (X not marked): %v; want admitted", err)
	}
	wholeVolume(t, ctx, px, map[int64][]byte{0: data, hole / 4096: yBlock})
}
