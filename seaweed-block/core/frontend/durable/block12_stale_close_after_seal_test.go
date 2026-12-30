package durable

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE STALE CLOSE
// AFTER THE SEAL LOSES NOTHING. A holder whose local copy was SEEDED (the
// first holder of a volume started from an image) detaches: the record is
// sealed Detached. Its close then sometimes answers the local store's
// "final fill marks ... coverage or proof stale: candidate_superseded": a
// checkpoint moved on after the final mark had read it and before it had
// prepared its candidate. The test makes both orders, one volume each. In both
// the checkpoint is held back from the opening on, and a mark before the close
// is refused, so the fills wait for the close's own mark. THE STALE CLOSE: at
// that mark the checkpoint is let go and moves on; the close MUST answer
// candidate_superseded. THE CONTROL: it stays held, and the close MUST be
// clean. For both it shows the same three things, so that what the stale close
// changes is seen: nothing.
//
//	(a)  THE SAME HOST ON ITS OLD LOCAL ROOT: REFUSED for good, with the
//	     same refusal in both: a copy that carried a landed claim never
//	     claims again (the standing rule; the copy is retained). The record
//	     is not changed by the refused opening.
//	(a') THE SAME HOST ON A FRESH LOCAL ROOT opens the volume at its sealed
//	     version and its guest reads EVERY acknowledged block (the image's,
//	     and the first holder's two writes, one into a chunk of the image
//	     and one into a new chunk).
//	(b)  ANOTHER HOST, after (a') detaches, opens it on an empty root and
//	     reads the same.
//
// Any other close error fails the test.
func TestBlock12AStaleCloseAfterTheSealLosesNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	const chunkBlocks, blocks = 16, 256
	fill := func(v byte) []byte { return bytes.Repeat([]byte{v}, 4096) }
	off := func(chunk, in int64) int64 { return (chunk*chunkBlocks + in) * 4096 }
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	blobs := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, blobs, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	open := func(ref chunkstore.VolumeRef, holder, root string, gen uint64) (*DurableProvider, error) {
		p := openAtProvider(t, root, cat, ref, holder, noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			return nil, err
		}
		return p, p.OpenAt(ctx, "v1", layout.At{VolumeID: ref.ID, Gen: gen})
	}
	write := func(p *DurableProvider, o int64, data []byte) {
		t.Helper()
		if _, err := p.Backend("v1").Write(ctx, o, data); err != nil {
			t.Fatal(err)
		}
		if err := p.Backend("v1").Sync(ctx); err != nil { // the acknowledgement
			t.Fatal(err)
		}
	}
	whole := func(p *DurableProvider) []byte {
		t.Helper()
		got := make([]byte, blocks*4096)
		if _, err := p.Backend("v1").Read(ctx, 0, got); err != nil {
			t.Fatalf("the guest's whole read: %v", err)
		}
		return got
	}
	record := func(ref chunkstore.VolumeRef) layout.Head {
		t.Helper()
		h, found, err := cat.ReadHead(ctx, ref)
		if err != nil || !found {
			t.Fatalf("the record of %s: found %t %v", ref.Name, found, err)
		}
		return h
	}
	stale := func(err error) bool {
		return errors.Is(err, storage.ErrMapCoverageStale) && strings.Contains(err.Error(), "candidate_superseded")
	}

	// closes arranges p's close, right after its opening, and returns it.
	closes := func(p *DurableProvider, what string, isStale bool) func() {
		t.Helper()
		st := StoreForTest(p, "v1")
		at := st.CheckpointLSN()
		st.HoldCheckpointBelow(at + 1)
		var closing atomic.Bool
		var marks atomic.Int64
		st.BeforeLocalMarkForTest(func(flush func() error) error {
			if !closing.Load() {
				return errors.New("the test keeps the fills for the close")
			}
			marks.Add(1)
			if !isStale {
				return nil
			}
			st.ReleaseCheckpointHold(at + 1)
			return flush()
		})
		return func() {
			t.Helper()
			if now := st.CheckpointLSN(); now != at {
				t.Fatalf("%s: the held checkpoint moved from %d to %d before the close", what, at, now)
			}
			closing.Store(true)
			err := p.Close()
			if n := marks.Load(); n != 1 {
				t.Fatalf("%s: the close marked its fills %d times; want once", what, n)
			}
			if moved := st.CheckpointLSN() > at; moved != isStale {
				t.Fatalf("%s: the checkpoint moved on: %t; want %t", what, moved, isStale)
			}
			if isStale != stale(err) || !isStale && err != nil {
				t.Fatalf("%s: the close answers %v", what, err)
			}
		}
	}

	// THE IMAGE: three chunks with data, detached, published.
	created, err := cat.CreateNamed(ctx, "img", layout.Geometry{SizeBytes: blocks * 4096, BlockSize: 4096, ChunkBytes: chunkBlocks * 4096})
	if err != nil {
		t.Fatal(err)
	}
	a, err := open(created.Ref, "srv-a", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	write(a, off(0, 0), fill(0xa0))
	write(a, off(3, 2), fill(0xc0))
	write(a, off(5, 15), fill(0xe0))
	if _, _, err := a.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.PublishNamed(ctx, created.Ref, layout.At{VolumeID: created.Ref.ID, Gen: record(created.Ref).Gen}); err != nil {
		t.Fatal(err)
	}

	staleRefusal, cleanRefusal := "", ""
	for i, isStale := range []bool{true, false} {
		name, what := "stale", "THE STALE CLOSE"
		if !isStale {
			name, what = "clean", "CONTROL (a clean close)"
		}
		res, err := cat.StartNamedFrom(ctx, name, "img")
		if err != nil || res.Outcome != chunkstore.NamedCreated {
			t.Fatalf("attempt %d: the start: %s %v", i, res.Outcome, err)
		}
		w := res.Ref
		rootB := filepath.Join(t.TempDir(), "host-b")
		b, err := open(w, "srv-b", rootB, 1)
		if err != nil {
			t.Fatalf("attempt %d: the first holder's opening: %v", i, err)
		}
		closeB := closes(b, what, isStale)
		want := whole(b) // the image, through the seeded copy
		w1, w2 := fill(0x11), fill(0x22)
		write(b, off(0, 1), w1) // into one of the image's chunks
		write(b, off(7, 0), w2) // into a chunk the image does not have
		copy(want[off(0, 1):], w1)
		copy(want[off(7, 0):], w2)
		if _, err := b.CutVolume(ctx, "v1", 0); err != nil {
			t.Fatalf("attempt %d: the cut: %v", i, err)
		}
		if got := whole(b); !bytes.Equal(got, want) { // the sequence that provokes it: a whole read after the cut, then a detach with nothing new
			t.Fatalf("attempt %d: the holder's own read after its cut", i)
		}
		if _, _, err := b.DetachVolumePlain(ctx, "v1"); err != nil {
			t.Fatalf("attempt %d: the detach: %v", i, err)
		}
		sealed := record(w)
		if sealed.State != layout.StateDetached {
			t.Fatalf("attempt %d: after the detach the record is %q", i, sealed.State)
		}
		closeB()
		if again := record(w); again.State != layout.StateDetached || again.Gen != sealed.Gen {
			t.Fatalf("attempt %d: %s: the close moved the record: state %q generation %d; want the seal at generation %d", i, what, again.State, again.Gen, sealed.Gen)
		}
		// (a) the same host, its old local root: refused, the record unchanged.
		old, err := open(w, "srv-b", rootB, sealed.Gen)
		if err == nil {
			t.Fatalf("attempt %d: %s: the same host's opening on its old local root was accepted; the standing rule refuses a copy that carried a landed claim", i, what)
		}
		_ = old.Close()
		refusal := err.Error()
		if k := strings.Index(refusal, "this copy "); k >= 0 { // the text names the copy's id: compare what comes before it
			refusal = refusal[:k]
		}
		if !strings.Contains(err.Error(), "start the claim with a fresh --durable-root; keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it") {
			t.Fatalf("attempt %d: %s: the refusal at the old root does not print the next step: %v", i, what, err)
		}
		if !strings.Contains(refusal, "local root is from an earlier claim") {
			t.Fatalf("attempt %d: %s: DEFECT? the same host's opening on its old local root is refused for ANOTHER reason: %v", i, what, err)
		}
		if isStale {
			staleRefusal = refusal
		} else {
			cleanRefusal = refusal
		}
		if again := record(w); again.State != layout.StateDetached || again.Gen != sealed.Gen {
			t.Fatalf("attempt %d: %s: the refused opening moved the record", i, what)
		}
		// (a') the same host on a fresh local root.
		gets := blobs.gets.Load()
		b2, err := open(w, "srv-b", filepath.Join(t.TempDir(), "host-b-fresh"), sealed.Gen)
		if err != nil {
			t.Fatalf("attempt %d: %s: DEFECT: the same host's opening on a FRESH local root is refused: %v", i, what, err)
		}
		closeB2 := closes(b2, what+", then the same host again", false)
		if got := whole(b2); !bytes.Equal(got, want) {
			t.Fatalf("attempt %d: %s: the same host on a fresh root does not read every acknowledged block", i, what)
		}
		t.Logf("STALE-CLOSE %s: attempt %d: old root refused (a copy that carried a landed claim never claims again); the same host on a fresh root read every acknowledged block (chunk fetches from the store: %d)", what, i, blobs.gets.Load()-gets)
		if _, _, err := b2.DetachVolumePlain(ctx, "v1"); err != nil {
			t.Fatalf("attempt %d: %s: the resumed holder's detach: %v", i, what, err)
		}
		closeB2()
		// (b) another host claims, on an empty root.
		c, err := open(w, "srv-c", filepath.Join(t.TempDir(), "host-c"), record(w).Gen)
		if err != nil {
			t.Fatalf("attempt %d: %s: another host's claim is refused: %v", i, what, err)
		}
		closeC := closes(c, what+", then another host", false)
		if got := whole(c); !bytes.Equal(got, want) {
			t.Fatalf("attempt %d: %s: another host does not read every acknowledged block", i, what)
		}
		closeC()
	}
	if staleRefusal != cleanRefusal {
		t.Fatalf("the old root's refusal differs after a stale close:\n  stale: %s\n  clean: %s", staleRefusal, cleanRefusal)
	}
}
