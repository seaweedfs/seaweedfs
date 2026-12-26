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
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// deadLive: holder A (srv-a) opens a named volume, writes block 0, cuts (the
// protected image at P), writes block 1 (acknowledged, after P, on A's disk
// only) and dies: its process ends with no detach, so the record stays Live
// naming srv-a. It returns what an operator would be shown and type back.
func deadLive(t *testing.T, f *openAtFiler) (*chunkstore.BCatalog, chunkstore.VolumeRef, layout.Restore, layout.Head, []byte) {
	cat, ref, r, h, data, _ := deadLiveOn(t, f)
	return cat, ref, r, h, data
}

// deadLiveOn is deadLive and also returns the dead holder's local root.
func deadLiveOn(t *testing.T, f *openAtFiler) (*chunkstore.BCatalog, chunkstore.VolumeRef, layout.Restore, layout.Head, []byte, string) {
	t.Helper()
	ctx := context.Background()
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/restore")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	born, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	rootA := t.TempDir()
	a := openAtProvider(t, rootA, cat, ref, "srv-a", noMaster)
	if _, err := a.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x5a}, 4096)
	if _, err := a.Backend("v1").Write(ctx, 0, data); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("setup: A's cut: %v", err)
	}
	if _, err := a.Backend("v1").Write(ctx, 4096, bytes.Repeat([]byte{0xa7}, 4096)); err != nil {
		t.Fatal(err)
	}
	_ = a.Close() // the holder is gone: no detach
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil || h.State != layout.StateLive || h.Holder != "srv-a" || h.Position == 0 {
		t.Fatalf("setup: the dead holder's record %+v (%v); want Live, held by srv-a, with a position", h, err)
	}
	r := layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: "srv-a", Fenced: layout.FencedOff}
	return cat, ref, r, h, data, rootA
}

// restoredAndServing: the record is the restore's result on host with copy
// id x, built on shown; the provider serves the image at P (block 0 the dead
// holder's protected bytes, block 1, acknowledged after P, given up).
func restoredAndServing(t *testing.T, p *DurableProvider, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, shown layout.Head, host, x string, data []byte) {
	t.Helper()
	ctx := context.Background()
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if h.State != layout.StateLive || h.Holder != host || h.ClaimID != x || h.Epoch != shown.Epoch+1 || h.History() != shown.History()+1 {
		t.Fatalf("the record after the restore: state %q holder %q copy %q epoch %d history %d; want Live, %s, %s, epoch %d, history %d",
			h.State, h.Holder, h.ClaimID, h.Epoch, h.History(), host, x, shown.Epoch+1, shown.History()+1)
	}
	if h.Position != shown.Position || (h.Current == nil) != (shown.Current == nil) || (h.Current != nil && *h.Current != *shown.Current) {
		t.Fatalf("the restore changed the image: position %d -> %d, root %v -> %v", shown.Position, h.Position, shown.Current, h.Current)
	}
	got := make([]byte, 4096)
	if _, err := p.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("block 0 after the restore: %v; want the protected image's bytes", err)
	}
	if _, err := p.Backend("v1").Read(ctx, 4096, got); err != nil || !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatalf("block 1 after the restore (acknowledged after P on the dead host only): %v, zero=%t; want zero: it is given up", err, bytes.Equal(got, make([]byte, 4096)))
	}
}

func sentFrom(f *openAtFiler, from int) []string {
	f.sentMu.Lock()
	defer f.sentMu.Unlock()
	return append([]string(nil), f.sent[from:]...)
}

func sentCount(f *openAtFiler) int {
	f.sentMu.Lock()
	defer f.sentMu.Unlock()
	return len(f.sent)
}

// holdNext arms the store wrapper to hold the next record write in flight
// (its answer lost) and returns that write's release and its result.
func holdNext(f *openAtFiler) (release chan struct{}, done chan error) {
	release, done = make(chan struct{}), make(chan error, 1)
	f.release, f.heldDone = release, done
	f.hold.Store(true)
	return release, done
}

func landed(t *testing.T, release chan struct{}, done chan error) error {
	t.Helper()
	close(release)
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the held record write never reached the store")
		return nil
	}
}

// THE FIRST TEST OF THE NAMED RESTORE: A RERUN RESENDS THE SAME
// WRITE. The restore's write is an opening write: an unknown answer stops the
// process and the next start decides from the record. On "unchanged at (u, g,
// h, old holder)" it sends the restore again, and it must be the same write:
// the same copy, the same copy id, prepared once for that g. The cases:
//
//	held lands first    the first write lands before the rerun reads: the
//	                    record is the restore's own result (history h+1,
//	                    this target, this copy): the rerun restarts by rule
//	                    4, once, and sends no second restore;
//	resend lands first  not landed at the rerun's read: the rerun sends a
//	                    write EQUAL to the first (compared at the store) and
//	                    re-seeds nothing; it lands; the first is then
//	                    refused on g;
//	both in flight      not landed at the rerun's read, the rerun's write in
//	                    flight too, the FIRST landing after the resend was
//	                    sent: exactly one of the two equal writes lands, the
//	                    other is refused on g, and the next start restarts
//	                    by rule 4;
//	a new copy          THE WRONG VARIANT, as a control: the rerun on ANOTHER
//	                    fresh root sends another copy id; the first lands,
//	                    the record names the first copy, and the second
//	                    root's next start is refused for good; the first
//	                    root still opens the volume.
func TestBlock12ARestoreRerunResendsTheSameWrite(t *testing.T) {
	for _, tc := range []string{"held lands first", "resend lands first", "both in flight", "a new copy"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
			cat, ref, r, shown, data := deadLive(t, f)
			root := t.TempDir()

			// The first restore: its write held in flight, its answer lost.
			rel1, done1 := holdNext(f)
			first := sentCount(f)
			p := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if err := p.RecoverAt(ctx, "v1", r); err == nil || !errors.Is(err, ErrOpeningStopped) {
				t.Fatalf("the restore whose answer is lost: %v; want the opening stopped", err)
			}
			p.mu.Lock()
			x, _, _ := p.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
			p.mu.Unlock()
			_ = p.Close()
			w1 := sentFrom(f, first)
			if len(w1) != 1 || !strings.Contains(w1[0], x) {
				t.Fatalf("the first restore sent %d record writes; want one, carrying the copy's id %s", len(w1), x)
			}
			if h, _, _ := cat.ReadHead(ctx, ref); h.Gen != r.At.Gen || h.Holder != "srv-a" {
				t.Fatalf("setup: the record moved before the held write was released: gen %d holder %q", h.Gen, h.Holder)
			}

			switch tc {
			case "held lands first":
				if err := landed(t, rel1, done1); err != nil {
					t.Fatalf("the held restore did not land: %v", err)
				}
			}

			seeds := 0
			defer func(s func(*storage.WALStore, uint64) error) { seedTargetCopy = s }(seedTargetCopy)
			orig := seedTargetCopy
			seedTargetCopy = func(ws *storage.WALStore, pos uint64) error { seeds++; return orig(ws, pos) }

			from := sentCount(f)
			switch tc {
			case "held lands first":
				q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
				if _, err := q.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := q.RecoverAt(ctx, "v1", r); err != nil {
					t.Fatalf("the rerun after the restore landed: %v; want rule 4's restart", err)
				}
				after := sentFrom(f, from)
				if len(after) != 1 || seeds != 0 {
					t.Fatalf("the rerun after the restore landed sent %d record writes and seeded %d times; want one restart write and no seed", len(after), seeds)
				}
				if h, _, _ := cat.ReadHead(ctx, ref); h.History() != shown.History()+1 || h.Gen != r.At.Gen+2 {
					t.Fatalf("after the rerun: history %d gen %d; want history %d (one restore) and gen %d (the restore, then one restart)", h.History(), h.Gen, shown.History()+1, r.At.Gen+2)
				}
				restoredAndServing(t, q, cat, ref, shown, "srv-t", x, data)

			case "resend lands first":
				q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
				if _, err := q.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := q.RecoverAt(ctx, "v1", r); err != nil {
					t.Fatalf("the rerun on the same root with the same arguments: %v", err)
				}
				after := sentFrom(f, from)
				if len(after) != 1 || after[0] != w1[0] || seeds != 0 {
					t.Fatalf("the rerun sent %d record writes (equal to the first: %t) and seeded %d times; want ONE write EQUAL to the first and no seed", len(after), len(after) == 1 && after[0] == w1[0], seeds)
				}
				if err := landed(t, rel1, done1); err == nil {
					t.Fatal("the first restore landed after the resend: not refused on g")
				}
				restoredAndServing(t, q, cat, ref, shown, "srv-t", x, data)

			case "both in flight":
				rel2, done2 := holdNext(f)
				q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
				if _, err := q.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := q.RecoverAt(ctx, "v1", r); err == nil || !errors.Is(err, ErrOpeningStopped) {
					t.Fatalf("the rerun whose answer is lost too: %v; want the opening stopped", err)
				}
				_ = q.Close()
				after := sentFrom(f, from)
				if len(after) != 1 || after[0] != w1[0] || seeds != 0 {
					t.Fatalf("the rerun sent %d record writes (equal to the first: %t) and seeded %d times; want ONE write EQUAL to the first and no seed", len(after), len(after) == 1 && after[0] == w1[0], seeds)
				}
				e1 := landed(t, rel1, done1) // the first lands after the resend was sent
				e2 := landed(t, rel2, done2)
				if e1 != nil || e2 == nil {
					t.Fatalf("the two equal restores at the store: first %v, resend %v; want exactly one landed (the first) and the other refused on g", e1, e2)
				}
				from = sentCount(f)
				s := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
				if _, err := s.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := s.RecoverAt(ctx, "v1", r); err != nil {
					t.Fatalf("the next start after one of the two landed: %v; want rule 4's restart", err)
				}
				if n := len(sentFrom(f, from)); n != 1 {
					t.Fatalf("the next start sent %d record writes; want one restart write", n)
				}
				restoredAndServing(t, s, cat, ref, shown, "srv-t", x, data)

			case "a new copy":
				rel2, done2 := holdNext(f)
				root2 := t.TempDir()
				q := openAtProvider(t, root2, cat, ref, "srv-t", noMaster)
				if _, err := q.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := q.RecoverAt(ctx, "v1", r); err == nil || !errors.Is(err, ErrOpeningStopped) {
					t.Fatalf("the rerun on another root, its answer lost: %v; want the opening stopped", err)
				}
				q.mu.Lock()
				y, _, _ := q.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
				q.mu.Unlock()
				_ = q.Close()
				after := sentFrom(f, from)
				if x == y || len(after) != 1 || after[0] == w1[0] || !strings.Contains(after[0], y) {
					t.Fatalf("the control: another root must be another copy id (%s, %s) and send another write", x, y)
				}
				if e1, e2 := landed(t, rel1, done1), landed(t, rel2, done2); e1 != nil || e2 == nil {
					t.Fatalf("the two different restores at the store: first %v, second %v; want the first landed, the second refused on g", e1, e2)
				}
				// The second root: the record names T with the FIRST copy: refused for good, nothing sent.
				from = sentCount(f)
				s := openAtProvider(t, root2, cat, ref, "srv-t", noMaster)
				if _, err := s.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				err := s.RecoverAt(ctx, "v1", r)
				if err == nil || !errors.Is(err, ErrNamedOpeningRefused) || len(sentFrom(f, from)) != 0 {
					t.Fatalf("the second root's next start: %v, %d record writes; want refused for good and none", err, len(sentFrom(f, from)))
				}
				if !strings.Contains(err.Error(), x) {
					t.Fatalf("the refusal does not name the copy id the record holds (%s): %v", x, err)
				}
				_ = s.Close()
				// The first root still opens the volume: rule 4's restart.
				u := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
				if _, err := u.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if err := u.RecoverAt(ctx, "v1", r); err != nil {
					t.Fatalf("the first root after its restore landed: %v; want rule 4's restart", err)
				}
				restoredAndServing(t, u, cat, ref, shown, "srv-t", x, data)
			}
		})
	}
}
