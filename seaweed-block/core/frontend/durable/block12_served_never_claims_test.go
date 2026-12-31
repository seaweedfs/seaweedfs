package durable

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE PREMISE OF THE RESTART RULE, at the opening: a copy that has served
// can never claim again (a claim needs Fresh; the attach clears it, durably,
// before the volume admits I/O).

func localFresh(t *testing.T, p *DurableProvider) bool {
	t.Helper()
	p.mu.Lock()
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	p.mu.Unlock()
	_, fresh, ok := ws.LayoutIdentity()
	if !ok {
		t.Fatal("the local root has no layout identity")
	}
	return fresh
}

func openedAt(t *testing.T, ctx context.Context, root string, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, holder string, at layout.At, before func(*DurableProvider)) (*DurableProvider, error) {
	t.Helper()
	p := openAtProvider(t, root, cat, ref, holder, noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if before != nil {
		before(p)
	}
	return p, p.OpenAt(ctx, "v1", at)
}

func detachedAt(t *testing.T, ctx context.Context, p *DurableProvider, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef) layout.At {
	t.Helper()
	if _, _, err := p.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatalf("detach: %v", err)
	}
	_ = p.Close()
	h, _, _ := cat.ReadHead(ctx, ref)
	if h.State != layout.StateDetached {
		t.Fatalf("after the detach the record is %q", layout.StateName(h.State))
	}
	return layout.At{VolumeID: h.VolumeID, Gen: h.Gen}
}

// (3) Fresh is cleared, durably, before the first serve: after the opening
// and before any guest I/O the local root is no longer fresh, and so it
// stays across a reopen; a later claim by this copy is refused with zero
// record writes.
func TestBlock12OpenAtFreshIsClearedBeforeTheFirstServe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err != nil {
		t.Fatalf("X's opening: %v", err)
	}
	if localFresh(t, px) {
		t.Fatal("X admits I/O while its local root is still fresh")
	}
	if _, err := px.Backend("v1").Write(ctx, 4096, data); err != nil {
		t.Fatalf("X serves: %v", err)
	}
	// The process is lost abruptly right after its first I/O: what its disk
	// holds then (a copy of the root taken while it runs, no close, no
	// detach), opened BEFORE any reattach, is not fresh.
	if runtime.GOOS == "windows" {
		t.Log("the image of a running process's disk is taken on Linux only (Windows locks the store's file)")
	} else {
		image := t.TempDir()
		copyTree(t, rootX, image)
		cold := openAtProvider(t, image, cat, ref, "srv-t", noMaster)
		if _, err := cold.EnsureStorage("v1"); err != nil {
			t.Fatalf("open the image of X's disk: %v", err)
		}
		if localFresh(t, cold) {
			t.Fatal("the image of X's disk right after its first I/O is still fresh: the clear was not durable before the serve")
		}
		_ = cold.Close()
	}
	d := detachedAt(t, ctx, px, cat, ref)
	before := f.heads.Load()
	again, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if localFresh(t, again) {
		t.Fatal("after a reopen X's local root is fresh again")
	}
	if !errors.Is(err, ErrNamedOpeningRefused) || f.heads.Load() != before {
		t.Fatalf("a claim by the copy that served: %v (%d record writes); want refused and none", err, f.heads.Load()-before)
	}
}

func localMarked(t *testing.T, p *DurableProvider) bool {
	t.Helper()
	p.mu.Lock()
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	p.mu.Unlock()
	marked, _ := ws.ChunkStateMarker()
	return marked
}

// crashedAfterItsClaim: X's first claim LANDS and marks X's store, and X
// crashes before Fresh is cleared (it never served).
func crashedAfterItsClaim(t *testing.T, ctx context.Context, rootX string, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, at layout.At) {
	t.Helper()
	p1, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, func(p *DurableProvider) {
		p.testBeforeChunkFreshRetire = func() error { return errors.New("test: crash before Fresh is cleared") }
	})
	if err == nil {
		t.Fatal("setup: the opening survived the crash before Fresh is cleared")
	}
	if !localFresh(t, p1) || !localMarked(t, p1) {
		t.Fatalf("setup: X is fresh %t, marked %t; want a landed claim's marked store, still fresh", localFresh(t, p1), localMarked(t, p1))
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateLive || h.Holder != "srv-t" {
		t.Fatalf("setup: X's claim did not land: %q held by %q", layout.StateName(h.State), h.Holder)
	}
	_ = p1.Close()
}

// (a) The trace: X's first claim landed and marked its store, X crashed
// before Fresh was cleared; the record left X by a recovery (here written as
// one would leave it) and Y claimed, wrote a block X never had, and
// detached. X's claim of Y's version is REFUSED before any record write: a
// claim with X's old local coverage would hide Y's bytes.
func TestBlock12OpenAtAMarkedFreshCopyNeverClaimsAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	rootX := t.TempDir()
	crashedAfterItsClaim(t, ctx, rootX, cat, ref, at)

	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _ := cat.ReadHead(ctx, ref)
	recovered := h
	recovered.State = layout.StateDetached
	if err := st.UpdateHead(ctx, h.Gen, recovered, layout.CauseCommit); err != nil {
		t.Fatalf("setup: the record left as a recovery would leave it: %v", err)
	}
	r, _, _ := cat.ReadHead(ctx, ref)
	pu, err := openedAt(t, ctx, t.TempDir(), cat, ref, "srv-u", layout.At{VolumeID: r.VolumeID, Gen: r.Gen}, nil)
	if err != nil {
		t.Fatalf("Y's claim: %v", err)
	}
	yBlock := bytes.Repeat([]byte{0x59}, 4096)
	const hole = 200 * 4096 // a block X never had
	if _, err := pu.Backend("v1").Write(ctx, hole, yBlock); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d := detachedAt(t, ctx, pu, cat, ref)

	before := f.heads.Load()
	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if errors.Is(err, ErrNamedOpeningRefused) && f.heads.Load() == before {
		if !strings.Contains(err.Error(), "do not reuse it); start the claim with a fresh --durable-root; keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it") {
			t.Fatalf("the refusal %v does not state the operator rule", err)
		}
		return
	}
	got := make([]byte, 4096)
	if err == nil {
		_, _ = px.Backend("v1").Read(ctx, hole, got)
	}
	t.Fatalf("X's claim of Y's version: %v (%d record writes; Y's block reads Y's bytes: %t); want refused before any record write", err, f.heads.Load()-before, bytes.Equal(got, yBlock))
}

// (c) The Live restart of a marked, still-fresh copy is unchanged: rule 4's
// restart write, and it serves.
func TestBlock12OpenAtAMarkedFreshCopyRestartsByRule4(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	crashedAfterItsClaim(t, ctx, rootX, cat, ref, at)
	claimed, _, _ := cat.ReadHead(ctx, ref)
	p2, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err != nil || localFresh(t, p2) {
		t.Fatalf("X's restart: %v; want rule 4's restart write, Fresh cleared", err)
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.Epoch != claimed.Epoch || h.Gen != claimed.Gen+1 || h.Holder != "srv-t" {
		t.Fatalf("after X's restart the record is epoch %d gen %d held by %q; want the claim's epoch %d, gen %d (one restart write)", h.Epoch, h.Gen, h.Holder, claimed.Epoch, claimed.Gen+1)
	}
	if _, err := p2.Backend("v1").Write(ctx, 4096, data); err != nil {
		t.Fatalf("X serves after its restart: %v", err)
	}
}

// (c) The gap the cut does not cover by itself: X's claim LANDED in the record
// but X stopped BEFORE its local mark (the claim's answer was lost; nothing
// was attached). The record leaves X by a recovery; Y claims, writes a block
// and detaches. X, not marked, is admitted: its claim seeds at the record's
// position, and EVERY block reads the record's bytes (Y's block, and the
// first holder's), none of X's own.
func TestBlock12OpenAtAClaimLandedBeforeTheMarkReadsTheRecordsBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	f.armed.Store(true) // the claim lands, its answer is lost
	p1, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err == nil {
		t.Fatal("setup: the lost claim answer reported success")
	}
	if localMarked(t, p1) {
		t.Fatal("setup: X was marked although its claim's answer was lost")
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateLive || h.Holder != "srv-t" {
		t.Fatalf("setup: X's claim did not land: %q held by %q", layout.StateName(h.State), h.Holder)
	}
	_ = p1.Close()

	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _ := cat.ReadHead(ctx, ref)
	recovered := h
	recovered.State = layout.StateDetached
	if err := st.UpdateHead(ctx, h.Gen, recovered, layout.CauseCommit); err != nil {
		t.Fatalf("setup: the record left as a recovery would leave it: %v", err)
	}
	r, _, _ := cat.ReadHead(ctx, ref)
	pu, err := openedAt(t, ctx, t.TempDir(), cat, ref, "srv-u", layout.At{VolumeID: r.VolumeID, Gen: r.Gen}, nil)
	if err != nil {
		t.Fatalf("Y's claim: %v", err)
	}
	yBlock := bytes.Repeat([]byte{0x59}, 4096)
	const hole = 200 * 4096
	if _, err := pu.Backend("v1").Write(ctx, hole, yBlock); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d := detachedAt(t, ctx, pu, cat, ref)

	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if err != nil {
		t.Fatalf("X's claim of Y's version (X not marked): %v; want admitted", err)
	}
	wholeVolume(t, ctx, px, map[int64][]byte{0: data, hole / 4096: yBlock})
}

// (d) The duties case: X's first claim was LOST UNAPPLIED (never landed,
// never marked). Y claims the same version, writes a block and detaches; X
// is admitted at Y's version and every block reads the record's bytes.
func TestBlock12OpenAtAClaimLostUnappliedIsAdmittedAndReadsTheRecordsBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	f.unapplied.Store(true)
	f.armed.Store(true) // the claim is dropped without being applied
	p1, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err == nil {
		t.Fatal("setup: the dropped claim reported success")
	}
	if localMarked(t, p1) {
		t.Fatal("setup: X was marked although its claim never landed")
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateDetached || h.Gen != at.Gen {
		t.Fatalf("setup: the dropped claim moved the record: %q gen %d", layout.StateName(h.State), h.Gen)
	}
	_ = p1.Close()
	f.unapplied.Store(false)

	pu, err := openedAt(t, ctx, t.TempDir(), cat, ref, "srv-u", at, nil)
	if err != nil {
		t.Fatalf("Y's claim: %v", err)
	}
	yBlock := bytes.Repeat([]byte{0x59}, 4096)
	const hole = 200 * 4096
	if _, err := pu.Backend("v1").Write(ctx, hole, yBlock); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d := detachedAt(t, ctx, pu, cat, ref)

	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d, nil)
	if err != nil {
		t.Fatalf("X's claim of Y's version (its first claim lost unapplied): %v; want admitted", err)
	}
	wholeVolume(t, ctx, px, map[int64][]byte{0: data, hole / 4096: yBlock})
}

// copyTree copies the files under src to dst as they are now (a running
// process's disk image).
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		to := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(to, 0o700)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(to, b, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// (3b) A failed sync of the descriptor that clears Fresh: the volume never
// serves (no guest write is admitted).
func TestBlock12OpenAtNoServiceWhenTheFreshClearFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	keep := clearLocalFresh
	clearLocalFresh = func(*storage.WALStore, string) error { return errors.New("test: the descriptor's sync failed") }
	defer func() { clearLocalFresh = keep }()
	px, err := openedAt(t, ctx, t.TempDir(), cat, ref, "srv-t", at, nil)
	if err == nil {
		t.Fatal("the opening succeeded although clearing Fresh failed")
	}
	if !localFresh(t, px) {
		t.Fatal("the local root is not fresh although its clear failed")
	}
	if _, werr := px.Backend("v1").Write(ctx, 4096, data); werr == nil {
		t.Fatal("a guest write was admitted although clearing Fresh failed")
	}
}

// wholeVolume reads every block of the 256-block volume and compares it
// with want (absent: zeros).
func wholeVolume(t *testing.T, ctx context.Context, p *DurableProvider, want map[int64][]byte) {
	t.Helper()
	zero := make([]byte, 4096)
	for b := int64(0); b < 256; b++ {
		got := make([]byte, 4096)
		if _, err := p.Backend("v1").Read(ctx, b*4096, got); err != nil {
			t.Fatalf("read block %d: %v", b, err)
		}
		w, ok := want[b]
		if !ok {
			w = zero
		}
		if !bytes.Equal(got, w) {
			t.Fatalf("block %d does not read the record's bytes", b)
		}
	}
}

// (1) A SERVED copy's claim is refused: X claims, SERVES (a guest write),
// and detaches; Y claims that version, writes and detaches; X's claim of
// Y's version is REFUSED with zero record writes.
func TestBlock12OpenAtAServedCopysClaimIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	rootX := t.TempDir()
	px, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", at, nil)
	if err != nil {
		t.Fatalf("X's claim: %v", err)
	}
	if _, err := px.Backend("v1").Write(ctx, 4096, data); err != nil {
		t.Fatalf("X serves: %v", err)
	}
	d1 := detachedAt(t, ctx, px, cat, ref)

	pu, err := openedAt(t, ctx, t.TempDir(), cat, ref, "srv-u", d1, nil)
	if err != nil {
		t.Fatalf("Y's claim: %v", err)
	}
	if _, err := pu.Backend("v1").Write(ctx, 200*4096, bytes.Repeat([]byte{0x59}, 4096)); err != nil {
		t.Fatalf("Y serves: %v", err)
	}
	d2 := detachedAt(t, ctx, pu, cat, ref)

	before := f.heads.Load()
	if _, err := openedAt(t, ctx, rootX, cat, ref, "srv-t", d2, nil); !errors.Is(err, ErrNamedOpeningRefused) || f.heads.Load() != before {
		t.Fatalf("the served copy X's claim of Y's version: %v (%d record writes); want refused and none", err, f.heads.Load()-before)
	}
}
