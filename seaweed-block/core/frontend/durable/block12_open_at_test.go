package durable

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// openAtFiler counts HEAD updates and, once armed, applies the next one and
// loses its answer.
type openAtFiler struct {
	*chunkstore.MemFiler
	heads     atomic.Int64
	armed     atomic.Bool
	unapplied atomic.Bool            // when armed: drop the claim WITHOUT applying it
	atHead    atomic.Pointer[func()] // runs when a HEAD update comes to the store
	hold      atomic.Bool            // the next HEAD update is held before its conditional write; its answer is lost
	release   chan struct{}
	heldDone  chan error
	sent      []string // HEAD update contents, in order
	sentMu    sync.Mutex
	// failReadsAfter: when > 0, that many HEAD reads pass, then every HEAD
	// read fails (a store that stops answering reads).
	failReadsAfter atomic.Int64
	readsFailing   atomic.Bool
}

func (f *openAtFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if isRecordEntry(dir, name) && (f.readsFailing.Load() || f.failReadsAfter.Load() > 0) {
		if f.readsFailing.Load() {
			return nil, errors.New("connection reset: the store does not answer the read")
		}
		if f.failReadsAfter.Add(-1) == 0 {
			f.readsFailing.Store(true)
		}
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

func (f *openAtFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if isRecordEntry(dir, e.GetName()) {
		f.heads.Add(1)
		f.sentMu.Lock()
		f.sent = append(f.sent, string(e.GetContent()))
		f.sentMu.Unlock()
		if at := f.atHead.Load(); at != nil {
			(*at)()
		}
		if f.hold.CompareAndSwap(true, false) {
			release, done := f.release, f.heldDone
			go func() {
				<-release
				done <- f.MemFiler.UpdateEntry(context.Background(), dir, e, expected)
			}()
			return errors.New("connection reset: the claim is held before the store, its answer lost")
		}
		if f.unapplied.Load() && f.armed.CompareAndSwap(true, false) {
			return errors.New("connection reset: the claim was dropped before the store")
		}
	}
	err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	if err == nil && isRecordEntry(dir, e.GetName()) && f.armed.CompareAndSwap(true, false) {
		return errors.New("connection reset: the claim's answer is lost")
	}
	return err
}

// movedNamed: holder A (srv-a) writes block 0, cuts and detaches a named volume;
// it returns the catalog, the volume and the exact version A left.
func movedNamed(t *testing.T, f *openAtFiler) (*chunkstore.BCatalog, chunkstore.VolumeRef, *kzLayoutBlobs, layout.At, []byte) {
	t.Helper()
	ctx := context.Background()
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref // the one create: the record's id is the volume's
	// The birth decides the path: A, the first holder, opens the born record
	// at its exact version (OpenAt), not through the master path.
	born, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	a := openAtProvider(t, t.TempDir(), cat, ref, "srv-a", noMaster)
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
	if _, _, err := a.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil || h.State != layout.StateDetached || h.Position == 0 {
		t.Fatalf("setup: A's record %+v (%v); want Detached with a position", h, err)
	}
	return cat, ref, b, layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, data
}

func openAtProvider(t *testing.T, root string, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, holder string, view frontend.ProjectionView) *DurableProvider {
	t.Helper()
	return openAtProviderBlocks(t, root, cat, ref, holder, view, 256)
}

func openAtProviderBlocks(t *testing.T, root string, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, holder string, view frontend.ProjectionView, blocks uint32) *DurableProvider {
	t.Helper()
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: blocks, ChunkBlocks: 16, ChunkHolder: holder,
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, ref, me)
		},
	}, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// noMaster is a host with no master: its volume and replica, no line.
var noMaster = precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1"}}

// Target srv-t, on an empty disk, opens at A's exact version
// with no master: its copy is seeded at P before its claim, it claims, and it
// serves A's acknowledged data.
func TestBlock12OpenAtClaimsAMovedVolume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", at); err != nil {
		t.Fatalf("OpenAt: %v", err)
	}
	h, _, _ := cat.ReadHead(ctx, ref)
	if h.State != layout.StateLive || h.Holder != "srv-t" || h.Gen != at.Gen+1 {
		t.Fatalf("record after OpenAt %+v; want Live, srv-t, gen %d", h, at.Gen+1)
	}
	got := make([]byte, 4096)
	if _, err := p.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("T reads A's block: %v", err)
	}
	if _, err := p.Backend("v1").Write(ctx, 4096, data); err != nil {
		t.Fatalf("T serves a guest write: %v", err)
	}
	// The seed set the local log's head to P: the first guest write takes
	// P+1, so "written since the last cut = head - record position" reads 1.
	p.mu.Lock()
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	p.mu.Unlock()
	if _, _, head := ws.Boundaries(); head-h.Position != 1 {
		t.Fatalf("after the first guest write the head is %d, the record's position %d: distance %d, want 1", head, h.Position, int64(head)-int64(h.Position))
	}
}

// The claim lands, its answer is lost: the
// process stops with its disk ALREADY at P; a new process with the SAME at
// opens by its restart write (rule 4 first) and serves.
func TestBlock12OpenAtCrashAtTheClaimThenTheSameArgumentsServe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	root := t.TempDir()
	p := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	if err := p.OpenAt(ctx, "v1", at); err == nil {
		t.Fatal("setup: the lost claim reported success")
	}
	recBefore, _, _ := cat.ReadHead(ctx, ref)
	p.mu.Lock()
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	p.mu.Unlock()
	if pos, _, _ := ws.Boundaries(); pos < recBefore.Position {
		t.Fatalf("the stopped target's disk ends at %d, the record's position is %d: not anchored at P before the claim", pos, recBefore.Position)
	}
	_ = p.Close()
	q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := q.OpenAt(ctx, "v1", at); err != nil {
		t.Fatalf("the restart with the same at: %v", err)
	}
	got := make([]byte, 4096)
	if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("after the restart T reads A's block: %v", err)
	}
}

// A-T-A: A detaches; T opens at A's version, writes and
// detaches; A then opens its OLD disk at the record's new exact version: zero
// sends (only an empty copy seeded at P claims); a fresh target reads T's data
// cold.
func TestBlock12OpenAtRefusesAnOldCopyAtANewVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	tp := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := tp.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := tp.OpenAt(ctx, "v1", at); err != nil {
		t.Fatal(err)
	}
	tData := bytes.Repeat([]byte{0x7e}, 4096)
	if _, err := tp.Backend("v1").Write(ctx, 4096, tData); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tp.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	_ = tp.Close()
	h, _, _ := cat.ReadHead(ctx, ref)
	next := layout.At{VolumeID: h.VolumeID, Gen: h.Gen}
	// An old, non-fresh copy: a host that served this volume before (it opens,
	// serves, detaches), then tries the record's new version.
	old := openAtProvider(t, t.TempDir(), cat, ref, "srv-o", noMaster)
	if _, err := old.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := old.OpenAt(ctx, "v1", next); err != nil {
		t.Fatal(err)
	}
	if _, _, err := old.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	h, _, _ = cat.ReadHead(ctx, ref)
	later := layout.At{VolumeID: h.VolumeID, Gen: h.Gen}
	_ = old.Close()
	again := openAtProvider(t, old.cfg.StorageRoot, cat, ref, "srv-o", noMaster)
	if _, err := again.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	// The record moves on (a fresh target claims, writes and detaches), so the
	// old copy's disk is behind the record it would claim.
	ft := openAtProvider(t, t.TempDir(), cat, ref, "srv-f", noMaster)
	if _, err := ft.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := ft.OpenAt(ctx, "v1", later); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4096)
	if _, err := ft.Backend("v1").Read(ctx, 4096, got); err != nil || !bytes.Equal(got, tData) {
		t.Fatalf("a fresh target reads T's block cold: %v", err)
	}
	if _, err := ft.Backend("v1").Write(ctx, 8192, tData); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ft.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	_ = ft.Close()
	h, _, _ = cat.ReadHead(ctx, ref)
	sends := f.heads.Load()
	if err := again.OpenAt(ctx, "v1", layout.At{VolumeID: h.VolumeID, Gen: h.Gen}); err == nil {
		t.Fatal("an old, non-fresh copy claimed the record at a new version over its older disk")
	}
	if n := f.heads.Load() - sends; n != 0 {
		t.Fatalf("the old copy's refused opening sent %d record writes", n)
	}
}

// The claim is DROPPED unapplied (g unchanged): the process
// stops; the same disk and copy id reopen with the same at and claim
// successfully.
func TestBlock12OpenAtUnappliedClaimThenTheSameDiskClaims(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, data := movedNamed(t, f)
	root := t.TempDir()
	p := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	f.unapplied.Store(true)
	f.armed.Store(true)
	if err := p.OpenAt(ctx, "v1", at); err == nil {
		t.Fatal("setup: the dropped claim reported success")
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.Gen != at.Gen || h.State != layout.StateDetached {
		t.Fatalf("setup: the dropped claim changed the record: %+v", h)
	}
	p.mu.Lock()
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	p.mu.Unlock()
	id, _, _ := ws.LayoutIdentity()
	_ = p.Close()
	q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := q.OpenAt(ctx, "v1", at); err != nil {
		t.Fatalf("the same disk reopening at the same at: %v", err)
	}
	h, _, _ := cat.ReadHead(ctx, ref)
	if h.State != layout.StateLive || h.Holder != "srv-t" || h.ClaimID != id {
		t.Fatalf("record %+v; want Live, srv-t, the same copy id %s", h, id)
	}
	got := make([]byte, 4096)
	if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("after the reopen T reads A's block: %v", err)
	}
}

// 4b: the target's seed fails: zero claim sends.
func TestBlock12OpenAtSeedFailureSendsNoClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	prev := seedTargetCopy
	seedTargetCopy = func(*storage.WALStore, uint64) error { return errors.New("the seed's data fsync failed") }
	t.Cleanup(func() { seedTargetCopy = prev })
	sends := f.heads.Load()
	if err := p.OpenAt(ctx, "v1", at); err == nil {
		t.Fatal("the target opened though its seed could not run")
	}
	if n := f.heads.Load() - sends; n != 0 {
		t.Fatalf("a failed seed was followed by %d record writes; want none", n)
	}
}

// refusedForGood: a fresh copy on srv-t at A's old version meets a record
// that names srv-t with another copy id. Final refusal, zero record writes,
// nothing seeded, and the message names the operator's recovery.
func refusedForGood(t *testing.T, f *openAtFiler, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, at layout.At) {
	t.Helper()
	refusedForGoodFrom(t, f, cat, ref, at, false)
}

// refusedForGoodFrom with atP: the replaced disk already holds a copy at the
// record's position (an image copied in), so only the copy id refuses it.
func refusedForGoodFrom(t *testing.T, f *openAtFiler, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, at layout.At, atP bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateLive || h.Holder != "srv-t" {
		t.Fatalf("setup: record %v held by %q; want Live, srv-t", h.State, h.Holder)
	}
	q := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster) // the replaced disk
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	ws := q.volumes["v1"].storage.(*storage.WALStore)
	q.mu.Unlock()
	var seeded uint64
	if atP {
		rec, _, _ := cat.ReadHead(ctx, ref)
		if err := seedTargetCopy(ws, rec.Position); err != nil {
			t.Fatal(err)
		}
		seeded, _, _ = ws.Boundaries()
	}
	before := f.heads.Load()
	err := q.OpenAt(ctx, "v1", at)
	if !errors.Is(err, ErrNamedOpeningRefused) || !strings.Contains(err.Error(), "recovery") || strings.Contains(err.Error(), "current version") {
		t.Fatalf("a fresh copy under this host's own name: %v; want ErrNamedOpeningRefused naming recovery", err)
	}
	if n := f.heads.Load() - before; n != 0 {
		t.Fatalf("%d record writes; want none", n)
	}
	if pos, _, _ := ws.Boundaries(); pos != seeded {
		t.Fatalf("the refused copy was seeded to %d; want nothing", pos)
	}
}

// The replaced disk: srv-t holds the volume Live, its disk is replaced; the
// host name matches, only the stored copy id tells the two apart.
func TestBlock12OpenAtReplacedDiskRefusedForGood(t *testing.T) {
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(context.Background(), "v1", at); err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	refusedForGood(t, f, cat, ref, at)
	refusedForGoodFrom(t, f, cat, ref, at, true)
}

// A copy whose claim's fate is unknown is not replaced: the claim landed and
// its answer was lost; a fresh copy forced at the same version sends no
// second claim.
func TestBlock12OpenAtUnknownClaimThenAFreshCopyClaimsNothing(t *testing.T) {
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	if err := p.OpenAt(context.Background(), "v1", at); err == nil {
		t.Fatal("setup: the lost claim reported success")
	}
	_ = p.Close()
	refusedForGood(t, f, cat, ref, at)
}

// Duty A, the delayed case: the claim X is HELD before its conditional
// write, its answer lost, the process stops. The next process on the same
// disk reads Detached at g: it sends X's id again, no other id, and re-seeds
// nothing. Case held-first: the held write lands before the resend; case
// resend-first: the resend lands and the held write is refused on g. Either
// way the record names the copy the host holds, and it serves.
func TestBlock12OpenAtHeldClaimThenTheSameCopyClaimsAgain(t *testing.T) {
	for _, heldFirst := range []bool{true, false} {
		name := "resend lands first"
		if heldFirst {
			name = "held lands first"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := &openAtFiler{MemFiler: chunkstore.NewMemFiler(), release: make(chan struct{}), heldDone: make(chan error, 1)}
			cat, ref, _, at, data := movedNamed(t, f)
			root := t.TempDir()
			p := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			f.hold.Store(true)
			if err := p.OpenAt(ctx, "v1", at); err == nil {
				t.Fatal("setup: the held claim reported success")
			}
			p.mu.Lock()
			x, _, _ := p.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
			p.mu.Unlock()
			_ = p.Close()
			if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateDetached || h.Gen != at.Gen {
				t.Fatalf("setup: the record is %v at %d; want still Detached at %d", h.State, h.Gen, at.Gen)
			}
			if heldFirst {
				close(f.release)
				if err := heldResult(t, f); err != nil {
					t.Fatalf("the held claim did not land: %v", err)
				}
			}
			seeds := 0
			defer func(s func(*storage.WALStore, uint64) error) { seedTargetCopy = s }(seedTargetCopy)
			orig := seedTargetCopy
			seedTargetCopy = func(ws *storage.WALStore, pos uint64) error { seeds++; return orig(ws, pos) }
			f.sentMu.Lock()
			from := len(f.sent)
			f.sentMu.Unlock()
			q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
			if _, err := q.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if err := q.OpenAt(ctx, "v1", at); err != nil {
				t.Fatalf("the same disk with the same at: %v", err)
			}
			if !heldFirst {
				close(f.release)
				if err := heldResult(t, f); err == nil {
					t.Fatal("the held claim landed after the resend: not refused on g")
				}
			}
			f.sentMu.Lock()
			sent := append([]string(nil), f.sent[from:]...)
			f.sentMu.Unlock()
			if len(sent) == 0 {
				t.Fatal("the next process sent nothing")
			}
			for i, c := range sent {
				if !strings.Contains(c, x) {
					t.Fatalf("send %d of the next process does not carry the copy's id %s", i, x)
				}
			}
			if seeds != 0 {
				t.Fatalf("the next process re-seeded %d times; want none", seeds)
			}
			if h, _, _ := cat.ReadHead(ctx, ref); h.State != layout.StateLive || h.Holder != "srv-t" || h.ClaimID != x {
				t.Fatalf("record %v %q %q; want Live, srv-t, the copy's id %s", h.State, h.Holder, h.ClaimID, x)
			}
			got := make([]byte, 4096)
			if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("the copy does not serve A's data: %v", err)
			}
		})
	}
}

func heldResult(t *testing.T, f *openAtFiler) error {
	t.Helper()
	select {
	case err := <-f.heldDone:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("the held claim's write did not return within 20 s")
		return nil
	}
}

// The master path (Start, not OpenAt) on a named volume: the birth decides the
// path, so layout.Start refuses the born record at its read (before the
// geometry or any other check); the provider takes it as a named final
// refusal: exit 78, no record write.
func TestBlock12MasterPathNamedFinalRefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, _, _ := movedNamed(t, f)
	b := openAtProviderBlocks(t, t.TempDir(), cat, ref, "srv-b", precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 4, EndpointVersion: 1}}, 256)
	if _, err := b.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	before := f.heads.Load()
	_, err := b.RecoverVolume(ctx, "v1")
	if !errors.Is(err, ErrNamedOpeningRefused) || !errors.Is(err, layout.ErrNamedNeedsStartAt) {
		t.Fatalf("master-path start of a named volume: %v; want ErrNamedOpeningRefused wrapping ErrNamedNeedsStartAt", err)
	}
	if n := f.heads.Load() - before; n != 0 {
		t.Fatalf("%d record writes; want none", n)
	}
	b.mu.Lock()
	gen := b.volumes["v1"].recoverGen
	b.mu.Unlock()
	if !b.ChunkStartupNamedRefused("v1", gen) {
		t.Fatal("the ended startup does not report the named refusal: the process would exit 75 and be restarted")
	}
}

// The three refusal messages, one per cure. A stale version: start again with
// the record's current version (a fresh authorization), never recovery.
func TestBlock12OpenAtStaleVersionSaysStartWithTheCurrentVersion(t *testing.T) {
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, at, _ := movedNamed(t, f)
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	err := p.OpenAt(context.Background(), "v1", layout.At{VolumeID: at.VolumeID, Gen: at.Gen - 1})
	if !errors.Is(err, ErrNamedOpeningRefused) || !strings.Contains(err.Error(), "current version") || strings.Contains(err.Error(), "recovery") {
		t.Fatalf("a stale version: %v; want ErrNamedOpeningRefused saying start with the current version, no recovery", err)
	}
}

// absentHeadStore has no record: every read is absent; a write is counted.
type absentHeadStore struct{ writes int }

func (s *absentHeadStore) ReadHead(context.Context) (layout.Head, bool, error) {
	return layout.Head{}, false, nil
}
func (s *absentHeadStore) UpdateHead(context.Context, uint64, layout.Head, layout.HeadWriteCause) error {
	s.writes++
	return nil
}
func (s *absentHeadStore) ReadVolumeRecord(context.Context) (layout.Volume, bool, error) {
	return layout.Volume{}, false, nil
}

// HEAD-reader census probe: the refusal's read of an absent HEAD shows the
// cause only (no cure is prescribed from a read that found nothing) and
// writes nothing.
func TestNamedRefusalOnAnAbsentHead(t *testing.T) {
	st := &absentHeadStore{}
	err := namedRefusal(context.Background(), st, "srv-t", "k-t", nil, layout.ErrHeadAbsent)
	if !errors.Is(err, ErrNamedOpeningRefused) || !errors.Is(err, layout.ErrHeadAbsent) ||
		strings.Contains(err.Error(), "current version") || strings.Contains(err.Error(), "recovery") || st.writes != 0 {
		t.Fatalf("%v (%d writes); want ErrNamedOpeningRefused wrapping ErrHeadAbsent, no cure, none", err, st.writes)
	}
}

// liveHeadStore reads one Live record.
type liveHeadStore struct {
	absentHeadStore
	h layout.Head
}

func (s *liveHeadStore) ReadHead(context.Context) (layout.Head, bool, error) { return s.h, true, nil }

// A Live record naming THIS copy (refused for another cause, such as a
// geometry mismatch) is not sent to recovery: the cause only. A Live record
// naming another copy is.
func TestNamedRefusalOnALiveRecordJudgesTheCopy(t *testing.T) {
	ctx := context.Background()
	mine := &liveHeadStore{h: layout.Head{State: layout.StateLive, Holder: "srv-t", ClaimID: "k-t"}}
	err := namedRefusal(ctx, mine, "srv-t", "k-t", nil, layout.ErrGeometryMismatch)
	if !errors.Is(err, ErrNamedOpeningRefused) || strings.Contains(err.Error(), "recovery") || strings.Contains(err.Error(), "current version") {
		t.Fatalf("a Live record naming this copy: %v; want the cause only", err)
	}
	other := &liveHeadStore{h: layout.Head{State: layout.StateLive, Holder: "srv-t", ClaimID: "k-old"}}
	if err := namedRefusal(ctx, other, "srv-t", "k-t", nil, layout.ErrNotAtVersion); !strings.Contains(err.Error(), "recovery") {
		t.Fatalf("a Live record naming another copy: %v; want recovery", err)
	}
}

// HEAD-reader census probe: namedVolume on an absent HEAD and no VOLUME
// record is not named, and writes nothing.
func TestNamedVolumeOnAnAbsentHead(t *testing.T) {
	st := &absentHeadStore{}
	if namedVolume(context.Background(), st) || st.writes != 0 {
		t.Fatalf("absent HEAD, no VOLUME record: named, or %d writes; want unnamed, none", st.writes)
	}
}

// The guard's refusal is itself the proof that the volume is named: when the
// read after it fails (a born record has no VOLUME record to fall back on),
// the master-path start is still a named final refusal: zero writes, exit 78.
func TestBlock12MasterPathNamedRefusalHoldsWhenTheRereadFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, _, _ := movedNamed(t, f)
	b := openAtProviderBlocks(t, t.TempDir(), cat, ref, "srv-b", precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 4, EndpointVersion: 1}}, 256)
	if _, err := b.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	before := f.heads.Load()
	f.failReadsAfter.Store(1) // Start's read passes and sees the birth; every read after it fails
	_, err := b.RecoverVolume(ctx, "v1")
	if !errors.Is(err, ErrNamedOpeningRefused) || !errors.Is(err, layout.ErrNamedNeedsStartAt) || !f.readsFailing.Load() {
		t.Fatalf("master-path start of a named volume, the reread failing (reads failing %v): %v; want ErrNamedOpeningRefused wrapping ErrNamedNeedsStartAt", f.readsFailing.Load(), err)
	}
	if n := f.heads.Load() - before; n != 0 {
		t.Fatalf("%d record writes; want none", n)
	}
	b.mu.Lock()
	gen := b.volumes["v1"].recoverGen
	b.mu.Unlock()
	if !b.ChunkStartupNamedRefused("v1", gen) {
		t.Fatal("the ended startup does not report the named refusal: the process would exit 75 and be restarted")
	}
}
