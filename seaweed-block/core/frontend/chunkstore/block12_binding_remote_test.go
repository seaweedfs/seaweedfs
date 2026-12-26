package chunkstore

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Rule 2 on a real LayoutRemote: a cut's session begin gets no answer - not landed, or landed
// unseen. After the store recovers, the next cut completes without a restart: the pending begin is resent as it
// was (same session id, same generation) or found to be this process's own.
func TestBlock12Step1_LostBeginIsResentAndTheCutCompletes(t *testing.T) {
	for _, landed := range []bool{false, true} {
		lh := newLayoutHost(t)
		s, l, r := lh.attach("v.bin", true, true)
		unbind := r.BindHead(lh.head())
		writeSync(t, s, map[uint32][]byte{3: block(0x33)})
		var lost atomic.Bool // the hook runs on the cut and on the background settler
		lost.Store(true)
		hook := func(p string) error {
			if isRecordPath(p) && lost.CompareAndSwap(true, false) {
				return errors.New("connection reset by peer")
			}
			return nil
		}
		lh.ff.mu.Lock() // the settler reads these under the filer's lock
		if landed {
			lh.ff.failUpdateAfterApply = hook
		} else {
			lh.ff.failUpdate = hook
		}
		lh.ff.mu.Unlock()
		if _, err := l.Cut(context.Background()); err == nil {
			t.Fatalf("landed=%t: a cut whose begin got no answer reported success", landed)
		}
		lh.ff.mu.Lock()
		lh.ff.failUpdate, lh.ff.failUpdateAfterApply = nil, nil
		lh.ff.mu.Unlock()
		if _, err := l.Cut(context.Background()); err != nil {
			t.Fatalf("landed=%t: the next cut after the store recovered: %v; want it to complete without a restart", landed, err)
		}
		if h := lh.head(); h.Current == nil || h.Activity.Kind != layout.ActIdle {
			t.Fatalf("landed=%t: HEAD after the cut %+v", landed, h)
		}
		unbind()
		_ = l.Close()
		_ = s.Close()
	}
}

// A non-holder process (the CLI, the master) never writes a named volume's Live, held record. The refusal sits at
// the conditional write itself, so it needs no pre-read; the same record Detached is written as before. A record
// without a birth (a master-leased volume's) is not refused by it: its holder stops at its lease's end.
func TestBlock12Step1_NonHolderWriteOfALiveRecordIsRefusedAtTheWrite(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	guarded, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	guarded.RefuseLiveWritesOfOthers()
	gs, err := guarded.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	live, _, err := gs.ReadHead(ctx)
	if err != nil || live.State != layout.StateLive || !live.CarriesBirth() {
		t.Fatalf("the named record: %+v %v; want Live with a birth", live, err)
	}
	if err := gs.UpdateHead(ctx, live.Gen, live, layout.CauseDependentAdd); !errors.Is(err, layout.ErrHolderActive) {
		t.Fatalf("a non-holder's write of the named Live record: %v; want ErrHolderActive", err)
	}
	if h, _, _ := cat.ReadHead(ctx, v); h.Gen != live.Gen {
		t.Fatalf("the refused write changed the record: gen %d -> %d", live.Gen, h.Gen)
	}
	detachNamed(t, ctx, r, 2)
	det, _, err := gs.ReadHead(ctx)
	if err != nil || det.State != layout.StateDetached {
		t.Fatalf("after the detach: %+v %v", det, err)
	}
	if err := gs.UpdateHead(ctx, det.Gen, det, layout.CauseDependentAdd); err != nil {
		t.Fatalf("a non-holder's write of the named Detached record: %v; want it as today", err)
	}

	// A record without a birth: the guard does not refuse it.
	uff, blobs := newFakeFiler(), newFakeBlobs()
	ucat, err := NewBCatalog(uff, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	u := newRef(t, "u")
	if _, err := ucat.CreateVolume(ctx, u, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, ucat, u, []byte("data"), "daily") // Live, held by s/r
	ug, err := NewBCatalog(uff, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	ug.RefuseLiveWritesOfOthers()
	us, err := ug.Store(u)
	if err != nil {
		t.Fatal(err)
	}
	uh, _, err := us.ReadHead(ctx)
	if err != nil || uh.State != layout.StateLive || uh.CarriesBirth() {
		t.Fatalf("the record without a birth: %+v %v; want Live without a birth", uh, err)
	}
	if err := us.UpdateHead(ctx, uh.Gen, uh, layout.CauseDependentAdd); err != nil {
		t.Fatalf("a non-holder's write of a Live record without a birth: %v; want it written", err)
	}
}

// raceFiler runs before once, just before the first HEAD update it forwards.
type raceFiler struct {
	Filer
	before func()
}

func (f *raceFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if b := f.before; b != nil && isRecordPath(path.Join(dir, e.Name)) {
		f.before = nil
		b()
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

// A failed read and a claim racing the non-holder's write each leave the record unchanged, byte for byte and g for g.
func TestBlock12Step1_NonHolderWriteFailedReadAndRacingClaim(t *testing.T) {
	ctx := context.Background()
	ff, blobs := newFakeFiler(), newFakeBlobs()
	cat, err := NewBCatalog(ff, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	v := newRef(t, "v")
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, cat, v, []byte("data"), "daily")
	detachVol(t, cat, v) // a record the non-holder may write
	rf := &raceFiler{Filer: ff}
	guarded, err := NewBCatalog(rf, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	guarded.RefuseLiveWritesOfOthers()
	raw := func() []byte {
		e, err := ff.LookupEntry(ctx, recordDirOf(v), recordNameOf(v))
		if err != nil {
			t.Fatal(err)
		}
		return e.Content
	}
	// A failed read: no write at all.
	before := raw()
	ff.failLookup = func(p string) error {
		if isRecordPath(p) {
			return errors.New("read failed")
		}
		return nil
	}
	if _, err := guarded.DeleteSnapshot(ctx, v, "daily"); err == nil {
		t.Fatal("a non-holder's write after a failed read succeeded")
	}
	ff.failLookup = nil
	if string(raw()) != string(before) {
		t.Fatal("a failed read changed the record")
	}
	// A claim racing the write: the record turns Live between the non-holder's read and its write.
	rf.before = func() {
		s, _ := cat.Store(v)
		if _, err := layout.Start(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 2, Holder: "s2/r"},
			layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k2", Fresh: true, CanStartFrom: anyStart}); err != nil {
			t.Fatalf("racing claim: %v", err)
		}
	}
	if _, err := guarded.DeleteSnapshot(ctx, v, "daily"); err == nil {
		t.Fatal("a non-holder's write landed over a record that turned Live")
	}
	claimed := raw()
	h, _, _ := cat.ReadHead(ctx, v)
	if h.State != layout.StateLive || h.Holder != "s2/r" || h.Snapshots["daily"].Root.Hash == ([32]byte{}) {
		t.Fatalf("after the race HEAD %+v; want the claimed Live record with its snapshot", h)
	}
	if string(raw()) != string(claimed) {
		t.Fatal("the refused write changed the Live record")
	}
}

// holdFiler holds the first HEAD update after holdNext is set until release.
type holdFiler struct {
	Filer
	mu       sync.Mutex
	holdNext bool
	entered  chan struct{}
	release  chan struct{}
}

func (f *holdFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if isRecordPath(path.Join(dir, e.Name)) {
		f.mu.Lock()
		hold := f.holdNext
		f.holdNext = false
		f.mu.Unlock()
		if hold {
			close(f.entered)
			<-f.release
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

// A begin dropped before landing; two readers each find the record unchanged.
// Settlement is serialised per binding and a refused later sending is settled by a read: g advances exactly once,
// neither reader fences, and the next write goes on.
func TestBlock12Step1_TwoReadersSettleALostBeginOnce(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	ff, blobs := newFakeFiler(), newFakeBlobs()
	hf := &holdFiler{Filer: ff, entered: make(chan struct{}), release: make(chan struct{})}
	cat, err := NewBCatalog(hf, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	v := newRef(t, "v")
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	s0, _ := cat.Store(v)
	h, err := layout.Start(ctx, s0, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "s/r"},
		layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k", Fresh: true, CanStartFrom: anyStart})
	if err != nil {
		t.Fatal(err)
	}
	defer cat.BindVolume(v, h)()
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	st, _ := cat.Store(v)
	dropped := true
	ff.failUpdate = func(p string) error {
		if dropped && isRecordPath(p) {
			dropped = false
			return errors.New("connection reset by peer") // not applied, no answer
		}
		return nil
	}
	session := activityName("s-", h.Gen+1)
	if _, err := layout.RunBegin(ctx, st, me, session); err == nil {
		t.Fatal("a dropped begin reported success")
	}
	hf.mu.Lock()
	hf.holdNext = true
	hf.mu.Unlock()
	read := func(out chan<- error) {
		s, _ := cat.Store(v)
		_, _, err := s.ReadHead(ctx)
		out <- err
	}
	r1, r2 := make(chan error, 1), make(chan error, 1)
	go read(r1)
	if err := waits.Closed(ctx, "the first reader's resend held", hf.entered); err != nil {
		t.Fatal(err)
	}
	go read(r2)
	_ = waits.Absent(ctx, "the second reader racing the held resend", 200*time.Millisecond, func() bool { return len(r2) > 0 })
	close(hf.release)
	for i, ch := range []chan error{r1, r2} {
		if err, rerr := waits.Recv(ctx, "reader done", ch); rerr != nil || err != nil {
			t.Fatalf("reader %d: %v %v; want no fence", i+1, err, rerr)
		}
	}
	e, err := ff.LookupEntry(ctx, recordDirOf(v), recordNameOf(v))
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeLayoutHeadEntry(e, v.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Gen != h.Gen+1 || got.Activity.Session != session {
		t.Fatalf("HEAD after the two readers: gen %d (want exactly %d), activity %+v", got.Gen, h.Gen+1, got.Activity)
	}
	if _, err := layout.RunAbort(ctx, st, me, session, layout.CauseSessionRollback); err != nil {
		t.Fatalf("the next write after the settlement: %v; want it to go on", err)
	}
}
