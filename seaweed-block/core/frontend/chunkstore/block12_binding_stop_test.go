package chunkstore

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// stopFiler answers the first armed HEAD update as lost (not applied); every
// later HEAD update (the settler's resend) blocks until its context ends.
// It counts HEAD updates started and in flight.
type stopFiler struct {
	*fakeFiler
	armed    atomic.Bool
	lostOnce atomic.Bool
	started  atomic.Int64
	inFlight atomic.Int64
}

func (f *stopFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !f.armed.Load() || !isRecordEntry(dir, e.GetName()) {
		return f.fakeFiler.UpdateEntry(ctx, dir, e, expected)
	}
	f.started.Add(1)
	if f.lostOnce.CompareAndSwap(false, true) {
		return errors.New("connection reset: the answer is lost")
	}
	f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	<-ctx.Done()
	return ctx.Err()
}

// F6: the provider's close drives the settler. Unbind
// (what close calls before releasing the host lock) returns only after the
// settler of a lost reply has ended, and no record write starts after it
// returns. Both formats.
func TestBlock12UnbindJoinsTheSettler(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(map[bool]string{false: "unnamed", true: "named"}[named], func(t *testing.T) {
			ctx := context.Background()
			f := &stopFiler{fakeFiler: newFakeFiler()}
			cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
			if err != nil {
				t.Fatal(err)
			}
			geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
			v := newRef(t, "v")
			if named {
				v = createNamed(t, ctx, cat, "v", geo)
			} else {
				_, err = cat.CreateVolume(ctx, v, geo)
			}
			if err != nil {
				t.Fatal(err)
			}
			raw, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			var h layout.Head
			if named {
				h = claimNamedAt(t, ctx, raw, geo)
			} else {
				h, err = layout.Start(ctx, raw, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: anyStart})
			}
			if err != nil {
				t.Fatal(err)
			}
			unbind := cat.BindVolume(v, h)
			s, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			f.armed.Store(true)
			me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}
			if _, err := layout.RunBegin(ctx, s, me, sessionFor(named)); err == nil {
				t.Fatal("setup: the lost begin reported success")
			}
			// The settler reads (record unchanged) and resends; the resend blocks.
			wctx, wcancel := waits.Deadline(t, ctx, 30*time.Second)
			defer wcancel()
			if err := waits.Poll(wctx, "the settler's resend reaches the store", 10*time.Millisecond, func(context.Context) (bool, error) {
				return f.inFlight.Load() > 0, nil
			}); err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() { unbind(); close(done) }()
			if err := waits.Closed(wctx, "unbind returns", done); err != nil {
				t.Fatal(err)
			}
			if n := f.inFlight.Load(); n != 0 {
				t.Fatalf("unbind returned while the settler's record write is still in flight (%d): close would release the host lock under it", n)
			}
			after := f.started.Load()
			if err := waits.Absent(wctx, "a record write started after unbind returned", 300*time.Millisecond, func() bool { return f.started.Load() != after }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// holdReadFiler answers the first armed HEAD update as lost (not applied);
// from then on HEAD lookups are held, IGNORING their cancellation, until
// release is closed. It counts HEAD updates started.
type holdReadFiler struct {
	*fakeFiler
	armed   atomic.Bool
	lost    atomic.Bool
	held    atomic.Int64
	started atomic.Int64
	release chan struct{}
}

func (f *holdReadFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !f.armed.Load() || !isRecordEntry(dir, e.GetName()) {
		return f.fakeFiler.UpdateEntry(ctx, dir, e, expected)
	}
	f.started.Add(1)
	if f.lost.CompareAndSwap(false, true) {
		return errors.New("connection reset: the answer is lost")
	}
	return f.fakeFiler.UpdateEntry(ctx, dir, e, expected)
}

func (f *holdReadFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.lost.Load() && isRecordEntry(dir, name) {
		f.held.Add(1)
		<-f.release // ignores ctx: a transport that does not honour cancellation
		f.held.Add(-1)
	}
	return f.fakeFiler.LookupEntry(ctx, dir, name)
}

// F6 with a READ held past the release: the settler's read
// of an unchanged record is held, ignoring cancellation, while the process
// releases the binding; when the read returns, no record write is sent (the
// settlement's resend goes through its own, released binding), and the
// binding is not forgotten while its settlement still runs. Both formats.
func TestBlock12ReleaseWithAHeldReadSendsNothing(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(map[bool]string{false: "unnamed", true: "named"}[named], func(t *testing.T) {
			ctx := context.Background()
			f := &holdReadFiler{fakeFiler: newFakeFiler(), release: make(chan struct{})}
			cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
			if err != nil {
				t.Fatal(err)
			}
			geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
			v := newRef(t, "v")
			if named {
				v = createNamed(t, ctx, cat, "v", geo)
			} else {
				_, err = cat.CreateVolume(ctx, v, geo)
			}
			if err != nil {
				t.Fatal(err)
			}
			raw, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			var h layout.Head
			if named {
				h = claimNamedAt(t, ctx, raw, geo)
			} else {
				h, err = layout.Start(ctx, raw, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: anyStart})
			}
			if err != nil {
				t.Fatal(err)
			}
			unbind := cat.BindVolume(v, h)
			s, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			f.armed.Store(true)
			if _, err := layout.RunBegin(ctx, s, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}, sessionFor(named)); err == nil {
				t.Fatal("setup: the lost begin reported success")
			}
			wctx, wcancel := waits.Deadline(t, ctx, 60*time.Second)
			defer wcancel()
			if err := waits.Poll(wctx, "the settler's read is held", 10*time.Millisecond, func(context.Context) (bool, error) {
				return f.held.Load() > 0, nil
			}); err != nil {
				close(f.release)
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() { unbind(); close(done) }()
			if err := waits.Closed(wctx, "unbind returns (it must not hang on the held read)", done); err != nil {
				close(f.release)
				t.Fatal(err)
			}
			_, stillBound := cat.bindings.Load(v.Dir())
			before := f.started.Load()
			close(f.release) // the held read returns: the record is unchanged
			if err := waits.Absent(wctx, "a record write started after the release", 500*time.Millisecond, func() bool { return f.started.Load() != before }); err != nil {
				t.Fatal(err)
			}
			if !stillBound {
				t.Fatal("the binding was forgotten while its settlement's read was still held")
			}
		})
	}
}

// sessionFor is the name a test gives the kernel's begin: none on a named
// volume (its record names its own session), one of its own otherwise.
func sessionFor(named bool) string {
	if named {
		return ""
	}
	return "s1"
}
