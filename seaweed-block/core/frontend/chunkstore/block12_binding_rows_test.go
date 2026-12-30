package chunkstore

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// scriptFiler answers armed HEAD updates from a script, in order: "lost"
// (not applied, no answer), "refused" (not applied, a precondition answer),
// "apply" (applied, answered), "foreign" (a foreign record at the next
// generation is applied in its place, then no answer).
type scriptFiler struct {
	*fakeFiler
	mu     sync.Mutex
	script []string
	volume layout.VolumeID
}

func (f *scriptFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	var step string
	if e.GetName() == layout.HeadName && len(f.script) > 0 {
		step, f.script = f.script[0], f.script[1:]
	}
	f.mu.Unlock()
	switch step {
	case "lost":
		return errors.New("connection reset: no answer")
	case "refused":
		return ErrPrecondition
	case "foreign":
		gen, _ := strconv.ParseUint(string(expected["swb.layout.gen"]), 10, 64)
		cur, err := f.fakeFiler.LookupEntry(ctx, dir, layout.HeadName)
		if err != nil {
			return err
		}
		h, err := layout.DecodeHead(cur.Content, gen, f.volume)
		if err != nil {
			return err
		}
		h.Holder, h.ClaimID, h.Epoch = "z/z", "foreign", h.Epoch+1
		raw, err := h.Encode()
		if err != nil {
			return err
		}
		fe := &filerpb.Entry{Name: layout.HeadName, Content: raw, Extended: map[string][]byte{}}
		for k, v := range e.Extended {
			fe.Extended[k] = v
		}
		if err := f.fakeFiler.UpdateEntry(ctx, dir, fe, expected); err != nil {
			return err
		}
		return errors.New("connection reset: no answer")
	}
	return f.fakeFiler.UpdateEntry(ctx, dir, e, expected)
}

// boundRows is a claimed, bound volume over f, its bound store and binding.
func boundRows(t *testing.T, f *scriptFiler) (*LayoutStore, *layout.Binding, layout.Head) {
	t.Helper()
	ctx := context.Background()
	cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	v := newRef(t, "v")
	f.volume = v.ID
	if _, err := cat.CreateVolume(ctx, v, geo); err != nil {
		t.Fatal(err)
	}
	raw, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h, err := layout.Start(ctx, raw, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: anyStart})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cat.BindVolume(v, h))
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := cat.bindings.Load(v.Dir())
	return s, b.(*layout.Binding), h
}

// settling is the context of a settlement of b that the test runs itself. It
// holds the settlement's lock, as ReadHead does: the run that a lost reply
// starts in the background waits, and takes no step of the script.
func settling(t *testing.T, b *layout.Binding) context.Context {
	t.Helper()
	t.Cleanup(b.LockSettle())
	return context.WithValue(context.Background(), settlingKey{}, true)
}

// begin is the next write of the bound process: a session begin on h.
func begin(h layout.Head) layout.Head {
	n, _, err := h.Begin(layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}, "s1")
	if err != nil {
		panic(err)
	}
	return n
}

// A second lost reply during the resend keeps the write pending (only it
// may go again); the third sending settles it.
func TestBlock12RowSecondLostReplyDuringTheResend(t *testing.T) {
	f := &scriptFiler{fakeFiler: newFakeFiler()}
	s, b, h := boundRows(t, f)
	ctx := settling(t, b) // drive the sendings by hand
	next := begin(h)
	f.script = []string{"lost", "lost", "apply"}
	for i := 0; i < 2; i++ {
		if err := s.updateBound(ctx, b, h.Gen, next, layout.CauseSessionBegin); err == nil {
			t.Fatalf("sending %d: no answer reported as success", i+1)
		}
		if !b.Pending() {
			t.Fatalf("after lost sending %d the write is no longer pending", i+1)
		}
	}
	if err := s.updateBound(ctx, b, h.Gen, next, layout.CauseSessionBegin); err != nil {
		t.Fatalf("the third sending: %v", err)
	}
	if b.Pending() {
		t.Fatal("an accepted third sending left the write pending")
	}
}

// A resend REFUSED while the record has not moved fences (the one read
// shows g unchanged: not this write).
func TestBlock12RowRefusedResendOnAnUnchangedRecordFences(t *testing.T) {
	f := &scriptFiler{fakeFiler: newFakeFiler()}
	s, b, h := boundRows(t, f)
	ctx := settling(t, b)
	next := begin(h)
	f.script = []string{"lost", "refused"}
	_ = s.updateBound(ctx, b, h.Gen, next, layout.CauseSessionBegin)
	err := s.updateBound(ctx, b, h.Gen, next, layout.CauseSessionBegin)
	if !errors.Is(err, layout.ErrNotHolder) || b.Lost() == nil {
		t.Fatalf("a refused resend with the record unchanged: %v (lost %v); want the binding lost", err, b.Lost())
	}
}

// A foreign record at a higher generation while a write is pending fences
// at the settlement read.
func TestBlock12RowForeignHigherWhilePendingFences(t *testing.T) {
	f := &scriptFiler{fakeFiler: newFakeFiler()}
	s, b, h := boundRows(t, f)
	ctx := settling(t, b)
	f.script = []string{"foreign"}
	_ = s.updateBound(ctx, b, h.Gen, begin(h), layout.CauseSessionBegin)
	raw, _, found, rerr := s.ReadHeadObserved(context.Background())
	if _, err := b.Settle(raw, found, rerr); !errors.Is(err, layout.ErrNotHolder) {
		t.Fatalf("the settlement read of a foreign higher record: %v; want the binding lost", err)
	}
}

// An accepted reply advances the binding's generation by exactly one.
func TestBlock12RowAcceptedAdvancesByOne(t *testing.T) {
	f := &scriptFiler{fakeFiler: newFakeFiler()}
	s, b, h := boundRows(t, f)
	if err := s.updateBound(context.Background(), b, h.Gen, begin(h), layout.CauseSessionBegin); err != nil {
		t.Fatal(err)
	}
	got, err := b.Head()
	if err != nil || got.Gen != h.Gen+1 {
		t.Fatalf("after one accepted write the binding holds gen %d (%v); want %d", got.Gen, err, h.Gen+1)
	}
}
