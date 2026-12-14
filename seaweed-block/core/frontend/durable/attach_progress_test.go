package durable

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Each attach attempt reports its own count from zero, as RecoveryAttach:
// a retry that redoes the same work reports nothing above the first
// attempt's high-water mark, so an attach that keeps failing cannot keep
// renewing the host's inactivity window.
func TestAttachProgressCountsEachAttemptFromZero(t *testing.T) {
	type rep struct {
		phase storage.RecoveryPhase
		done  uint64
	}
	var got []rep
	p := &DurableProvider{cfg: ProviderConfig{RecoveryProgress: func(ph storage.RecoveryPhase, done uint64) { got = append(got, rep{ph, done}) }}}
	first := p.attachProgress()
	first(256)
	first(256)
	second := p.attachProgress()
	second(256)
	want := []rep{{storage.RecoveryAttach, 256}, {storage.RecoveryAttach, 512}, {storage.RecoveryAttach, 256}}
	if len(got) != len(want) {
		t.Fatalf("reports %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reports %v, want %v (each attempt counts from zero)", got, want)
		}
	}
	// The host keeps the furthest (phase, done): the second attempt's 256
	// is below the first's 512 and moves nothing.
	hw := uint64(0)
	advanced := 0
	for _, r := range got {
		if r.done > hw {
			hw, advanced = r.done, advanced+1
		}
	}
	if advanced != 2 {
		t.Fatalf("the retry advanced the high-water mark: %d advances", advanced)
	}
	if (&DurableProvider{}).attachProgress() != nil {
		t.Fatal("no callback: no reporter")
	}
}

// An attach's remote call is bounded on its own by chunkAttachTimeout,
// whatever the attach context: the attempt itself carries no deadline, so
// its volume-sized local work is never cut off by one.
func TestAttachRemoteCallsCarryTheirOwnBound(t *testing.T) {
	r := &closeBoundRemote{done: context.Background()}
	attach, cancel := context.WithCancel(context.Background()) // as the retry loop passes it: no deadline
	defer cancel()
	r.setAttach(attach, nil)
	c, end := r.bind(context.Background())
	defer end()
	dl, ok := c.Deadline()
	if !ok || time.Until(dl) > chunkAttachTimeout || time.Until(dl) < chunkAttachTimeout-5*time.Second {
		t.Fatalf("an attach-time remote call has deadline %v (ok=%v), want about %s from now", dl, ok, chunkAttachTimeout)
	}
	r.setAttach(nil, nil)
	c2, end2 := r.bind(context.Background())
	defer end2()
	if _, ok := c2.Deadline(); ok {
		t.Fatal("outside an attach, a remote call gained a deadline")
	}
	cancel()
	r.setAttach(attach, nil)
	c3, end3 := r.bind(context.Background())
	defer end3()
	if c3.Err() == nil {
		t.Fatal("a call bound to an ended attach did not end")
	}
}

// An attach's whole-manifest read (GetHead) carries no bound as a whole:
// it carries the per-fetch rule (chunkAttachTimeout for each root or
// segment fetch) and the attempt's progress for each completed segment.
// Outside an attach it is an ordinary call; an ended attach ends it.
func TestAttachManifestReadCarriesThePerFetchRule(t *testing.T) {
	r := &closeBoundRemote{done: context.Background()}
	attach, cancel := context.WithCancel(context.Background())
	defer cancel()
	var got uint64
	r.setAttach(attach, func(n uint64) { got += n })
	c, end := r.bindManifest(context.Background())
	defer end()
	if _, ok := c.Deadline(); ok {
		t.Fatal("an attach's manifest read is bounded as a whole")
	}
	af, ok := storage.AttachFetchFrom(c)
	if !ok || af.Bound != chunkAttachTimeout || af.Done == nil {
		t.Fatalf("the manifest read carries %+v (ok=%v), want the per-fetch bound and the attempt's progress", af, ok)
	}
	af.Done(7)
	if got != 7 {
		t.Fatalf("a completed segment did not reach the attempt's progress (%d)", got)
	}
	r.setAttach(nil, nil)
	c2, end2 := r.bindManifest(context.Background())
	defer end2()
	if _, ok := storage.AttachFetchFrom(c2); ok {
		t.Fatal("outside an attach, a manifest read carries the attach rule")
	}
	cancel()
	r.setAttach(attach, nil)
	c3, end3 := r.bindManifest(context.Background())
	defer end3()
	if c3.Err() == nil {
		t.Fatal("a manifest read bound to an ended attach did not end")
	}
}

// manifestCapture records the context its GetHead was called with.
type manifestCapture struct {
	storage.ChunkRemote
	got context.Context
}

func (m *manifestCapture) GetHead(ctx context.Context) (storage.ChunkHead, error) {
	m.got = ctx
	return storage.ChunkHead{}, nil
}

// GetHead itself, as the layer calls it during an attach, reaches the
// remote with the per-fetch rule and no bound around the read.
func TestAttachGetHeadUsesThePerFetchRule(t *testing.T) {
	inner := &manifestCapture{}
	r := &closeBoundRemote{ChunkRemote: inner, done: context.Background()}
	attach, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.setAttach(attach, func(uint64) {})
	if _, err := r.GetHead(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := inner.got.Deadline(); ok {
		t.Fatal("GetHead during an attach is bounded as a whole")
	}
	if af, ok := storage.AttachFetchFrom(inner.got); !ok || af.Bound != chunkAttachTimeout {
		t.Fatalf("GetHead during an attach carries %+v (ok=%v)", af, ok)
	}
}
