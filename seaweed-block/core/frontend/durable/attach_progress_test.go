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
	r.setAttach(attach)
	c, end := r.bind(context.Background())
	defer end()
	dl, ok := c.Deadline()
	if !ok || time.Until(dl) > chunkAttachTimeout || time.Until(dl) < chunkAttachTimeout-5*time.Second {
		t.Fatalf("an attach-time remote call has deadline %v (ok=%v), want about %s from now", dl, ok, chunkAttachTimeout)
	}
	r.setAttach(nil)
	c2, end2 := r.bind(context.Background())
	defer end2()
	if _, ok := c2.Deadline(); ok {
		t.Fatal("outside an attach, a remote call gained a deadline")
	}
	cancel()
	r.setAttach(attach)
	c3, end3 := r.bind(context.Background())
	defer end3()
	if c3.Err() == nil {
		t.Fatal("a call bound to an ended attach did not end")
	}
}
