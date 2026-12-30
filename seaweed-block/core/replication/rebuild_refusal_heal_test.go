package replication

import (
	"context"
	"sync"
	"testing"
	"time"
)

// A heal whose reconciliation began before a rebuild refusal is older than
// the refusal: the peer stays Degraded with its reason. A heal that begins
// after the refusal is newer and clears it.
func TestReplicaPeer_HealBegunBeforeARefusalKeepsIt(t *testing.T) {
	const refused = "legacy_rebuild_refused"
	peer, _, _ := setupPeerWithRealReplica(t)
	peer.Invalidate("test: degraded before the heal")
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHeal := func() { releaseOnce.Do(func() { close(release) }) }
	peer.setReconcile(func(context.Context, uint64) (bool, bool, string) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return true, false, ""
	})
	// Cleanups run last-in first-out: release the worker, then join it, so
	// a failure below cannot leave it blocked in the reconcile.
	done := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the heal worker did not return after its release")
		}
	})
	t.Cleanup(releaseHeal)
	healed := make(chan bool, 1)
	go func() {
		defer close(done)
		healed <- peer.HealIfInSync(context.Background(), "test heal")
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the heal never reached its reconcile")
	}
	peer.InvalidateRebuildRefused(refused)
	releaseHeal()
	var ok bool
	select {
	case ok = <-healed:
	case <-time.After(5 * time.Second):
		t.Fatal("the heal did not return after its reconcile was released")
	}
	if ok {
		t.Fatal("a heal that began before the refusal reported the peer healthy")
	}
	if st := peer.Status(); st.State != ReplicaDegraded.String() || st.RebuildRefused != refused {
		t.Fatalf("after the older heal: state %q RebuildRefused %q, want degraded with %q", st.State, st.RebuildRefused, refused)
	}

	if !peer.HealIfInSync(context.Background(), "test heal") {
		t.Fatalf("a heal begun after the refusal did not heal: state %s", peer.State())
	}
	if got := peer.Status().RebuildRefused; got != "" {
		t.Fatalf("a heal begun after the refusal kept RebuildRefused %q", got)
	}
}
