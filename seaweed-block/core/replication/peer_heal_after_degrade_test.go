package replication

import (
	"context"
	"testing"
	"time"
)

// TestHealIfInSync_DroppedWhenTheReconcileIsStale: HealIfInSync reconciles
// outside the peer lock and only then marks the peer Healthy, and the
// adapter runs a batch's commands after releasing its own lock, so a newer
// fact can reach the peer between the two. A heal must not overwrite it:
// a degrade, a new recovery session or a divergence that lands while the
// reconcile runs leaves the peer in that state, and the heal reports false.
// Each case's reconcile makes the change itself and then answers in sync,
// which is the interleaving without a timing window.
func TestHealIfInSync_DroppedWhenTheReconcileIsStale(t *testing.T) {
	cases := []struct {
		name   string
		during func(p *ReplicaPeer)
		want   ReplicaState
	}{
		{"nothing newer", func(*ReplicaPeer) {}, ReplicaHealthy},
		{"a degrade", func(p *ReplicaPeer) { p.Invalidate("ship error: test") }, ReplicaDegraded},
		{"a recovery session start", func(p *ReplicaPeer) { p.SetState(ReplicaCatchingUp) }, ReplicaCatchingUp},
		{"a divergence", func(p *ReplicaPeer) { markDiverged(p, "test: diverged") }, ReplicaNeedsRebuild},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPeerForProbeTest(t, "r2", ReplicaDegraded, time.Millisecond, time.Millisecond)
			p.setReconcile(func(context.Context, uint64) (bool, bool, string) {
				tc.during(p)
				return true, false, ""
			})
			healed := p.HealIfInSync(context.Background(), "test heal")
			if got := p.State(); got != tc.want {
				t.Fatalf("after a heal whose reconcile saw %s: state %s, want %s", tc.name, got, tc.want)
			}
			if healed != (tc.want == ReplicaHealthy) {
				t.Fatalf("HealIfInSync = %v with the peer %s", healed, p.State())
			}
		})
	}
}

// TestHealIfInSync_NoReconcileDroppedWhenADegradeLands: without a reconcile
// (no epoch table) the heal still commits against the degrade count it read
// first, so a degrade landing before the commit stands.
func TestHealIfInSync_NoReconcileDroppedWhenADegradeLands(t *testing.T) {
	p := newPeerForProbeTest(t, "r2", ReplicaDegraded, time.Millisecond, time.Millisecond)
	p.setBeforeHealCommit(func() { p.Invalidate("ship error: test") })
	if p.HealIfInSync(context.Background(), "test heal") {
		t.Fatal("the heal reported Healthy over a degrade it did not see")
	}
	if got := p.State(); got != ReplicaDegraded {
		t.Fatalf("after the heal: state %s, want degraded", got)
	}
}

// TestHealIfInSync_ReportsItsOwnCommit: a heal whose commit is dropped
// reports false even when another heal, begun after the degrade, has since
// made the peer Healthy: the caller is told what its own heal did, not the
// peer's state.
func TestHealIfInSync_ReportsItsOwnCommit(t *testing.T) {
	for _, withReconcile := range []bool{true, false} {
		p := newPeerForProbeTest(t, "r2", ReplicaDegraded, time.Millisecond, time.Millisecond)
		if withReconcile {
			p.setReconcile(func(context.Context, uint64) (bool, bool, string) { return true, false, "" })
		}
		landed := false
		p.setBeforeHealCommit(func() {
			if landed {
				return // the second heal commits as it is
			}
			landed = true
			p.Invalidate("ship error: test")
			if !p.HealIfInSync(context.Background(), "second heal") {
				t.Errorf("reconcile=%v: the heal begun after the degrade did not heal", withReconcile)
			}
		})
		healed := p.HealIfInSync(context.Background(), "first heal")
		if got := p.State(); got != ReplicaHealthy {
			t.Fatalf("reconcile=%v: state %s after the second heal, want healthy", withReconcile, got)
		}
		if healed {
			t.Fatalf("reconcile=%v: the first heal, overtaken by the degrade, reported true", withReconcile)
		}
	}
}
