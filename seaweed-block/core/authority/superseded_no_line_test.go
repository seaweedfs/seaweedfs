package authority

import (
	"strings"
	"testing"
	"time"
)

// noLine is a publisher view with no line for any volume.
type noLine struct{}

func (noLine) LastAuthorityBasis(string, string) (AuthorityBasis, bool) {
	return AuthorityBasis{}, false
}
func (noLine) VolumeAuthorityLine(string) (AuthorityBasis, bool) { return AuthorityBasis{}, false }

// A volume without a line decides its first bind from the slot facts
// alone, so every superseded fact still drops the snapshot: an older fact
// of a process that has since restarted would otherwise bind the dead
// process at its old address.
func TestWithoutALineASupersededFactStillDropsTheSnapshot(t *testing.T) {
	t1 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2 := t1.Add(500 * time.Millisecond)
	snap := func(at time.Time, r1Incarnation, r1Addr string, r1Up bool) ClusterSnapshot {
		slot := func(r, s, addr, inc string, up bool) ReplicaCandidate {
			return ReplicaCandidate{ReplicaID: r, ServerID: s, DataAddr: "d-" + addr, CtrlAddr: "c-" + addr, Reachable: up, ReadyForPrimary: up, Eligible: true, Incarnation: inc, ObservedAt: at}
		}
		return ClusterSnapshot{
			Servers: []ServerObservation{{ServerID: "s1", Reachable: true, Eligible: true}, {ServerID: "s2", Reachable: true, Eligible: true}, {ServerID: "s3", Reachable: true, Eligible: true}},
			Volumes: []VolumeTopologySnapshot{{
				VolumeID: "v1",
				Slots: []ReplicaCandidate{
					slot("r1", "s1", r1Addr, r1Incarnation, r1Up),
					slot("r2", "s2", "r2", "r2-a", false),
					slot("r3", "s3", "r3", "r3-a", false),
				},
			}},
		}
	}
	ctrl := NewTopologyController(TopologyControllerConfig{ExpectedSlotsPerVolume: 3}, noLine{})
	// The newest facts: r1 restarted (a new process at a new address) and
	// is not reachable yet, so nothing is bound.
	if err := ctrl.SubmitClusterSnapshot(snap(t2, "r1-b", "r1-new", false)); err != nil {
		t.Fatal(err)
	}
	if o := ctrl.LastOutcome("v1"); strings.HasPrefix(o, "enqueued") {
		t.Fatalf("fixture: the newest facts bound already: %q", o)
	}
	// A delayed snapshot with r1's old process placeable at its old address.
	if err := ctrl.SubmitClusterSnapshot(snap(t1, "r1-a", "r1-old", true)); err != nil {
		t.Fatal(err)
	}
	if o := ctrl.LastOutcome("v1"); o != "no ask: superseded slot facts" {
		t.Fatalf("outcome %q; want the delayed snapshot dropped as superseded", o)
	}
}
