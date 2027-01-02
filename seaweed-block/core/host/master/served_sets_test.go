package master

import (
	"fmt"
	"maps"
	"slices"
	"testing"
)

// The set of volumes a server holds is made again after a change of any fact
// it is made from, and only then: the promotion gate asks for it several times
// a tick for each volume, and to make it reads every placement and line.
func TestServedByIsMadeOncePerChange(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	// The sets are asked for before each change, so that there is one to keep.
	after := func(change string, onA, onB int) {
		t.Helper()
		for server, n := range map[string]int{"node-a": onA, "node-b": onB} {
			got, want := slices.Sorted(maps.Keys(r.m.servedBy(server))), r.m.volumesServedBy(server)
			if len(want) != n || !slices.Equal(got, want) {
				t.Fatalf("after %s: %s holds %v, want %v (%d volumes)", change, server, got, want, n)
			}
		}
	}
	after("the start", 0, 0)
	for i := range 50 {
		vol := fmt.Sprintf("v%02d", i)
		r.createVolume(t, vol)
		r.place(t, vol, "node-a")
	}
	after("50 placements", 50, 0)
	r.issueMove(t, "moved", "m1") // placed on node-a; a move puts its line on node-b
	after("a move", 50, 1)
	if err := r.m.Lifecycle().Volumes.DeleteVolume("moved"); err != nil {
		t.Fatal(err)
	}
	after("the removal of the moved volume's record", 50, 0)
	r.m.noWork.Store("v00", "deleted") // stored and counted together (spec_retirement.go)
	r.m.noWorkChanges.Add(1)
	after("the proof that a volume is deleted", 49, 0)
	if err := r.m.Lifecycle().Placements.DeletePlacement("v01"); err != nil {
		t.Fatal(err)
	}
	after("the removal of a placement", 48, 0)

	r.m.reads.note("node-a", "v02", "p", 1)
	if n := testing.AllocsPerRun(100, func() {
		if !r.m.placementEligible("node-a") || !r.m.placementEligible("node-b") {
			t.Fatal("a server that reads the cluster's format level may hold no volume")
		}
	}); n != 0 {
		t.Fatalf("with nothing changed, a question about each of two servers made %v allocations, want none", n)
	}
}
