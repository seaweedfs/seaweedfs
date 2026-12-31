package volume

import (
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// A restarted primary process holds the dead process's line until the
// master re-issues it: that line's sessions (endpoint version, session id)
// are the ones each replica still holds, and a session opened on it could
// equal one of them. So the process adopts nothing on it (no replica
// session, no role) and adopts the re-issued line for itself.
func TestHost_ApplyFact_LineIssuedForAnotherProcessIsNotAdopted(t *testing.T) {
	rec := &orderingRecorder{}
	h, a, r := newStubbedHost(t, "vol1", "r1", rec)
	h.incarnation = "p2"
	fact := func(ev uint64, incarnation string) *control.AssignmentFact {
		return &control.AssignmentFact{
			VolumeId: "vol1", ReplicaId: "r1", Epoch: 5, EndpointVersion: ev,
			DataAddr: "127.0.0.1:1000", CtrlAddr: "127.0.0.1:1001",
			Peers:             []*control.ReplicaDescriptor{{ReplicaId: "r2", Epoch: 5, EndpointVersion: ev, DataAddr: "127.0.0.1:2000", CtrlAddr: "127.0.0.1:2001"}},
			PeerSetGeneration: 5<<32 | ev,
			LineIncarnation:   incarnation,
		}
	}
	h.applyFixtureFact(fact(1, "p1"))
	if r.callCount.Load() != 0 || a.callCount.Load() != 0 {
		t.Fatalf("the dead process's line was adopted: replica sets %d, assignments %d", r.callCount.Load(), a.callCount.Load())
	}
	h.ownAssignmentMu.RLock()
	recorded := h.ownAssignmentEpoch
	h.ownAssignmentMu.RUnlock()
	if recorded != 0 {
		t.Fatalf("the dead process's line was recorded as this process's assignment (epoch %d)", recorded)
	}
	h.applyFixtureFact(fact(2, "p2"))
	if r.callCount.Load() != 1 || a.callCount.Load() != 1 || a.lastInfo.EndpointVersion != 2 {
		t.Fatalf("the line re-issued for this process: replica sets %d, assignments %d (EV %d); want both at EV 2", r.callCount.Load(), a.callCount.Load(), a.lastInfo.EndpointVersion)
	}
}

// Where lines name their process (production), a line that names none is
// not this process's either: nothing is adopted until the master re-issues
// it for this process.
func TestHost_ApplyFact_UnnamedLineIsNotAdoptedWhereLinesNameTheirProcess(t *testing.T) {
	rec := &orderingRecorder{}
	h, a, r := newStubbedHost(t, "vol1", "r1", rec)
	h.incarnation = "p1"
	h.cfg.LinesNameTheirProcess = true
	fact := func(ev uint64, incarnation string) *control.AssignmentFact {
		return &control.AssignmentFact{
			VolumeId: "vol1", ReplicaId: "r1", Epoch: 5, EndpointVersion: ev,
			DataAddr: "127.0.0.1:1000", CtrlAddr: "127.0.0.1:1001",
			PeerSetGeneration: 5<<32 | ev,
			LineIncarnation:   incarnation,
		}
	}
	h.applyFixtureFact(fact(1, ""))
	if r.callCount.Load() != 0 || a.callCount.Load() != 0 {
		t.Fatalf("an unnamed line was adopted: replica sets %d, assignments %d", r.callCount.Load(), a.callCount.Load())
	}
	h.ownAssignmentMu.RLock()
	recorded := h.ownAssignmentEpoch
	h.ownAssignmentMu.RUnlock()
	if recorded != 0 {
		t.Fatalf("an unnamed line was recorded as this process's assignment (epoch %d)", recorded)
	}
	h.applyFixtureFact(fact(2, "p1"))
	if a.callCount.Load() != 1 || a.lastInfo.EndpointVersion != 2 {
		t.Fatalf("the line re-issued for this process: assignments %d (EV %d); want 1 at EV 2", a.callCount.Load(), a.lastInfo.EndpointVersion)
	}
}

// Only a line that names another primary makes this one a standby. A primary
// that has restarted still gets the line of the process before it. That line
// does not: the primary's host must wait for it, and not hear of a standby.
func TestHost_AnotherIsPrimary(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "r1", &orderingRecorder{})
	h.incarnation = "p2"
	if h.AnotherIsPrimary() {
		t.Error("before any line: want false")
	}
	for _, line := range []struct {
		what, server, replica, incarnation string
		epoch, ev                          uint64
		want                               bool
	}{
		{"the line of the process before it", "", "r1", "p1", 5, 1, false},
		{"its own line", "", "r1", "p2", 5, 2, false},
		{"a line for another replica", "s2", "r2", "q1", 6, 1, true},
		{"its own next line", "", "r1", "p2", 7, 1, false},
		{"a late copy of the line for the other replica", "s2", "r2", "q1", 6, 1, false},
		{"a line for this replica on another server", "s2", "r1", "q2", 8, 1, true},
		{"a newer line of the process before it", "", "r1", "p1", 9, 1, false},
	} {
		h.applyFixtureFact(&control.AssignmentFact{
			VolumeId: "vol1", ServerId: line.server, ReplicaId: line.replica, Epoch: line.epoch, EndpointVersion: line.ev,
			DataAddr: "127.0.0.1:1000", CtrlAddr: "127.0.0.1:1001",
			PeerSetGeneration: line.epoch<<32 | line.ev,
			LineIncarnation:   line.incarnation,
		})
		if got := h.AnotherIsPrimary(); got != line.want {
			t.Errorf("after %s: %v, want %v", line.what, got, line.want)
		}
	}
}
