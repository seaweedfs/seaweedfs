package adapter

import (
	"sync"
	"testing"
	"time"
)

// refusingExecutor is an executor that cannot rebuild a replica (a legacy
// single-lane transport) and says so through RebuildRefusal.
type refusingExecutor struct {
	*mockExecutor
	reason string

	mu       sync.Mutex
	degraded []string
}

func (r *refusingExecutor) RebuildRefusal() string { return r.reason }

func (r *refusingExecutor) PublishDegraded(replicaID string, reason string) {
	r.mu.Lock()
	r.degraded = append(r.degraded, reason)
	r.mu.Unlock()
	r.mockExecutor.PublishDegraded(replicaID, reason)
}

func (r *refusingExecutor) degradedWith(reason string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, d := range r.degraded {
		if d == reason {
			n++
		}
	}
	return n
}

// The engine asks for a rebuild again after every probe that still finds the
// replica behind the primary's WAL retention. An executor that refuses
// rebuilds must not turn that into one session and one failure per probe:
// one refusal is recorded per need (replica, epoch, endpoint version), no
// session is prepared and the executor's StartRebuild is never called.
func TestAdapter_RebuildRefusalOncePerNeed(t *testing.T) {
	const reason = "legacy_rebuild_refused"
	exec := &refusingExecutor{mockExecutor: newMockExecutor(), reason: reason}
	behind := ProbeResult{ReplicaID: "r1", Success: true, EndpointVersion: 1, TransportEpoch: 1,
		ReplicaFlushedLSN: 4, PrimaryTailLSN: 5, PrimaryHeadLSN: 30}
	exec.probeResults["r1"] = behind
	a := NewVolumeReplicaAdapter(exec)
	a.OnAssignment(AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
		DataAddr: "data", CtrlAddr: "ctrl"})
	for i := 0; i < 8; i++ {
		a.OnProbeResult(behind)
	}
	waitForProbes(t, exec, 1)

	if got := countStarts(exec.mockExecutor, "StartRebuild"); got != 0 {
		t.Fatalf("a refused rebuild reached the executor %d times; commands=%v", got, exec.getCommands())
	}
	if sid := preparedSessionID(a); sid != 0 {
		t.Fatalf("a refused rebuild prepared session %d; log=%v", sid, a.CommandLog())
	}
	if got := exec.degradedWith(reason); got != 1 {
		t.Fatalf("refusal published %d times for one need, want 1", got)
	}
	if got := a.RebuildRefusal("r1"); got != reason {
		t.Fatalf("RebuildRefusal(r1) = %q, want %q", got, reason)
	}

	// A new epoch is a new need: recorded once more, still no session.
	behind.TransportEpoch = 2
	exec.probeResults["r1"] = behind
	a.OnAssignment(AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 2, EndpointVersion: 1,
		DataAddr: "data", CtrlAddr: "ctrl"})
	for i := 0; i < 8; i++ {
		a.OnProbeResult(behind)
	}
	if got := countStarts(exec.mockExecutor, "StartRebuild"); got != 0 {
		t.Fatalf("a refused rebuild reached the executor %d times after the new epoch", got)
	}
	if sid := preparedSessionID(a); sid != 0 {
		t.Fatalf("a refused rebuild prepared session %d after the new epoch", sid)
	}
	if got := exec.degradedWith(reason); got != 2 {
		t.Fatalf("refusal published %d times across two needs, want 2", got)
	}
}

func waitForProbes(t *testing.T, exec *refusingExecutor, n int) {
	t.Helper()
	for i := 0; i < 200; i++ {
		exec.mockExecutor.mu.Lock()
		got := len(exec.mockExecutor.probeCalls)
		exec.mockExecutor.mu.Unlock()
		if got >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// preparedSessionID is the engine's session id: non-zero once the adapter
// has prepared any recovery session for the replica.
func preparedSessionID(a *VolumeReplicaAdapter) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.Session.SessionID
}
