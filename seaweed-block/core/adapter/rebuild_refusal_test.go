package adapter

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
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
	logs := captureLog(t)
	a := NewVolumeReplicaAdapter(exec)
	a.OnAssignment(AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
		DataAddr: "data", CtrlAddr: "ctrl"})
	for i := 0; i < 8; i++ {
		a.OnProbeResult(behind)
		requireRefusedView(t, a, exec)
	}
	waitForProbes(t, exec, 1)
	if got := logs.count("refused: " + reason); got != 1 {
		t.Fatalf("refusal logged %d times for one need, want 1", got)
	}

	if got := countStarts(exec.mockExecutor, "StartRebuild"); got != 0 {
		t.Fatalf("a refused rebuild reached the executor %d times; commands=%v", got, exec.getCommands())
	}
	if sid := preparedSessionID(a); sid != 0 {
		t.Fatalf("a refused rebuild prepared session %d; log=%v", sid, a.CommandLog())
	}
	waitPublished(t, exec, reason, 1)
	if got := exec.degradedWith(reason); got != 1 {
		t.Fatalf("refusal published %d times for one need, want 1", got)
	}
	if need, ok := refusedNeed(a, "r1"); !ok || need.epoch != 1 || need.endpointVersion != 1 {
		t.Fatalf("refusal record = %+v (present %v), want epoch 1 EV 1", need, ok)
	}

	// A new epoch is a new need: recorded once more, still no session.
	behind.TransportEpoch = 2
	exec.probeResults["r1"] = behind
	a.OnAssignment(AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 2, EndpointVersion: 1,
		DataAddr: "data", CtrlAddr: "ctrl"})
	for i := 0; i < 8; i++ {
		a.OnProbeResult(behind)
		requireRefusedView(t, a, exec)
	}
	if got := countStarts(exec.mockExecutor, "StartRebuild"); got != 0 {
		t.Fatalf("a refused rebuild reached the executor %d times after the new epoch", got)
	}
	if got := logs.count("refused: " + reason); got != 2 {
		t.Fatalf("refusal logged %d times across two needs, want 2", got)
	}
	if n := len(a.rebuildRefused); n != 1 {
		t.Fatalf("refusal latch holds %d entries for one replica, want 1", n)
	}
	if sid := preparedSessionID(a); sid != 0 {
		t.Fatalf("a refused rebuild prepared session %d after the new epoch", sid)
	}
	waitPublished(t, exec, reason, 2)
	if got := exec.degradedWith(reason); got != 2 {
		t.Fatalf("refusal published %d times across two needs, want 2", got)
	}
}

// waitPublished waits for n refusal publications: a probe callback records the
// refusal under the adapter lock and publishes it after releasing the lock.
func waitPublished(t *testing.T, exec *refusingExecutor, reason string, n int) {
	t.Helper()
	waitFor(t, func() bool { return exec.degradedWith(reason) >= n }, "refusal publication")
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

// requireRefusedView: while its rebuild is refused, the replica is degraded,
// never recovering (no session) and never published healthy.
func requireRefusedView(t *testing.T, a *VolumeReplicaAdapter, exec *refusingExecutor) {
	t.Helper()
	if mode := a.Projection().Mode; mode != engine.ModeDegraded {
		t.Fatalf("refused replica projected %q, want degraded; trace=%v", mode, a.Trace())
	}
	for _, c := range exec.getCommands() {
		if c == "PublishHealthy" {
			t.Fatalf("refused replica was published healthy; commands=%v", exec.getCommands())
		}
	}
}

// The latch ends with the need: a removed peer, re-added under the same
// identity and still behind, is refused (and recorded) once more.
func TestAdapter_RebuildRefusalClearedOnRemoval(t *testing.T) {
	const reason = "legacy_rebuild_refused"
	exec := &refusingExecutor{mockExecutor: newMockExecutor(), reason: reason}
	behind := ProbeResult{ReplicaID: "r1", Success: true, EndpointVersion: 1, TransportEpoch: 1,
		ReplicaFlushedLSN: 4, PrimaryTailLSN: 5, PrimaryHeadLSN: 30}
	exec.probeResults["r1"] = behind
	a := NewVolumeReplicaAdapter(exec)
	assign := AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "data", CtrlAddr: "ctrl"}
	a.OnAssignment(assign)
	a.OnProbeResult(behind)
	waitPublished(t, exec, reason, 1)
	if got := exec.degradedWith(reason); got != 1 {
		t.Fatalf("first need: refusal published %d times, want 1", got)
	}
	a.OnRemoval("r1", "test")
	if need, ok := refusedNeed(a, "r1"); ok {
		t.Fatalf("refusal record %+v kept after removal", need)
	}
	a.OnAssignment(assign)
	a.OnProbeResult(behind)
	waitPublished(t, exec, reason, 2)
	if got := exec.degradedWith(reason); got != 2 {
		t.Fatalf("need after re-add: refusal published %d times in all, want 2", got)
	}
}

// The latch ends with the need: a replica that reaches in sync (published
// healthy) and later falls behind again under the same identity is a second
// need, refused and recorded once more.
func TestAdapter_RebuildRefusalClearedInSync(t *testing.T) {
	const reason = "legacy_rebuild_refused"
	exec := &refusingExecutor{mockExecutor: newMockExecutor(), reason: reason}
	behind := ProbeResult{ReplicaID: "r1", Success: true, EndpointVersion: 1, TransportEpoch: 1,
		ReplicaFlushedLSN: 4, PrimaryTailLSN: 5, PrimaryHeadLSN: 30}
	exec.probeResults["r1"] = behind
	a := NewVolumeReplicaAdapter(exec)
	a.OnAssignment(AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "data", CtrlAddr: "ctrl"})
	a.OnProbeResult(behind)
	waitPublished(t, exec, reason, 1)
	if got := exec.degradedWith(reason); got != 1 {
		t.Fatalf("first need: refusal published %d times, want 1", got)
	}
	// The replica is in sync (say, re-created empty by an operator and caught
	// up through another path): the probe finds it at the primary's head.
	inSync := behind
	inSync.ReplicaFlushedLSN, inSync.PrimaryHeadLSN = 30, 30
	exec.mockExecutor.mu.Lock()
	exec.probeResults["r1"] = inSync
	exec.mockExecutor.mu.Unlock()
	a.OnProbeResult(inSync)
	waitFor(t, func() bool { return a.Projection().Mode == engine.ModeHealthy }, "replica in sync")
	if need, ok := refusedNeed(a, "r1"); ok {
		t.Fatalf("refusal record %+v kept in sync", need)
	}
	exec.mockExecutor.mu.Lock()
	exec.probeResults["r1"] = behind
	exec.mockExecutor.mu.Unlock()
	behind.PrimaryTailLSN, behind.PrimaryHeadLSN = 40, 60
	a.OnProbeResult(behind)
	waitPublished(t, exec, reason, 2)
	if got := exec.degradedWith(reason); got != 2 {
		t.Fatalf("second need: refusal published %d times in all, want 2", got)
	}
}

func waitFor(t *testing.T, ok func() bool, what string) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, sub) {
			n++
		}
	}
	return n
}

// captureLog sends the standard logger to a buffer for this test.
func captureLog(t *testing.T) *logLines {
	t.Helper()
	l := &logLines{}
	prev := log.Writer()
	log.SetOutput(l)
	t.Cleanup(func() { log.SetOutput(prev) })
	return l
}

// refusedNeed is the adapter's refusal record for replicaID.
func refusedNeed(a *VolumeReplicaAdapter, replicaID string) (fenceKey, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	need, ok := a.rebuildRefused[replicaID]
	return need, ok
}

// The recovery command whose content is not a WAL delta is a rebuild by
// another name: on an executor that refuses rebuilds it prepares no session
// and records the refusal once per need, like StartRebuild. A WAL-delta
// recovery on the same executor is a catch-up and still prepares one.
func TestAdapter_RebuildRefusalAtTheFullExtentRecovery(t *testing.T) {
	const reason = "legacy_rebuild_refused"
	exec := &refusingExecutor{mockExecutor: newMockExecutor(), reason: reason}
	exec.autoStart = false
	exec.autoClose = false
	logs := captureLog(t)
	a := NewVolumeReplicaAdapter(exec)
	full := engine.StartRecovery{ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
		FrontierHint: 30, ContentKind: engine.RecoveryContentFullExtent}
	var published int
	for i := 0; i < 3; i++ {
		events, queued := a.prepareQueuedCommands([]engine.Command{full})
		if len(events) != 0 {
			t.Fatalf("refused full-extent recovery %d prepared %v", i, events)
		}
		for _, q := range queued {
			if d, ok := q.cmd.(engine.PublishDegraded); !ok || d.Reason != reason || q.sessionID != 0 {
				t.Fatalf("refused full-extent recovery %d queued %+v", i, q)
			}
			published++
		}
	}
	if published != 1 {
		t.Fatalf("refusal queued %d degraded publications for one need, want 1", published)
	}
	if got := logs.count("refused: " + reason); got != 1 {
		t.Fatalf("refusal logged %d times for one need, want 1", got)
	}
	if need, ok := refusedNeed(a, "r1"); !ok || need.epoch != 1 || need.endpointVersion != 1 {
		t.Fatalf("refusal record = %+v (present %v), want epoch 1 EV 1", need, ok)
	}
	delta := full
	delta.ContentKind = engine.RecoveryContentWALDelta
	events, queued := a.prepareQueuedCommands([]engine.Command{delta})
	if len(events) != 1 || len(queued) != 1 || queued[0].sessionID == 0 {
		t.Fatalf("WAL-delta recovery on a refusing executor: events=%v queued=%+v, want one prepared session", events, queued)
	}
}
