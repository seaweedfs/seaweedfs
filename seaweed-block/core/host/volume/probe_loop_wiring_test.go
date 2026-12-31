package volume

import (
	"context"
	"net"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// G5-5C #5 wiring tests for ProductionProbeFn: verify the production
// probeFn closure forwards adapter.ProbeResult into the
// VolumeReplicaAdapter and translates transport outcome into the
// (nil err / non-nil err) signal the probe loop needs for backoff.
//
// We don't stand up a real ReplicaListener — the focus here is on
// the wiring's contract, not on transport behavior. peer.Executor()
// returns whatever was injected at NewReplicaPeer; we stub that with
// a fake executor that records dispatch and returns canned results.

// fakeExecutorAdapter reuses the package-internal noopExecutor as
// the adapter.CommandExecutor seam for these tests — it satisfies
// the full interface without us re-implementing it.
func fakeExecutorAdapter() adapter.CommandExecutor {
	return newNoopExecutor()
}

// staticRouter returns a closure that returns the supplied adapter
// regardless of replicaID. Test seam.
func staticRouter(a *adapter.VolumeReplicaAdapter) AdapterRouter {
	return func(_ string) *adapter.VolumeReplicaAdapter { return a }
}

// keyedRouter returns a closure backed by a map keyed by replicaID.
// Test seam.
func keyedRouter(m map[string]*adapter.VolumeReplicaAdapter) AdapterRouter {
	return func(id string) *adapter.VolumeReplicaAdapter { return m[id] }
}

// TestProductionProbeFn_NilRouter_ReturnsErrAndDoesNotPanic verifies
// the fail-closed path when the wiring is misconfigured. probeFn
// must not panic on a nil router; it returns an error so the loop's
// backoff advances and the misconfiguration is loud in logs.
func TestProductionProbeFn_NilRouter_ReturnsErrAndDoesNotPanic(t *testing.T) {
	fn := ProductionProbeFn(nil)
	peer := newPeerForWiringTest(t, "r1", "127.0.0.1:9001", "127.0.0.1:9001", 1, 1)
	err := fn(context.Background(), peer)
	if err == nil {
		t.Fatal("nil router should produce a non-nil err return")
	}
}

// TestProductionProbeFn_RouterReturnsNil_ReturnsErr verifies that a
// router returning nil for a peer (e.g., registry not synced yet)
// produces a non-nil err so backoff advances and the log is loud.
// G5-5C Batch #7: this is the new fail-closed path under the router
// signature.
func TestProductionProbeFn_RouterReturnsNil_ReturnsErr(t *testing.T) {
	router := func(_ string) *adapter.VolumeReplicaAdapter { return nil }
	fn := ProductionProbeFn(router)
	peer := newPeerForWiringTest(t, "r1", "127.0.0.1:9001", "127.0.0.1:9001", 1, 1)

	err := fn(context.Background(), peer)
	if err == nil {
		t.Fatal("router returning nil for peer should produce non-nil err")
	}
}

// TestProductionProbeFn_RouterPicksByReplicaID verifies that the
// router selects the right per-peer adapter based on the peer's
// ReplicaID. G5-5C Batch #7: pins the routing contract — without
// this, the per-peer-adapter wiring could regress to "always pick
// the same adapter" and engine.checkReplicaID would drop events.
func TestProductionProbeFn_RouterPicksByReplicaID(t *testing.T) {
	dead := closedLoopbackAddr(t)
	r1Adpt := adapter.NewVolumeReplicaAdapter(fakeExecutorAdapter())
	r1Adpt.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: dead, CtrlAddr: dead,
	})
	r2Adpt := adapter.NewVolumeReplicaAdapter(fakeExecutorAdapter())
	r2Adpt.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r2",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: dead, CtrlAddr: dead,
	})

	router := keyedRouter(map[string]*adapter.VolumeReplicaAdapter{
		"r1": r1Adpt,
		"r2": r2Adpt,
	})
	fn := ProductionProbeFn(router)

	// Probe transport will fail for both (closed listener) — that's
	// fine; we're verifying routing happened, not transport success.
	peer1 := newPeerForWiringTest(t, "r1", dead, dead, 1, 1)
	peer2 := newPeerForWiringTest(t, "r2", dead, dead, 1, 1)

	if err := fn(context.Background(), peer1); err == nil {
		t.Fatal("expected probe transport failure")
	}
	if err := fn(context.Background(), peer2); err == nil {
		t.Fatal("expected probe transport failure")
	}

	// Both adapters should have received their respective failure
	// facts (NormalizeProbe → ProbeFailed event) — proven by the
	// adapter's CommandLog containing batch:ProbeFailed entries.
	r1Log := r1Adpt.CommandLog()
	r2Log := r2Adpt.CommandLog()
	if len(r1Log) == 0 {
		t.Errorf("r1 adapter: expected commands logged after probe, got none")
	}
	if len(r2Log) == 0 {
		t.Errorf("r2 adapter: expected commands logged after probe, got none")
	}
}

// closedLoopbackAddr returns a loopback address whose listener has been
// closed, so nothing accepts on it for the rest of the test.
func closedLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// newPeerForWiringTest builds a real *ReplicaPeer with valid lineage
// pointing at the given (data, ctrl) addresses. The probeFn will dial
// those addresses; tests that don't want real wire activity should
// use addresses that immediately fail (e.g. ":1" or unreachable).
func newPeerForWiringTest(t *testing.T, id, dataAddr, ctrlAddr string, epoch, ev uint64) *replication.ReplicaPeer {
	t.Helper()
	target := replication.ReplicaTarget{
		ReplicaID:       id,
		DataAddr:        dataAddr,
		ControlAddr:     ctrlAddr,
		Epoch:           epoch,
		EndpointVersion: ev,
	}
	// Probe needs a non-nil primaryStore for Boundaries(); use a
	// minimal in-memory store. We never write through it in these
	// wiring tests.
	primary := storage.NewBlockStore(8, 4096)
	exec := transport.NewBlockExecutor(primary, dataAddr)
	t.Cleanup(exec.Stop)
	peer, err := replication.NewReplicaPeer(target, exec)
	if err != nil {
		t.Fatalf("NewReplicaPeer: %v", err)
	}
	return peer
}

// TestProductionProbeFn_TransportFailure_ReturnsErr verifies architect
// Batch #5 self-check #3: a wire-level probe failure (peer
// unreachable) translates to a non-nil err so the probe loop's
// ResultFn (DefaultProbeResultFn) calls OnProbeAttempt(false) and
// advances per-peer backoff.
//
// Mechanism: dial to an unreachable port returns a failed
// adapter.ProbeResult (Success=false). ProductionProbeFn forwards
// the failure to OnProbeResult AND returns a non-nil err.
func TestProductionProbeFn_TransportFailure_ReturnsErr(t *testing.T) {
	adpt := adapter.NewVolumeReplicaAdapter(fakeExecutorAdapter())
	// Prime the adapter with an assignment so OnProbeResult has a
	// known peer to associate with.
	dead := closedLoopbackAddr(t)
	adpt.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: dead, CtrlAddr: dead,
	})
	fn := ProductionProbeFn(staticRouter(adpt))

	// Use an address whose listener this test opened and closed, rather
	// than a well-known port that the host may filter or forward. The
	// probe dial is bounded, so it fails either at once (refused) or at
	// the dial timeout; it can never succeed.
	peer := newPeerForWiringTest(t, "r1", dead, dead, 1, 1)

	err := fn(context.Background(), peer)
	if err == nil {
		t.Fatal("transport failure should produce a non-nil err return (backoff advance)")
	}
}

// TestProductionProbeFn_ContextCancelled_ReturnsErr verifies the
// guard: an already-cancelled context short-circuits before any
// wire dispatch, returning ctx.Err.
func TestProductionProbeFn_ContextCancelled_ReturnsErr(t *testing.T) {
	adpt := adapter.NewVolumeReplicaAdapter(fakeExecutorAdapter())
	fn := ProductionProbeFn(staticRouter(adpt))
	peer := newPeerForWiringTest(t, "r1", "127.0.0.1:1", "127.0.0.1:1", 1, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := fn(ctx, peer)
	if err == nil {
		t.Fatal("cancelled context should produce a non-nil err")
	}
}

// divergedPeer is a peer whose history a barrier found to be another one. Both
// logs end at the same LSN, so only the peer's state says it needs a rebuild.
func divergedPeer(t *testing.T) *replication.ReplicaPeer {
	t.Helper()
	primary, replica := storage.NewBlockStore(8, 4096), storage.NewBlockStore(8, 4096)
	for _, s := range []*storage.BlockStore{primary, replica} {
		if _, err := s.Write(0, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	addr := closedLoopbackAddr(t)
	listener, err := transport.NewReplicaListener(addr, replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	t.Cleanup(listener.Stop)
	exec := transport.NewBlockExecutor(primary, addr)
	t.Cleanup(exec.Stop)
	peer, err := replication.NewReplicaPeer(replication.ReplicaTarget{ReplicaID: "r1", DataAddr: addr, ControlAddr: addr, Epoch: 1, EndpointVersion: 1}, exec)
	if err != nil {
		t.Fatal(err)
	}
	peer.Invalidate("the test: another history")
	peer.SetState(replication.ReplicaNeedsRebuild)
	return peer
}

// A barrier found that the peer's history is another one. Both logs end at the
// same LSN, so only the peer's state says that it needs a rebuild: the probe
// has to pass that on, and the engine starts one.
func TestProductionProbeFn_PassesOnThatThePeerDiverged(t *testing.T) {
	peer := divergedPeer(t)
	addr := peer.Target().DataAddr
	adpt := adapter.NewVolumeReplicaAdapter(fakeExecutorAdapter())
	adpt.OnAssignment(adapter.AssignmentInfo{VolumeID: "vol1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: addr, CtrlAddr: addr})

	if err := ProductionProbeFn(staticRouter(adpt))(context.Background(), peer); err != nil {
		t.Fatal(err)
	}

	if log := adpt.CommandLog(); !slices.Contains(log, "StartRebuild") {
		t.Fatalf("commands %v; want a rebuild", log)
	}
}

// recordingRebuildExecutor is a peer's executor whose rebuilds the test runs.
// The probe that the assignment starts does not end before the test.
type recordingRebuildExecutor struct {
	*PeerCommandExecutor
	rebuilds []uint64
	done     chan struct{}
}

func (e *recordingRebuildExecutor) Probe(string, string, string, uint64, uint64, uint64) adapter.ProbeResult {
	<-e.done
	return adapter.ProbeResult{}
}

func (e *recordingRebuildExecutor) StartRebuild(_ string, sessionID, _, _, _ uint64) error {
	e.rebuilds = append(e.rebuilds, sessionID)
	return nil
}

func (e *recordingRebuildExecutor) RebuildRefusal() string { return "" }
func (e *recordingRebuildExecutor) PublishHealthy(string)  {}

// The probe of the assignment and one of the loop both read that the peer has
// diverged. The answer that arrives after the rebuild must not start another
// one, which a store that still holds the base of the first refuses for good.
func TestALateProbeOfADivergedPeerStartsNoSecondRebuild(t *testing.T) {
	peer := divergedPeer(t)
	target := peer.Target()
	exec := &recordingRebuildExecutor{PeerCommandExecutor: NewPeerCommandExecutor(peer), done: make(chan struct{})}
	t.Cleanup(func() { close(exec.done) })
	adpt := adapter.NewVolumeReplicaAdapter(exec)
	adpt.OnAssignment(adapter.AssignmentInfo{VolumeID: "vol1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: target.DataAddr, CtrlAddr: target.ControlAddr})
	probe := func() adapter.ProbeResult {
		r := exec.PeerCommandExecutor.Probe("r1", target.DataAddr, target.ControlAddr, replication.MintProbeSessionID(), 1, 1)
		if !r.Success || !r.Diverged {
			t.Fatalf("probe %+v; want a success that reports the peer diverged", r)
		}
		return r
	}
	late, first := probe(), probe()

	adpt.OnProbeResult(first)
	if len(exec.rebuilds) != 1 {
		t.Fatalf("%d rebuilds after the first answer; want 1", len(exec.rebuilds))
	}
	adpt.OnSessionStart(adapter.SessionStartResult{ReplicaID: "r1", SessionID: exec.rebuilds[0]})
	adpt.OnSessionClose(adapter.SessionCloseResult{ReplicaID: "r1", SessionID: exec.rebuilds[0], Success: true, AchievedLSN: first.PrimaryHeadLSN})

	adpt.OnProbeResult(late)
	if len(exec.rebuilds) != 1 {
		t.Fatalf("the late answer started a rebuild: %v", exec.rebuilds)
	}

	adpt.OnProbeResult(probe())
	if len(exec.rebuilds) != 2 {
		t.Fatalf("%d rebuilds; a peer that is diverged after its rebuild needs another", len(exec.rebuilds))
	}
}
