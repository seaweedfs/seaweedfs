package authority

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
)

// A restarted primary process (a new incarnation at the same addresses)
// is re-issued its line at a new endpoint version: every session the new
// process opens then outranks the dead process's on each replica. The same
// process again changes nothing.
func TestPublisher_RestartedPrimaryGetsANewEndpointVersion(t *testing.T) {
	pub := NewPublisher(NewStaticDirective(nil))
	bind := AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind, Incarnation: "p1"}
	if err := pub.apply(bind); err != nil {
		t.Fatal(err)
	}
	if got, _ := pub.LastPublished("v1", "r1"); got.Incarnation != "p1" || got.EndpointVersion != 1 {
		t.Fatalf("bind: %+v; want incarnation p1 at EV 1", got)
	}
	refresh := AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d", CtrlAddr: "c", Intent: IntentRefreshEndpoint}
	for _, c := range []struct {
		incarnation string
		ev          uint64
		line        string
		why         string
	}{
		{"p1", 1, "p1", "the same process at the same addresses"},
		{"", 1, "p1", "a refresh that names no process"},
		{"p2", 2, "p2", "a restarted process at the same addresses"},
		{"p2", 2, "p2", "the restarted process again"},
	} {
		refresh.Incarnation = c.incarnation
		if err := pub.apply(refresh); err != nil {
			t.Fatal(err)
		}
		got, _ := pub.LastPublished("v1", "r1")
		if got.Epoch != 1 || got.EndpointVersion != c.ev || got.Incarnation != c.line {
			t.Fatalf("%s: %+v; want epoch 1, EV %d, issued for %s", c.why, got, c.ev, c.line)
		}
	}
}

// The line remembers the process it was issued for across a master restart
// (the durable record), so a restarted master neither re-issues the line of
// a primary that did not restart nor misses one that restarted while the
// master was down.
func TestDurableAuthority_ReloadKeepsTheLinesIncarnation(t *testing.T) {
	dir := t.TempDir()
	storeA, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	pubA := NewPublisher(NewStaticDirective(nil), WithStore(storeA))
	if err := pubA.apply(AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind, Incarnation: "p1"}); err != nil {
		t.Fatal(err)
	}
	_ = storeA.Close()
	storeB, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer storeB.Close()
	pubB := NewPublisher(NewStaticDirective(nil), WithStore(storeB))
	line, ok := pubB.VolumeAuthorityLine("v1")
	if !ok || line.Incarnation != "p1" || line.EndpointVersion != 1 {
		t.Fatalf("reloaded line %+v; want incarnation p1 at EV 1", line)
	}
	same := AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d", CtrlAddr: "c", Intent: IntentRefreshEndpoint, Incarnation: "p1"}
	if err := pubB.apply(same); err != nil {
		t.Fatal(err)
	}
	if got, _ := pubB.LastPublished("v1", "r1"); got.EndpointVersion != 1 {
		t.Fatalf("after a master restart the same process was re-issued: EV %d", got.EndpointVersion)
	}
	restarted := same
	restarted.Incarnation = "p2" // the primary restarted while the master was down
	if err := pubB.apply(restarted); err != nil {
		t.Fatal(err)
	}
	if got, _ := pubB.LastPublished("v1", "r1"); got.EndpointVersion != 2 || got.Incarnation != "p2" {
		t.Fatalf("a primary restarted during the master's downtime: %+v; want EV 2 for p2", got)
	}
}

// The controller asks to re-issue the current primary's line when the
// process reporting it is not the one the line was issued for, ready or
// inside its boot grace; the running process asks nothing.
func TestTopologyController_RestartedPrimaryAtTheSameAddressIsReissued(t *testing.T) {
	for _, ready := range []bool{true, false} {
		g := newBootGraceRig(t)
		g.reissued = false
		g.steadyPrimary() // r1-a, the line's process: no ask
		g.submit(r1Slot("r1-b", "d1-old", "c1-old", ready))
		ask := nextAskOrFail(t, g.ctrl)
		if ask.Intent != IntentRefreshEndpoint || ask.ReplicaID != "r1" || ask.Incarnation != "r1-b" || ask.DataAddr != "d1-old" {
			t.Fatalf("restarted primary (ready=%v) at the same address: %+v; want a refresh of r1 for r1-b", ready, ask)
		}
	}
}

func TestPrimaryRestarted(t *testing.T) {
	for _, c := range []struct {
		line, report string
		want         bool
	}{
		{"a", "b", true},
		{"a", "a", false},
		{"", "b", false}, // the line was issued for no known process
		{"a", "", false}, // the report names none
		{"", "", false},
	} {
		if got := PrimaryRestarted(ReplicaCandidate{Incarnation: c.report}, AuthorityBasis{Incarnation: c.line}); got != c.want {
			t.Errorf("a line for %q, reported by %q: restarted %t, want %t", c.line, c.report, got, c.want)
		}
	}
}

// A snapshot that did not pass the promotion gate drops nothing that was asked
// for on the gate's last one: the refresh of a volume that is being created or
// whose epoch table is invalid, or a failover. One that the gate marked does.
func TestTopologyController_ASnapshotLeftToTheGateKeepsWhatWasAsked(t *testing.T) {
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d1", CtrlAddr: "c1", Incarnation: "r1-a"}
	for _, c := range []struct {
		name string
		edit func(r1, r2 *ReplicaCandidate) // for the gate's snapshot
		want AskIntent
	}{
		{"a refresh", func(r1, r2 *ReplicaCandidate) {}, IntentRefreshEndpoint},
		{"a failover", func(r1, r2 *ReplicaCandidate) { r1.ReadyForPrimary, r2.ReadyForPrimary = false, true }, IntentReassign},
	} {
		for _, kept := range []bool{true, false} {
			reader := newFakeBasisReader()
			reader.Set("v1", "r1", line)
			ctrl := NewTopologyController(TopologyControllerConfig{}, reader)
			submit := func(edit func(r1, r2 *ReplicaCandidate)) {
				r1, r2, r3 := candidate("r1", "s1", "d1", "c1", 10), candidate("r2", "s2", "d2", "c2", 20), candidate("r3", "s3", "d3", "c3", 30)
				r1.Incarnation, r2.ReadyForPrimary, r3.ReadyForPrimary = "r1-b", false, false
				edit(&r1, &r2)
				if err := ctrl.SubmitClusterSnapshot(ClusterSnapshot{
					CollectedRevision: 2,
					Servers:           []ServerObservation{{ServerID: "s1", Reachable: true, Eligible: true}, {ServerID: "s2", Reachable: true, Eligible: true}, {ServerID: "s3", Reachable: true, Eligible: true}},
					Volumes:           []VolumeTopologySnapshot{clusterVolume("v1", line, r1, r2, r3)},
				}); err != nil {
					t.Fatal(err)
				}
			}
			submit(c.edit)
			submit(func(r1, _ *ReplicaCandidate) { r1.LeftToGate, r1.ReissuedByGate = kept, !kept })
			if got := ctrl.LastOutcome("v1"); got != "no ask: "+leftToGate {
				t.Fatalf("%s, kept %t: outcome %q", c.name, kept, got)
			}
			if !kept {
				expectNoNext(t, ctrl)
			} else if ask := nextAskOrFail(t, ctrl); ask.Intent != c.want {
				t.Fatalf("%s: the ask kept is %+v, want intent %v", c.name, ask, c.want)
			}
		}
	}
}

// The promotion gate continues a restarted primary itself, at the next epoch.
// For one that it has marked the controller asks nothing, whatever it would ask
// for the same snapshot without the mark.
func TestTopologyController_APrimaryLeftToTheGateIsNotReissued(t *testing.T) {
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d1", CtrlAddr: "c1", Incarnation: "r1-a"}
	for _, c := range []struct {
		name string
		edit func(r1, r2 *ReplicaCandidate)
		want AskIntent // without the mark
	}{
		{"it is ready", func(r1, r2 *ReplicaCandidate) {}, IntentRefreshEndpoint},
		{"it is ready at other addresses", func(r1, r2 *ReplicaCandidate) { r1.DataAddr, r1.CtrlAddr = "d1-new", "c1-new" }, IntentRefreshEndpoint},
		{"it is not ready", func(r1, r2 *ReplicaCandidate) { r1.ReadyForPrimary = false }, IntentRefreshEndpoint},
		{"it is not ready and another replica is", func(r1, r2 *ReplicaCandidate) { r1.ReadyForPrimary, r2.ReadyForPrimary = false, true }, IntentReassign},
	} {
		for _, marked := range []bool{false, true} {
			reader := newFakeBasisReader()
			reader.Set("v1", "r1", line)
			ctrl := NewTopologyController(TopologyControllerConfig{}, reader)
			r1, r2, r3 := candidate("r1", "s1", "d1", "c1", 10), candidate("r2", "s2", "d2", "c2", 20), candidate("r3", "s3", "d3", "c3", 30)
			r1.Incarnation, r2.ReadyForPrimary, r3.ReadyForPrimary = "r1-b", false, false
			c.edit(&r1, &r2)
			r1.ReissuedByGate = marked
			if err := ctrl.SubmitClusterSnapshot(ClusterSnapshot{
				CollectedRevision: 2,
				Servers:           []ServerObservation{{ServerID: "s1", Reachable: true, Eligible: true}, {ServerID: "s2", Reachable: true, Eligible: true}, {ServerID: "s3", Reachable: true, Eligible: true}},
				Volumes:           []VolumeTopologySnapshot{clusterVolume("v1", line, r1, r2, r3)},
			}); err != nil {
				t.Fatal(err)
			}
			if !marked {
				if ask := nextAskOrFail(t, ctrl); ask.Intent != c.want {
					t.Fatalf("%s: without the mark the ask is %+v, want intent %v", c.name, ask, c.want)
				}
				continue
			}
			expectNoNext(t, ctrl)
			if got := ctrl.LastOutcome("v1"); got != "no ask: the promotion gate continues the restarted primary at the next epoch" {
				t.Fatalf("%s: outcome %q", c.name, got)
			}
		}
	}
}

// Cell: a late report of the dead process, after the line was re-issued
// for the new one, re-issues nothing: exactly one new endpoint version.
func TestTopologyController_LateReportOfTheDeadProcessReissuesNothing(t *testing.T) {
	g := newBootGraceRig(t)
	g.reissued = false
	g.steadyPrimary()
	restartedAt := g.now
	g.submit(r1Slot("r1-b", "d1-old", "c1-old", true))
	if ask := nextAskOrFail(t, g.ctrl); ask.Incarnation != "r1-b" {
		t.Fatalf("restart: %+v", ask)
	}
	g.line.Incarnation, g.line.EndpointVersion = "r1-b", 2 // the publisher re-issued it
	g.reader.Set("v1", "r1", g.line)
	g.now = g.now.Add(time.Second)
	g.submit(r1Slot("r1-b", "d1-old", "c1-old", true))
	expectNoNext(t, g.ctrl)
	late := r1Slot("r1-a", "d1-old", "c1-old", true)
	late.ObservedAt = restartedAt.Add(-time.Millisecond) // sent before the restart, delivered after
	g.now = g.now.Add(time.Second)
	g.submit(late)
	expectNoNext(t, g.ctrl)
}

// Cell: a failover records the incarnation the decision saw for its
// target. A target that restarts between the decision and its first report
// as primary is re-issued once (a new endpoint version), never promoted
// again.
func TestTopologyController_TargetRestartedAfterThePromotionIsReissuedNotPromotedAgain(t *testing.T) {
	g := newBootGraceRig(t)
	g.steadyPrimary()
	g.now = g.now.Add(testBootGrace + time.Second)
	dead := r1Slot("r1-a", "d1-old", "c1-old", false)
	dead.Reachable, dead.ReadyForPrimary = false, false
	g.submit(dead)
	ask := nextAskOrFail(t, g.ctrl)
	if ask.Intent != IntentReassign || ask.ReplicaID != "r2" || ask.Incarnation != "r2-a" {
		t.Fatalf("failover: %+v; want a reassign to r2 recording r2-a", ask)
	}
	// Published: r2 holds the line, issued for r2-a. r2 restarts as r2-b
	// before it reports as primary.
	line := AuthorityBasis{Assigned: true, ReplicaID: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "d2", CtrlAddr: "c2", Incarnation: "r2-a"}
	reader := newFakeBasisReader()
	reader.Set("v1", "r2", line)
	ctrl := NewTopologyController(TopologyControllerConfig{PrimaryBootGrace: testBootGrace}, reader)
	r2 := candidate("r2", "s2", "d2", "c2", 20)
	r2.Incarnation, r2.ObservedAt = "r2-b", g.now
	r3 := candidate("r3", "s3", "d3", "c3", 10)
	r3.Incarnation, r3.ObservedAt = "r3-a", g.now
	snap := ClusterSnapshot{CollectedRevision: 1,
		Servers: []ServerObservation{{ServerID: "s1", Reachable: false}, {ServerID: "s2", Reachable: true, Eligible: true}, {ServerID: "s3", Reachable: true, Eligible: true}},
		Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, dead, r2, r3)}}
	if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	ask = nextAskOrFail(t, ctrl)
	if ask.Intent != IntentRefreshEndpoint || ask.ReplicaID != "r2" || ask.Incarnation != "r2-b" {
		t.Fatalf("the promoted target restarted: %+v; want a refresh of r2 for r2-b, not another promotion", ask)
	}
}

// Cell (LOCAL mode): re-issuing a workspace volume's line for a restarted
// primary moves only its endpoint version. The workspace record (moves,
// lease, revocation) is the one the line already had, and the holder keeps
// renewing at its epoch: neither the lease nor the layout's HEAD and claim
// (which name the epoch, never the endpoint version) are touched.
func TestWorkspaceRestartReissueTouchesOnlyTheEndpointVersion(t *testing.T) {
	ctx := context.Background()
	disk, _ := newTempStore(t)
	now := time.Unix(1000, 0)
	p := NewPublisher(nil, WithStore(disk), WithWorkspaceLeaseConfig(time.Second, func() time.Time { return now }))
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind, Incarnation: "p1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RenewWorkspaceLease(ctx, "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	before := cloneWorkspace(p.workspace["v"])
	p.mu.Unlock()
	if before == nil {
		t.Fatal("fixture: the volume is not enrolled")
	}
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentRefreshEndpoint, Incarnation: "p2"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := p.LastPublished("v", "r"); got.Epoch != 1 || got.EndpointVersion != 2 || got.Incarnation != "p2" {
		t.Fatalf("re-issued workspace line %+v; want epoch 1, EV 2, p2", got)
	}
	p.mu.Lock()
	after := cloneWorkspace(p.workspace["v"])
	p.mu.Unlock()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("the re-issue changed the workspace record:\nbefore %+v\nafter  %+v", before, after)
	}
	if _, err := p.RenewWorkspaceLease(ctx, "v", "r", 1); err != nil {
		t.Fatalf("the holder no longer renews at its epoch: %v", err)
	}
}

// An ask built outside the controller names no process (the heal after a
// failed fencing round, a planned or workspace move, an operator's
// request). The publisher issues its line for the process the target
// reports now, so that process's first report as primary re-issues
// nothing: one endpoint version, not a second right after the promotion.
func TestPublisher_AskWithoutAProcessIsIssuedForTheReportedOne(t *testing.T) {
	pub := NewPublisher(NewStaticDirective(nil))
	reported := map[string]string{"r1": "p1", "r2": "q7"}
	pub.SetIncarnationSource(func(volumeID, replicaID, dataAddr, ctrlAddr string) string { return reported[replicaID] })
	if err := pub.apply(AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d1", CtrlAddr: "c1", Intent: IntentBind}); err != nil {
		t.Fatal(err)
	}
	if got, _ := pub.LastPublished("v1", "r1"); got.Incarnation != "p1" {
		t.Fatalf("bind without a process: issued for %q; want the reported p1", got.Incarnation)
	}
	heal := AssignmentAsk{VolumeID: "v1", ReplicaID: "r2", DataAddr: "d2", CtrlAddr: "c2", Intent: IntentReassign,
		Evidence: adapter.PrimaryEvidence{Kind: adapter.PrimaryKindForced}}
	if err := pub.apply(heal); err != nil {
		t.Fatal(err)
	}
	line, _ := pub.LastPublished("v1", "r2")
	if line.Incarnation != "q7" {
		t.Fatalf("reassign without a process: issued for %q; want the reported q7", line.Incarnation)
	}
	// q7's first report: the controller's refresh names q7, the line's own
	// process, and the publisher re-issues nothing.
	if err := pub.apply(AssignmentAsk{VolumeID: "v1", ReplicaID: "r2", DataAddr: "d2", CtrlAddr: "c2", Intent: IntentRefreshEndpoint, Incarnation: "q7"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := pub.LastPublished("v1", "r2"); got.EndpointVersion != line.EndpointVersion {
		t.Fatalf("the promoted process's first report re-issued its line: EV %d -> %d", line.EndpointVersion, got.EndpointVersion)
	}
}

// Held publication: a refresh for one process is queued and not yet
// published when a newer report names another process at the same
// address. The queued ask is replaced, so the line is issued for the
// process that reports now, not for one that cannot adopt it.
func TestTopologyController_QueuedRefreshIsReplacedForANewerProcess(t *testing.T) {
	g := newBootGraceRig(t)
	g.reissued = false
	g.steadyPrimary()
	g.submit(r1Slot("r1-a", "d1-new", "c1-new", true)) // r1-a moved: refresh queued, not consumed
	g.now = g.now.Add(time.Second)
	g.submit(r1Slot("r1-b", "d1-new", "c1-new", true)) // restarted before the refresh was published
	ask := nextAskOrFail(t, g.ctrl)
	if ask.Intent != IntentRefreshEndpoint || ask.Incarnation != "r1-b" || ask.DataAddr != "d1-new" {
		t.Fatalf("published ask %+v; want the refresh for r1-b at d1-new", ask)
	}
	expectNoNext(t, g.ctrl)
}

// The workspace writer keeps the line's process: after a lease grant is
// persisted through it, a reload still names the process the line was
// issued for, so the unchanged primary is not re-issued and a restarted
// one still is.
func TestWorkspaceLeaseWriteKeepsTheLinesIncarnationAcrossReload(t *testing.T) {
	ctx := context.Background()
	disk, dir := newTempStore(t)
	now := time.Unix(1000, 0)
	p := NewPublisher(nil, WithStore(disk), WithWorkspaceLeaseConfig(time.Second, func() time.Time { return now }))
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind, Incarnation: "p1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RenewWorkspaceLease(ctx, "v", "r", 1); err != nil { // a workspace write
		t.Fatal(err)
	}
	_ = disk.Close()
	again, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	q := NewPublisher(nil, WithStore(again), WithWorkspaceLeaseConfig(time.Second, func() time.Time { return now }))
	line, ok := q.VolumeAuthorityLine("v")
	if !ok || line.Incarnation != "p1" || line.EndpointVersion != 1 {
		t.Fatalf("reloaded after a workspace write: %+v; want issued for p1 at EV 1", line)
	}
	if err := q.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentRefreshEndpoint, Incarnation: "p1"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.LastPublished("v", "r"); got.EndpointVersion != 1 {
		t.Fatalf("the unchanged primary was re-issued after reload: EV %d", got.EndpointVersion)
	}
}

// A workspace move keeps the replica id across hosts, so the source and
// the target both report it, and the source's report may be the newer
// one. The process a line is issued for is the one at the line's
// endpoints: the target's, never the source holder's.
func TestObservationStore_SlotFactAtIsTheProcessAtThoseEndpoints(t *testing.T) {
	now := time.Date(2026, 11, 26, 4, 0, 0, 0, time.UTC)
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 30 * time.Second}, func() time.Time { return now })
	ingest := func(server, data, ctrl, incarnation string, at time.Time) {
		t.Helper()
		if err := s.Ingest(Observation{ServerID: server, ObservedAt: at,
			Slots: []SlotFact{{VolumeID: "v", ReplicaID: "r", DataAddr: data, CtrlAddr: ctrl, Incarnation: incarnation}}}); err != nil {
			t.Fatal(err)
		}
	}
	ingest("target-host", "t:1", "t:2", "target-proc", now.Add(-2*time.Second))
	ingest("source-host", "s:1", "s:2", "source-proc", now.Add(-time.Second)) // newer
	if f, ok := s.SlotFact("v", "r"); !ok || f.Incarnation != "source-proc" {
		t.Fatalf("fixture: the newest report is not the source's: %+v", f)
	}
	if f, ok := s.SlotFactAt("v", "r", "t:1", "t:2"); !ok || f.Incarnation != "target-proc" {
		t.Fatalf("at the target's endpoints: %+v %v; want target-proc", f, ok)
	}
	if _, ok := s.SlotFactAt("v", "r", "t:1", "other:2"); ok {
		t.Fatal("a report at other endpoints was taken for the target's")
	}
}

// A line that names no process (its target had no fresh report when it was
// minted) is re-issued once on the target's first report, for that
// process; then nothing more. The volume, configured as production is,
// adopts nothing on the unnamed line meanwhile (TestHost_ApplyFact_
// UnnamedLineIsNotAdoptedWhereLinesNameTheirProcess), so no session is
// opened on it.
func TestTopologyController_UnnamedLineIsReissuedOnceForTheReportingProcess(t *testing.T) {
	g := newBootGraceRig(t)
	g.reissued = false
	g.line.Incarnation = ""
	g.reader.Set("v1", "r1", g.line)
	g.submit(r1Slot("r1-a", "d1-old", "c1-old", true))
	ask := nextAskOrFail(t, g.ctrl)
	if ask.Intent != IntentRefreshEndpoint || ask.Incarnation != "r1-a" {
		t.Fatalf("first report on an unnamed line: %+v; want one refresh for r1-a", ask)
	}
	g.line.Incarnation, g.line.EndpointVersion = "r1-a", 2
	g.reader.Set("v1", "r1", g.line)
	g.now = g.now.Add(time.Second)
	g.submit(r1Slot("r1-a", "d1-old", "c1-old", true))
	expectNoNext(t, g.ctrl)
}
