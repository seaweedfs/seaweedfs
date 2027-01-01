package master

import (
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// notReadyYet is a new volume's primary before its first ready report.
var notReadyYet = rf3Slot{incarnation: "r1-b", reachable: true, eligible: true}

const creationEndGrace = 10 * time.Second

// graceClockAhead puts the clock of the primary's boot grace d ahead.
func graceClockAhead(h *Host, d time.Duration) {
	h.ctrl.SetNowForTest(func() time.Time { return time.Now().Add(d) })
}

// newVolumePastItsGrace is a volume whose stores are all attested and whose
// primary r1 now answers ready, while its newest report still says not ready
// and its boot grace ran out during the creation.
func newVolumePastItsGrace(t *testing.T) (*Host, *switchProbe) {
	t.Helper()
	h := newBootGraceMasterCreating(t, Config{ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: creationEndGrace}})
	supportedCreatingTick(t, h, notReadyYet) // the grace of this process starts
	graceClockAhead(h, creationEndGrace+time.Second)
	attestAllStores(t, h)
	p := probeOf(t, h)
	p.mu.Lock()
	p.empty, p.currentReady = true, true
	p.mu.Unlock()
	return h, p
}

func fenceCallsOf(p *switchProbe) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fenceCalls
}

// tickWithReportDuringTheProbe runs one product tick and ingests r1's report
// while its first probe is out.
func tickWithReportDuringTheProbe(t *testing.T, h *Host, p *switchProbe, r1 rf3Slot) {
	t.Helper()
	p.holdNext()
	done := make(chan error, 1)
	go func() {
		_, err := h.RunLifecycleProductTick()
		done <- err
	}()
	<-p.entered
	ingestRF3Incarnations(t, h, r1, silent, silent)
	close(p.release)
	if err := <-done; err != nil {
		t.Fatalf("product tick: %v", err)
	}
}

// The primary's not-ready report of the creation is no reason to replace it
// once it answered ready: creation's end starts its boot grace again. A
// primary that still reports not ready when that grace is over is replaced.
func TestTheEndOfCreationStartsThePrimarysGraceAgain(t *testing.T) {
	h, p := newVolumePastItsGrace(t)
	defer closeTestMaster(t, h)
	supportedCreatingTick(t, h, notReadyYet)
	if h.attest.awaitingFirstReady("vol-rf3") {
		t.Fatal("fixture: the ready answer did not end creation")
	}
	if n := fenceCallsOf(p); n != 0 {
		t.Fatalf("%d fencing rounds against a primary that just answered ready", n)
	}
	expectLineStaysR1(t, h, "the primary's next report has not arrived yet")

	graceClockAhead(h, 2*(creationEndGrace+time.Second))
	supportedCreatingTick(t, h, notReadyYet)
	if n := fenceCallsOf(p); n == 0 {
		t.Fatal("a primary that never reports ready was not replaced after its grace")
	}
	expectFailoverToR2(t, h, "still reporting not ready past the grace")
}

// Two callers can probe before either ends creation. The one that comes second
// does not start the grace again, however late its answer is.
func TestALateCallerDoesNotStartTheGraceAgain(t *testing.T) {
	h, p := newVolumePastItsGrace(t)
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyYet, readySlot("r2-a"), readySlot("r3-a"))
	p.holdNext()
	done := make(chan error, 1)
	go func() {
		_, err := h.RunLifecycleProductTick()
		done <- err
	}()
	<-p.entered // the tick saw a creating volume and waits for its answer
	line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3")
	if why := h.inCreationPhase("vol-rf3", line, nil); why != "" {
		t.Fatalf("fixture: the ready answer did not end creation: %s", why)
	}
	graceClockAhead(h, 2*(creationEndGrace+time.Second)) // past the grace this started
	close(p.release)
	if err := <-done; err != nil {
		t.Fatalf("product tick: %v", err)
	}
	if n := fenceCallsOf(p); n == 0 {
		t.Fatal("the late caller started the grace again: a primary that never reports ready was kept")
	}
}

// A report that arrives while the gate probes replaces the older one of the
// tick's snapshot: ready, the primary stays; ineligible, it is replaced.
func TestAReportDuringTheProbeSupersedesTheSnapshots(t *testing.T) {
	ineligible := notReadyYet
	ineligible.eligible = false
	t.Run("ready at the end of creation", func(t *testing.T) {
		h, p := newVolumePastItsGrace(t)
		defer closeTestMaster(t, h)
		ingestRF3Incarnations(t, h, notReadyYet, readySlot("r2-a"), readySlot("r3-a"))
		tickWithReportDuringTheProbe(t, h, p, readySlot("r1-b"))
		if n := fenceCallsOf(p); n != 0 {
			t.Fatalf("%d fencing rounds against a primary whose newest report is ready", n)
		}
		expectLineStaysR1(t, h, "the newest report is ready")
	})
	t.Run("ready on an established volume", func(t *testing.T) {
		h := newBootGraceMaster(t, Config{})
		defer closeTestMaster(t, h)
		p := probeOf(t, h)
		p.setCurrentReady(true)
		ingestRF3Incarnations(t, h, notReadyYet, readySlot("r2-a"), readySlot("r3-a"))
		tickWithReportDuringTheProbe(t, h, p, readySlot("r1-b"))
		if n := fenceCallsOf(p); n != 0 {
			t.Fatalf("%d fencing rounds against a restarted primary that turned ready", n)
		}
		expectLineStaysR1(t, h, "a restarted primary turned ready during the probe")
	})
	t.Run("ready, but the primary answers not ready", func(t *testing.T) {
		h := newBootGraceMaster(t, Config{})
		defer closeTestMaster(t, h)
		p := probeOf(t, h)
		ingestRF3Incarnations(t, h, notReadyYet, readySlot("r2-a"), readySlot("r3-a"))
		tickWithReportDuringTheProbe(t, h, p, readySlot("r1-b"))
		if n := fenceCallsOf(p); n == 0 {
			t.Fatal("a primary that answers not ready was kept on its report")
		}
	})
	t.Run("ineligible", func(t *testing.T) {
		h := newBootGraceMaster(t, Config{})
		defer closeTestMaster(t, h)
		p := probeOf(t, h)
		p.setCurrentReady(true)
		ingestRF3Incarnations(t, h, notReadyYet, readySlot("r2-a"), readySlot("r3-a"))
		tickWithReportDuringTheProbe(t, h, p, ineligible)
		if n := fenceCallsOf(p); n == 0 {
			t.Fatal("a primary whose newest report is ineligible was kept on its ready answer")
		}
	})
}

// The newer report brings its server's facts too: the controller reads the
// primary acceptable where the tick's snapshot had lost its server. A primary
// recorded as lost is not lost any more, whether the report came before the
// probe or while it was out.
func TestAReportDuringTheProbeBringsItsServer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		known, lost bool // its server is in the snapshot (unreachable); its loss is recorded
		probing     bool
	}{
		{name: "server expired"},
		{name: "server expired, the primary is lost", lost: true},
		{name: "server expired, the primary is lost and reports while probed", lost: true, probing: true},
		{name: "server unreachable", known: true},
		{name: "server unreachable, the primary is lost", known: true, lost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			p := probeOf(t, h)
			p.setCurrentReady(true)
			ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), readySlot("r3-a"))
			topology, ok := acceptedTopologyFromPlacementIntents(h.lifecycle.Placements.ListPlacements())
			if !ok {
				t.Fatal("fixture: no accepted topology")
			}
			build := authority.BuildSnapshot(h.obs.Store().Snapshot(), topology, h.Publisher())
			snap := &build.Snapshot
			if len(snap.Volumes) != 1 || len(snap.Servers) != 2 {
				t.Fatalf("fixture: volumes=%v servers=%v; want the volume without r1's server", snap.Volumes, snap.Servers)
			}
			if tc.known {
				snap.Servers = append(snap.Servers, authority.ServerObservation{ServerID: "node-a", Eligible: true})
			}
			h.primaryLoss.lines = map[string]primaryLoss{"vol-rf3": {replica: "r1", epoch: snap.Volumes[0].Authority.Epoch, lost: tc.lost}}
			gated := make(chan struct{})
			if tc.probing {
				p.holdNext()
				go func() {
					h.applyPromotionEvidenceGate(snap)
					close(gated)
				}()
				<-p.entered
			}
			ingestRF3Incarnations(t, h, readySlot("r1-a"), silent, silent)
			if tc.probing {
				close(p.release)
				<-gated
			} else {
				h.applyPromotionEvidenceGate(snap)
			}
			if n := fenceCallsOf(p); n != 0 {
				t.Fatalf("%d fencing rounds against a primary whose newest report is ready", n)
			}
			if len(snap.Servers) != 3 {
				t.Fatalf("servers=%v; want each server once", snap.Servers)
			}
			outcomes, err := h.ctrl.SubmitObservedStateOutcomes(*snap, build.Report)
			if err != nil {
				t.Fatal(err)
			}
			if got := outcomes["vol-rf3"]; !strings.HasPrefix(got, "no ask: the current primary is acceptable") {
				t.Fatalf("controller: %s; want the primary kept as acceptable", got)
			}
		})
	}
}

// A lost primary's slot can still read as acceptable: that freshness is on the
// sender's clock, which may be ahead. A report that comes during the probe ends
// the loss, if the primary answers the probe as ready: the report alone can be
// one that the replica sent under an older assignment. Otherwise the primary is
// replaced, however fresh its slot reads.
func TestOnlyANewReportEndsTheLossOfAnAcceptablePrimary(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		reports, unanswered, unfit bool // unfit: its slot does not read as acceptable
		rounds                     int
	}{
		{name: "reports while probed", reports: true},
		{name: "stays silent", rounds: 1},
		{name: "reports while probed and does not answer", reports: true, unanswered: true, rounds: 1},
		{name: "not acceptable, reports while probed", reports: true, unfit: true},
		{name: "not acceptable, reports while probed and does not answer", reports: true, unanswered: true, unfit: true, rounds: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			p := probeOf(t, h)
			p.setCurrentReady(true)
			p.mu.Lock()
			p.currentUnknown = tc.unanswered
			p.mu.Unlock()
			ingestRF3Incarnations(t, h, readySlot("r1-a"), readySlot("r2-a"), readySlot("r3-a"))
			topology, ok := acceptedTopologyFromPlacementIntents(h.lifecycle.Placements.ListPlacements())
			if !ok {
				t.Fatal("fixture: no accepted topology")
			}
			receipts := h.obs.Store().Snapshot()
			build := authority.BuildSnapshot(receipts, topology, h.Publisher())
			snap := &build.Snapshot
			if len(snap.Volumes) != 1 || len(snap.Servers) != 3 {
				t.Fatalf("fixture: volumes=%v servers=%v; want the volume and its servers", snap.Volumes, snap.Servers)
			}
			h.primaryLoss.lines = map[string]primaryLoss{"vol-rf3": {replica: "r1", epoch: snap.Volumes[0].Authority.Epoch,
				lost: true, silent: receipts.SlotSilentSince("node-a", "vol-rf3", "r1")}}
			if tc.unfit {
				snap.Volumes[0].Slots[0].ReadyForPrimary = false
			}
			p.holdNext()
			gated := make(chan struct{})
			go func() {
				h.applyPromotionEvidenceGate(snap)
				close(gated)
			}()
			<-p.entered
			if tc.reports {
				ingestRF3Incarnations(t, h, readySlot("r1-a"), silent, silent)
			}
			close(p.release)
			<-gated
			if n := fenceCallsOf(p); n != tc.rounds {
				t.Fatalf("%d fencing rounds, want %d", n, tc.rounds)
			}
		})
	}
}

// A lost primary is silent and does not answer, and reports of another volume on
// its server keep coming. They bring the server back, and its old slot still
// reads ready: by the sender's clock, which may be ahead. It is replaced all the
// same, whether such a report came before the probe or while it was out.
func TestAnotherVolumesReportDoesNotEndALoss(t *testing.T) {
	for _, probing := range []bool{false, true} {
		t.Run(map[bool]string{false: "before the probe", true: "while probed"}[probing], func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			p := probeOf(t, h)
			p.mu.Lock()
			p.currentUnknown = true
			p.mu.Unlock()
			report := func(volume string, reachable bool) {
				t.Helper()
				if err := ingestV11(h, authority.Observation{
					ServerID:   "node-a",
					ObservedAt: time.Now().UTC(),
					Server:     authority.ServerFact{Reachable: reachable, Eligible: true},
					Slots: []authority.SlotFact{{
						VolumeID: volume, ReplicaID: "r1", DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102",
						Reachable: true, ReadyForPrimary: true, Eligible: true, Incarnation: "r1-a",
					}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), readySlot("r3-a"))
			if probing {
				report("vol-rf3", false)
			}
			topology, ok := acceptedTopologyFromPlacementIntents(h.lifecycle.Placements.ListPlacements())
			if !ok {
				t.Fatal("fixture: no accepted topology")
			}
			build := authority.BuildSnapshot(h.obs.Store().Snapshot(), topology, h.Publisher())
			snap := &build.Snapshot
			if len(snap.Volumes) != 1 || snap.Volumes[0].Slots[0].Unheard == probing {
				t.Fatalf("fixture: volumes=%+v; want r1's slot unheard: %t", snap.Volumes, !probing)
			}
			if !probing {
				report("vol-rf3", false)
			}
			line := snap.Volumes[0].Authority
			h.primaryLoss.lines = map[string]primaryLoss{"vol-rf3": {replica: "r1", epoch: line.Epoch, lost: true,
				silent: h.obs.Store().Snapshot().SlotSilentSince("node-a", "vol-rf3", "r1")}}
			if probing {
				p.holdNext()
			}
			gated := make(chan struct{})
			go func() {
				if !probing {
					report("another", true)
				}
				h.applyPromotionEvidenceGate(snap)
				close(gated)
			}()
			if probing {
				<-p.entered
				report("another", true)
				close(p.release)
			}
			<-gated
			if s, ok := h.freshCurrentSlot("vol-rf3", "r1"); !ok || !s.Reachable || !s.ReadyForPrimary {
				t.Fatalf("fixture: r1's old slot reads %+v (fresh: %t), want ready and its server reachable", s, ok)
			}
			if n := fenceCallsOf(p); n != 1 {
				t.Fatalf("%d fencing rounds for a lost primary, want 1", n)
			}
			// A report of r1 itself ends the loss, but not that of another epoch.
			ingestRF3Incarnations(t, h, readySlot("r1-a"), silent, silent)
			slot := snap.Volumes[0].Slots[0]
			if !h.primaryReportedSinceLoss("vol-rf3", slot, line.Epoch) || h.primaryReportedSinceLoss("vol-rf3", slot, line.Epoch+1) {
				t.Fatal("a report of r1 must end its loss at this epoch, and at no other")
			}
		})
	}
}

// The server's newer facts can come with a report of another volume: they hold
// for every primary on it.
func TestAnotherVolumesReportBringsThePrimarysServer(t *testing.T) {
	for _, back := range []bool{true, false} {
		t.Run(map[bool]string{true: "reachable again", false: "still unreachable"}[back], func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			p := probeOf(t, h)
			p.setCurrentReady(true)
			ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), readySlot("r3-a"))
			report := func(volume string, reachable bool) {
				t.Helper()
				if err := ingestV11(h, authority.Observation{
					ServerID:   "node-a",
					ObservedAt: time.Now().UTC(),
					Server:     authority.ServerFact{Reachable: reachable, Eligible: true},
					Slots: []authority.SlotFact{{
						VolumeID: volume, ReplicaID: "r1", DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102",
						Reachable: true, ReadyForPrimary: true, Eligible: true, Incarnation: "r1-a",
					}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			report("vol-rf3", false)
			topology, ok := acceptedTopologyFromPlacementIntents(h.lifecycle.Placements.ListPlacements())
			if !ok {
				t.Fatal("fixture: no accepted topology")
			}
			build := authority.BuildSnapshot(h.obs.Store().Snapshot(), topology, h.Publisher())
			snap := &build.Snapshot
			if len(snap.Volumes) != 1 || len(snap.Servers) != 3 || snap.Servers[0].Reachable {
				t.Fatalf("fixture: volumes=%v servers=%v; want r1's server unreachable", snap.Volumes, snap.Servers)
			}
			report("another", back)
			h.applyPromotionEvidenceGate(snap)
			if n := fenceCallsOf(p); (n == 0) != back {
				t.Fatalf("%d fencing rounds with r1's server reachable=%t", n, back)
			}
			if snap.Servers[0].Reachable != back {
				t.Fatalf("servers=%v; want r1's server as its newest report has it", snap.Servers)
			}
		})
	}
}
