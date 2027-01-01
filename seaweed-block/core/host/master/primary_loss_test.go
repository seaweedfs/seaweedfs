package master

import (
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// fakeReceipts is the observation store's receipt clock: when each replica's
// slot was last received, the replicas reporting at now (live), and now.
type fakeReceipts struct {
	last map[string]time.Time
	live []string
	now  time.Time
}

func (f fakeReceipts) heard(replicaID string) bool {
	for _, r := range f.live {
		if r == replicaID {
			return true
		}
	}
	return false
}

func (f fakeReceipts) SlotSilentSince(_, _, replicaID string) time.Time {
	if f.heard(replicaID) {
		return f.now
	}
	return f.last[replicaID]
}

// LastIngest is the newest receipt of any slot (now when some replica is
// reporting), as the store's; IngestResume is never set by the fake.
func (f fakeReceipts) LastIngest() time.Time {
	var last time.Time
	for _, t := range f.last {
		if t.After(last) {
			last = t
		}
	}
	if len(f.live) > 0 {
		last = f.now
	}
	return last
}

func (f fakeReceipts) IngestResume() time.Time { return time.Time{} }

func (f fakeReceipts) EvaluatedAt() time.Time { return f.now }

// rx is the receipt clock at now with the survivors r2 and r3 reporting.
func rx(last map[string]time.Time, now time.Time) fakeReceipts {
	return fakeReceipts{last: last, live: []string{"r2", "r3"}, now: now}
}

// lossMaster is a bare master whose gate and loss bookkeeping log to buf.
func lossMaster(t *testing.T, p *fenceProbe) (*Host, *lockedBuffer) {
	t.Helper()
	buf := &lockedBuffer{}
	h := &Host{log: log.New(buf, "", 0)}
	h.cfg.Freshness.FreshnessWindow = 2 * time.Second
	h.SetPromotionEvidenceProvider(p)
	return h, buf
}

// silentPrimary is rf3DeadPrimary whose primary r1 the master's flags still
// read as acceptable (reachable, ready, eligible): the CI shape, where the
// primary died between reports.
func silentPrimary() authority.ClusterSnapshot {
	snap := rf3DeadPrimary()
	r1 := &snap.Volumes[0].Slots[0]
	r1.Reachable, r1.ReadyForPrimary = true, true
	return snap
}

var lossPlain = PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
	{ReplicaID: "r2", Ready: true, DurableLSN: 10},
	{ReplicaID: "r3", Ready: true, DurableLSN: 10},
}}

var lossFenced = fencedAs(
	PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true},
	PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true})

// tick runs one product-loop tick's loss bookkeeping and gate over snap at now.
func tick(h *Host, snap authority.ClusterSnapshot, last map[string]time.Time, now time.Time) {
	h.notePrimaryLosses(rx(last, now), &snap)
	h.applyPromotionEvidenceGate(&snap)
}

// halfway is a tick half a window after t0, in which r2 and r3 report: a longer
// silence of theirs would not count toward the primary's loss.
func halfway(h *Host, last map[string]time.Time, t0 time.Time) {
	h.notePrimaryLosses(rx(last, t0.Add(time.Second)), ptr(silentPrimary()))
}

// A primary whose own reports stopped is replaced once the freshness window
// passes on the master's receipt clock, although its slot's flags still read
// acceptable and no report changed: the tick runs a fencing round. One
// window less one millisecond is not enough.
func TestARecordedPrimaryLossReplacesWhileItsFlagsStillReadAcceptable(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0) // the master sees the line; r1's last report arrives
	halfway(h, last, t0)
	last["r2"], last["r3"] = t0.Add(2*time.Second), t0.Add(2*time.Second)
	tick(h, silentPrimary(), last, t0.Add(2*time.Second-time.Millisecond))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.Contains(l, " primary_lost=false decision=keep_current(") || len(p.survivors) != 0 {
		t.Fatalf("inside the window: %q, fenced %v; want keep_current and no round", l, p.survivors)
	}
	tick(h, silentPrimary(), last, t0.Add(2*time.Second))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " primary_lost=true decision=replace(fenced_at=2)") || len(p.survivors) != 2 {
		t.Fatalf("after the window: %q, fenced %v; want a fencing round over r2 and r3", l, p.survivors)
	}
	if !strings.Contains(buf.String(), "volume=vol-rf3 current=r1 epoch=1: primary lost: no report of its slot received for 2s") {
		t.Fatalf("no loss line:\n%s", buf.String())
	}
}

// The probe failing alone (current_known=false) is not loss: with the
// primary's reports still arriving, nothing is fenced (never act on unknown
// while the primary is heard from).
func TestAnUnknownPrimaryThatStillReportsIsKept(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	for i := 0; i <= 10; i++ { // 5 s of ticks, r1 reporting every 500 ms
		now := t0.Add(time.Duration(i) * 500 * time.Millisecond)
		tick(h, silentPrimary(), map[string]time.Time{"r1": now, "r2": now, "r3": now}, now)
	}
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.Contains(l, "current_known=false") || !strings.Contains(l, " primary_lost=false decision=keep_current(") || len(p.survivors) != 0 {
		t.Fatalf("%q, fenced %v; want keep_current and no round", l, p.survivors)
	}
}

// A loss recorded at epoch 1 never acts on the line published at epoch 2:
// the new primary, which reports, is kept.
func TestARecordedLossActsOnlyOnItsOwnEpoch(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, _ := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	h.notePrimaryLosses(rx(last, t0), ptr(silentPrimary()))
	halfway(h, last, t0)
	h.notePrimaryLosses(rx(last, t0.Add(2*time.Second)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("no loss recorded for r1 at epoch 1")
	}
	next := silentPrimary()
	next.Volumes[0].Authority = authority.AuthorityBasis{Assigned: true, ReplicaID: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "d-r2", CtrlAddr: "c-r2"}
	h.notePrimaryLosses(rx(last, t0.Add(3*time.Second)), &next)
	if h.primaryLostAt("vol-rf3", "r2", 2) || h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("the epoch-1 loss survived the epoch-2 publication")
	}
}

// A line the master has just seen (a new volume, or a master that just
// started) is not silent from before it saw it: no loss until a window after
// the first sighting, then the loss.
func TestALineIsNotSilentBeforeTheMasterSawIt(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	never := map[string]time.Time{"r1": t0.Add(-time.Hour)} // last heard an hour ago (or the store's start)
	h.notePrimaryLosses(rx(never, t0), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("a line was lost at its first sighting")
	}
	halfway(h, never, t0)
	h.notePrimaryLosses(rx(never, t0.Add(2*time.Second-time.Millisecond)), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the first sighting")
	}
	h.notePrimaryLosses(rx(never, t0.Add(2*time.Second)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("not lost a window after the first sighting")
	}
}

// Under a profile where the primary acknowledges alone (best_effort), a lost
// primary is held, typed, and not fenced.
func TestALostPrimaryUnderBestEffortIsHeld(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	plain := lossPlain
	plain.AckProfile = "best_effort"
	p := &fenceProbe{plain: plain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	halfway(h, last, t0)
	tick(h, silentPrimary(), last, t0.Add(2*time.Second))
	if !strings.Contains(buf.String(), "ack_profile=best_effort: no automatic failover") || len(p.survivors) != 0 {
		t.Fatalf("best_effort loss: fenced %v, log:\n%s", p.survivors, buf.String())
	}
}

func ptr(s authority.ClusterSnapshot) *authority.ClusterSnapshot { return &s }

// A lost primary with no ready survivor still reaches the gate, which
// records the too-few verdict (no candidate to fence), instead of the tick
// skipping a volume whose primary the flags read as acceptable.
func TestALostPrimaryWithNoReadySurvivorEndsTooFew(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
		{ReplicaID: "r2", DurableLSN: 10},
		{ReplicaID: "r3", DurableLSN: 10},
	}}
	p := &fenceProbe{plain: plain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	notReady := func() authority.ClusterSnapshot {
		snap := silentPrimary()
		for i := 1; i < 3; i++ {
			snap.Volumes[0].Slots[i].ReadyForPrimary = false
		}
		return snap
	}
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, notReady(), last, t0)
	halfway(h, last, t0)
	tick(h, notReady(), last, t0.Add(2*time.Second))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " primary_lost=true decision=replace(no_candidate_to_fence)") || len(p.survivors) != 0 {
		t.Fatalf("%q, fenced %v; want the too-few verdict and no round", l, p.survivors)
	}
}

// The primary's reports do not reach the master for the freshness window
// while no other replica is ready, so it is lost and not replaced. It
// reports again, and later the others get ready: the primary, which is well,
// is kept. Twin: one that stayed silent is replaced then.
func TestAPrimaryThatReportsAgainIsNotReplacedLater(t *testing.T) {
	for _, back := range []bool{true, false} {
		t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
		p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
		h, buf := lossMaster(t, p)
		last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
		gate := func(after time.Duration, ready bool) string {
			snap := silentPrimary()
			p.plain.Candidates = []PromotionCandidateEvidence{{ReplicaID: "r2", Ready: ready, DurableLSN: 10}, {ReplicaID: "r3", Ready: ready, DurableLSN: 10}}
			snap.Volumes[0].Slots[1].ReadyForPrimary, snap.Volumes[0].Slots[2].ReadyForPrimary = ready, ready
			tick(h, snap, last, t0.Add(after))
			return gateLine(t, buf.String(), "vol-rf3")
		}
		h.notePrimaryLosses(rx(last, t0), ptr(silentPrimary())) // the master sees the line
		halfway(h, last, t0)
		if l := gate(2*time.Second, false); !strings.HasSuffix(l, " primary_lost=true decision=replace(no_candidate_to_fence)") {
			t.Fatalf("back=%t: silent for the window, no other replica ready: %q; want lost, and none to replace it", back, l)
		}
		if back {
			last["r1"] = t0.Add(2500 * time.Millisecond)
		}
		if l := gate(3*time.Second, true); back != strings.Contains(l, " primary_lost=false decision=keep_current(") || back != (len(p.survivors) == 0) {
			t.Fatalf("back=%t: the others are ready: %q, fenced %v; want the primary replaced only if it stayed silent", back, l, p.survivors)
		}
	}
}

// A master pause (its own loop gap longer than the window) leaves every
// primary's last receipt old at the first tick after it; that is the
// master's silence, not the primaries': a primary that still reports is never
// lost (NoLossOfReporting), and nothing is fenced.
func TestAMasterPauseNeverFencesAPrimaryThatStillReports(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	all := []string{"r1", "r2", "r3"}
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	// The master's process pauses 10 s. At the first tick after it the
	// survivors' queued reports are already in, r1's is not yet: ingest
	// looks fresh, but r1's receipt is 10 s old.
	resume := t0.Add(10 * time.Second)
	h.notePrimaryLosses(rx(last, resume), ptr(silentPrimary()))
	snap := silentPrimary()
	h.applyPromotionEvidenceGate(&snap)
	for i := 1; i <= 8; i++ { // then every primary reports again
		now := resume.Add(time.Duration(i) * 500 * time.Millisecond)
		h.notePrimaryLosses(fakeReceipts{last: last, live: all, now: now}, ptr(silentPrimary()))
		snap := silentPrimary()
		h.applyPromotionEvidenceGate(&snap)
	}
	if h.primaryLostAt("vol-rf3", "r1", 1) || len(p.survivors) != 0 {
		t.Fatalf("a master pause fenced a primary that reports (fenced %v)", p.survivors)
	}
	if !strings.Contains(buf.String(), "the master's own loop paused 10s") {
		t.Fatalf("the pause was not logged:\n%s", buf.String())
	}
}

// A primary that died during the master's pause is lost only a full window
// after the resume, and then replaced.
func TestAPrimaryThatDiedDuringAPauseIsLostAWindowAfterTheResume(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, _ := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	resume := t0.Add(10 * time.Second)
	h.notePrimaryLosses(rx(last, resume), ptr(silentPrimary()))
	for i := 1; i <= 3; i++ { // the survivors report; r1 is dead
		h.notePrimaryLosses(rx(last, resume.Add(time.Duration(i)*500*time.Millisecond)), ptr(silentPrimary()))
	}
	h.notePrimaryLosses(rx(last, resume.Add(2*time.Second-time.Millisecond)), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the resume")
	}
	tick(h, silentPrimary(), last, resume.Add(2*time.Second))
	if !h.primaryLostAt("vol-rf3", "r1", 1) || len(p.survivors) != 2 {
		t.Fatalf("not lost and fenced a window after the resume (fenced %v)", p.survivors)
	}
}

// realReceipts is a real observation store on a test clock, with the
// master's freshness window, reporting for vol-rf3's replicas r1, r2 and r3
// on servers s1, s2 and s3.
type realReceipts struct {
	t0    time.Time
	now   time.Time
	store *authority.ObservationStore
}

func newRealReceipts(t *testing.T) *realReceipts {
	t.Helper()
	r := &realReceipts{t0: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	r.now = r.t0
	r.store = authority.NewObservationStore(authority.FreshnessConfig{FreshnessWindow: 2 * time.Second, PendingGrace: 50 * time.Millisecond}, func() time.Time { return r.now })
	return r
}

func (r *realReceipts) at(d time.Duration) { r.now = r.t0.Add(d) }

// report accepts a report of replicas' slots of vol-rf3, all well, from
// their servers.
func (r *realReceipts) report(t *testing.T, replicas ...string) {
	t.Helper()
	for _, rep := range replicas {
		server := "s" + strings.TrimPrefix(rep, "r")
		if err := r.store.Ingest(authority.Observation{ServerID: server, ObservedAt: r.now, Server: authority.ServerFact{Reachable: true, Eligible: true},
			Slots: []authority.SlotFact{{VolumeID: "vol-rf3", ReplicaID: rep, DataAddr: "d-" + rep, CtrlAddr: "c-" + rep, Reachable: true, ReadyForPrimary: true, Eligible: true}}}); err != nil {
			t.Fatal(err)
		}
	}
}

// slotless accepts a report with no slot from server (an idle node).
func (r *realReceipts) slotless(t *testing.T, server string) {
	t.Helper()
	if err := r.store.Ingest(authority.Observation{ServerID: server, ObservedAt: r.now}); err != nil {
		t.Fatal(err)
	}
}

func (r *realReceipts) tick(h *Host) { h.notePrimaryLosses(r.store.Snapshot(), ptr(silentPrimary())) }

// An ingest gap that no tick sampled (no report accepted for more than the
// window, and the first resumed report lands before any tick could see the
// gap) restarts every silence clock at that report: the dead primary is lost
// a full window after it, never at once.
func TestAnUnsampledIngestGapRestartsEverySilenceClock(t *testing.T) {
	h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	r := newRealReceipts(t)
	r.at(100 * time.Millisecond)
	r.report(t, "r1", "r2", "r3")
	for _, d := range []time.Duration{500, 1000, 1500, 2000} { // ingest silent, no tick sees 2 s of it
		r.at(d * time.Millisecond)
		r.tick(h)
	}
	r.at(2200 * time.Millisecond) // the survivors report again; r1 is dead
	r.report(t, "r2", "r3")
	for _, d := range []time.Duration{2500, 3000, 3500, 4000} {
		r.at(d * time.Millisecond)
		r.report(t, "r2", "r3")
		r.tick(h)
	}
	r.at(4200*time.Millisecond - time.Millisecond)
	r.tick(h)
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the ingest resume at 2.2 s")
	}
	r.at(4200 * time.Millisecond)
	r.tick(h)
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("not lost a window after the ingest resume")
	}
}

// A sampled ingest gap (ticks saw it) restarts the clocks at the instant
// ingest resumed, not at the last tick that saw the gap.
func TestASampledIngestGapCountsFromTheResumedReport(t *testing.T) {
	h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	r := newRealReceipts(t)
	r.at(100 * time.Millisecond)
	r.report(t, "r1", "r2", "r3")
	for d := 500 * time.Millisecond; d <= 5*time.Second; d += 500 * time.Millisecond { // the last deaf tick is 5.0 s
		r.at(d)
		r.tick(h)
	}
	if !strings.Contains(buf.String(), "no report accepted from any server for 2s or more") {
		t.Fatalf("the ingest gap was not logged:\n%s", buf.String())
	}
	r.at(5300 * time.Millisecond) // ingest resumes; r1 is dead
	r.report(t, "r2", "r3")
	for _, d := range []time.Duration{5500, 6000, 6500, 7000} {
		r.at(d * time.Millisecond)
		r.report(t, "r2", "r3")
		r.tick(h)
	}
	r.at(7300*time.Millisecond - time.Millisecond)
	r.tick(h)
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the resumed report at 5.3 s (counted from the last deaf tick)")
	}
	r.at(7300 * time.Millisecond)
	r.tick(h)
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("not lost a window after the resumed report")
	}
}

// Ingest is any accepted report: while an idle node keeps sending slotless
// reports, the master is not deaf. When a volume was silent as a whole and
// its other replicas report again, its primary has the rest of its window
// left, not a new one. Twin: the same with the idle node's reports carrying a
// slot of another volume.
func TestAnIdleNodesReportsKeepTheMasterHearing(t *testing.T) {
	for _, slotted := range []bool{false, true} {
		h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
		r := newRealReceipts(t)
		r.at(100 * time.Millisecond)
		r.report(t, "r1", "r2", "r3")
		idle := func() {
			if slotted {
				if err := r.store.Ingest(authority.Observation{ServerID: "s4", ObservedAt: r.now, Slots: []authority.SlotFact{{VolumeID: "other", ReplicaID: "x1"}}}); err != nil {
					t.Fatal(err)
				}
				return
			}
			r.slotless(t, "s4")
		}
		for d := 500 * time.Millisecond; d <= 5*time.Second; d += 500 * time.Millisecond { // vol-rf3's replicas are all silent until 4 s
			r.at(d)
			idle()
			if d >= 4*time.Second {
				r.report(t, "r2", "r3")
			}
			r.tick(h)
		}
		if h.primaryLostAt("vol-rf3", "r1", 1) {
			t.Fatalf("slotted=%t: lost 1 s after r2's and r3's return", slotted)
		}
		r.at(5400 * time.Millisecond) // 0.6 s counted before the others fell silent, from the first tick
		idle()
		r.report(t, "r2", "r3")
		r.tick(h)
		if !h.primaryLostAt("vol-rf3", "r1", 1) {
			t.Fatalf("slotted=%t: an idle node reports, yet the master counted itself deaf and never lost r1", slotted)
		}
	}
}

// lineR1 is the publisher's line of vol-rf3: r1 at epoch 1.
type lineR1 struct{}

func (lineR1) LastAuthorityBasis(_, _ string) (authority.AuthorityBasis, bool) {
	return authority.AuthorityBasis{}, false
}

func (lineR1) VolumeAuthorityLine(string) (authority.AuthorityBasis, bool) {
	return rf3DeadPrimary().Volumes[0].Authority, true
}

// gate runs one tick over the snapshot built from the accepted reports, and
// returns the replicas it leaves open for a promotion. The volume is not in
// the snapshot while r2 or r3 has no fresh report.
func (r *realReceipts) gate(t *testing.T, h *Host) int {
	t.Helper()
	var slots []authority.ExpectedSlot
	for _, s := range rf3DeadPrimary().Volumes[0].Slots {
		slots = append(slots, authority.ExpectedSlot{ReplicaID: s.ReplicaID, ServerID: s.ServerID})
	}
	receipts := r.store.Snapshot()
	build := authority.BuildSnapshot(receipts, authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "vol-rf3", Slots: slots}}}, lineR1{})
	h.notePrimaryLosses(receipts, &build.Snapshot)
	if len(build.Snapshot.Volumes) == 0 {
		return 0
	}
	h.applyPromotionEvidenceGate(&build.Snapshot)
	return len(allowedSlots(build.Snapshot))
}

// A master that just started, or resumed, often hears the survivors first.
// The primary it has not heard yet is kept, and nothing is fenced, until the
// primary reports. One that stays silent for the window is replaced.
func TestAPrimaryThatIsNotHeardYetIsKept(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before bool // the primary reported, then the master paused for 10 s
		dead   bool // the primary never reports (again)
	}{
		{name: "the master started"},
		{name: "the master resumed", before: true},
		{name: "the master started, the primary is dead", dead: true},
		{name: "the master resumed, the primary is dead", before: true, dead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
			h, buf := lossMaster(t, p)
			r := newRealReceipts(t)
			start := time.Duration(0)
			if tc.before {
				r.at(100 * time.Millisecond)
				r.report(t, "r1", "r2", "r3")
				r.gate(t, h)
				start = 10 * time.Second
			}
			for d := 100 * time.Millisecond; d < 2*time.Second; d += 100 * time.Millisecond {
				r.at(start + d)
				r.report(t, "r2", "r3")
				if open := r.gate(t, h); open != 0 || len(p.survivors) != 0 {
					t.Fatalf("%v after that, with no report of r1 yet: open for a promotion %d, fenced %v; want none", d, open, p.survivors)
				}
			}
			if !strings.Contains(buf.String(), "volume=vol-rf3 current=r1: no report of its slot yet") {
				t.Fatalf("the hold is not logged:\n%s", buf.String())
			}
			if !tc.dead {
				r.at(start + 1950*time.Millisecond)
				r.report(t, "r1")
			}
			r.at(start + 2100*time.Millisecond) // a window after the start, or after the first report that followed the pause
			r.report(t, "r2", "r3")
			open := r.gate(t, h)
			if tc.dead && (open == 0 || len(p.survivors) != 2) {
				t.Fatalf("r1 is silent for the window: open for a promotion %d, fenced %v; want a round over r2 and r3", open, p.survivors)
			}
			if !tc.dead && len(p.survivors) != 0 {
				t.Fatalf("r1 reported, and the gate fenced %v", p.survivors)
			}
		})
	}
}

// Freshness is on the sender's clock, so the reports of a primary whose clock
// lags by more than the window arrive expired. It is heard: when it answers
// not ready it is replaced, as with a right clock.
func TestAPrimaryWithALaggingClockDoesNotBlockFailover(t *testing.T) {
	plain := lossPlain
	plain.CurrentKnown, plain.Current = true, PromotionCandidateEvidence{ReplicaID: "r1"}
	p := &fenceProbe{plain: plain, fenced: lossFenced}
	h, _ := lossMaster(t, p)
	r := newRealReceipts(t)
	for d := 100 * time.Millisecond; d <= time.Second; d += 100 * time.Millisecond {
		r.at(d - 3*time.Second)
		lagging := authority.Observation{ServerID: "s1", ObservedAt: r.now, Server: authority.ServerFact{Reachable: true, Eligible: true},
			Slots: []authority.SlotFact{{VolumeID: "vol-rf3", ReplicaID: "r1", DataAddr: "d-r1", CtrlAddr: "c-r1", Reachable: true, Eligible: true}}}
		r.at(d)
		if err := r.store.Ingest(lagging); err != nil {
			t.Fatal(err)
		}
		r.report(t, "r2", "r3")
		if open := r.gate(t, h); open != 0 {
			if h.primaryLostAt("vol-rf3", "r1", 1) || len(p.survivors) != 2 {
				t.Fatalf("open for a promotion %d, fenced %v; want a round over r2 and r3 for a primary that is not lost", open, p.survivors)
			}
			return
		}
	}
	t.Fatal("r1 reports with a lagging clock and answers not ready: no failover for a second")
}

// The master's own network fails, and only r3, which is next to it, goes on
// reporting. Then the others come back one by one, the primary last. The time
// in which r2 was not heard either is no silence of the primary, so it is
// kept. A dead one is replaced, although r2's reports come and go: only the
// time without them does not count.
func TestAPrimaryThatComesBackLastIsKept(t *testing.T) {
	const ms = time.Millisecond
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, _ := lossMaster(t, p) // a window of 2 s
	r := newRealReceipts(t)
	d := 100 * ms
	// until runs a tick every 100 ms up to end, or to the first fencing round.
	until := func(end time.Duration, r1, r2 func(time.Duration) bool) {
		t.Helper()
		for ; d <= end && len(p.survivors) == 0; d += 100 * ms {
			r.at(d)
			r.report(t, "r3")
			if r2(d) {
				r.report(t, "r2")
			}
			if r1(d) {
				r.report(t, "r1")
			}
			r.gate(t, h)
		}
	}
	yes := func(time.Duration) bool { return true }
	no := func(time.Duration) bool { return false }
	until(1000*ms, yes, yes)
	until(9900*ms, no, no)
	until(10800*ms, no, yes)
	until(14000*ms, yes, yes)
	if len(p.survivors) != 0 {
		t.Fatalf("a primary that reported 0.9 s after r2 was replaced at %v", d-100*ms)
	}
	// r2 reports for 0.2 s, is silent for 1.6 s, and so on: the last 0.6 s of
	// each silence, more than half a window of it, do not count.
	until(24000*ms, no, func(d time.Duration) bool { return (d-14100*ms)%(1800*ms) < 300*ms })
	if at := d - 100*ms; len(p.survivors) != 2 || at != 16600*ms {
		t.Fatalf("the primary is silent from 14 s: fenced %v at %v; want a round over r2 and r3 at 16.6 s", p.survivors, at)
	}
}

// What does not count is the time in which another replica was not heard, not
// the ticks that find it so: it can come back, or fall silent, between two.
func TestOnlyTheTimeWithoutTheOthersDoesNotCount(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		every  int             // seconds between two ticks
		r2, r3 func(s int) int // the second of the last report at second s
		lost   int             // the first tick that finds r1 lost
	}{
		{name: "r2 is back just before the tick", every: 15, lost: 45,
			r2: func(s int) int {
				if s < 29 {
					return 0
				}
				return s
			},
			r3: func(s int) int { return s }},
		{name: "one of them is late at every tick", every: 10, lost: 50,
			r2: func(s int) int { return max(0, (s-4)/20*20+4) },
			r3: func(s int) int { return max(0, (s+6)/20*20-6) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
			h.cfg.Freshness.FreshnessWindow = 30 * time.Second
			second := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
			for s := 0; s <= 120; s += tc.every {
				h.notePrimaryLosses(fakeReceipts{last: map[string]time.Time{"r1": t0, "r2": second(tc.r2(s)), "r3": second(tc.r3(s))}, now: second(s)}, ptr(silentPrimary()))
				if h.primaryLostAt("vol-rf3", "r1", 1) {
					if s != tc.lost {
						t.Fatalf("r1 is lost at %d s, want %d s", s, tc.lost)
					}
					return
				}
			}
			t.Fatal("r1 is silent for two minutes and was never lost")
		})
	}
}

// With sync_all every replica has each acknowledged write, so one survivor is
// enough to replace the primary, and time counts while one is heard. With
// sync_quorum both are needed: while one is away, none counts.
func TestSilenceCountsWhileEnoughSurvivorsAreHeard(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		profile string
		r2Ends  int // the second of r2's last report
		lost    int // the first second that finds r1 lost; -1: none
	}{
		{"sync_all", 1000, 70},
		{"sync_all", 75, 70},
		{"sync_all", 45, -1}, // from 60 s on neither survivor is heard: 20 s counted
		{"sync_quorum", 1000, -1},
	} {
		plain := lossPlain
		plain.AckProfile = tc.profile
		h, _ := lossMaster(t, &fenceProbe{plain: plain, fenced: lossFenced})
		h.cfg.Freshness.FreshnessWindow = 30 * time.Second
		second := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
		lost := -1
		for s := 0; s <= 120 && lost < 0; s += 5 { // r3 goes at 0 s, the primary dies at 40 s
			h.notePrimaryLosses(fakeReceipts{last: map[string]time.Time{"r1": second(min(s, 40)), "r2": second(min(s, tc.r2Ends)), "r3": t0, "idle": second(s)}, now: second(s)}, ptr(silentPrimary()))
			if h.primaryLostAt("vol-rf3", "r1", 1) {
				lost = s
			}
		}
		if lost != tc.lost {
			t.Errorf("%s, r2 reports until %d s: r1 is lost at %d s, want %d", tc.profile, tc.r2Ends, lost, tc.lost)
		}
	}
}

// r3 is gone, and the primary dies. A volume with a replica that has no fresh
// report is not judged at all, so nothing happens until r3 is back. Then the
// time in which r2 was heard counts under sync_all: the round begins at once.
// Under sync_quorum only the time since r3's return counts.
func TestAPrimaryThatDiedWhileAPeerWasAwayIsReplacedWhenThatIsBack(t *testing.T) {
	const ms = time.Millisecond
	for profile, want := range map[string]time.Duration{"sync_all": 15100 * ms, "sync_quorum": 17100 * ms} {
		plain := lossPlain
		plain.AckProfile = profile
		p := &fenceProbe{plain: plain, fenced: lossFenced}
		h, _ := lossMaster(t, p) // a window of 2 s
		r := newRealReceipts(t)
		d := 100 * ms
		for ; d <= 20*time.Second && len(p.survivors) == 0; d += 100 * ms {
			r.at(d)
			r.report(t, "r2")
			if d < time.Second || d > 15*time.Second {
				r.report(t, "r3")
			}
			if d < 6*time.Second {
				r.report(t, "r1")
			}
			r.gate(t, h)
		}
		if at := d - 100*ms; at != want || len(p.survivors) != 2 {
			t.Errorf("%s: fenced %v at %v, want r2 and r3 at %v", profile, p.survivors, at, want)
		}
	}
}
