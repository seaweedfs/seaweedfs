package master

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// One process writes each epoch. A primary whose machine lost power comes back
// with a log that may end before entries it had numbered and shipped: a replica
// still holds them. If the new process went on in the same epoch, it would give
// the LSNs of those entries to others, and the next failover, which orders the
// logs by their epoch and end, could choose the replica with the lost entries
// over one that acknowledged the new ones.

const leftToTheGate = "no ask: the promotion gate continues the restarted primary at the next epoch"

// ownProbe is switchProbe whose current primary also answers with own: its
// store and its epoch table. With alone set, no survivor is ready.
type ownProbe struct {
	*switchProbe
	own   PromotionCandidateEvidence
	alone bool
}

func (p *ownProbe) ProbePromotionCandidates(volumeID string, current authority.AuthorityBasis, candidates []authority.ReplicaCandidate) (PromotionProbeResult, error) {
	r, err := p.switchProbe.ProbePromotionCandidates(volumeID, current, candidates)
	if r.CurrentKnown {
		r.Current.TableValid, r.Current.TableInvalid, r.Current.StoreID = p.own.TableValid, p.own.TableInvalid, p.own.StoreID
		r.Current.LastDataEpoch, r.Current.LastDataFirstLSN = p.own.LastDataEpoch, p.own.LastDataFirstLSN
	}
	for i := range r.Candidates {
		r.Candidates[i].Ready = r.Candidates[i].Ready && !p.alone
	}
	return r, err
}

func (p *ownProbe) AckProfile() string { return p.ackProfile() }

// answersForItself is the probe of h's volume with r1 answering for its own
// store and epoch.
func answersForItself(t *testing.T, h *Host) *ownProbe {
	t.Helper()
	store, ok := h.AttestedStore("vol-rf3", "r1")
	if !ok {
		t.Fatal("fixture: r1's store is not attested")
	}
	p := &ownProbe{switchProbe: &switchProbe{}, own: PromotionCandidateEvidence{TableValid: true, StoreID: store, LastDataEpoch: 1, LastDataFirstLSN: 1}}
	h.SetPromotionEvidenceProvider(p)
	return p
}

// restartTick runs a product tick over fresh reports, r1's as given, and
// returns how many asks it published and what the controller did.
func restartTick(t *testing.T, h *Host, r1 rf3Slot) (int, string) {
	t.Helper()
	ingestRF3Incarnations(t, h, r1, readySlot("r2-a"), readySlot("r3-a"))
	res, err := h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	return res.PublishedAsks - 1, h.Controller().LastOutcome("vol-rf3") // one is the snapshot itself
}

// Through the whole product tick: r1 is reported by another process, inside its
// boot grace. While it does not answer for itself nothing is published, not
// even a refresh. On its own answer it is continued at epoch 2, and stays there.
func TestARestartedPrimaryIsContinuedAtTheNextEpoch(t *testing.T) {
	h := newBootGraceMaster(t, Config{LifecycleProductLoop: true})
	defer closeTestMaster(t, h)
	before := waitAuthorityLine(t, h.Publisher(), "vol-rf3")
	store, ok := h.AttestedStore("vol-rf3", "r1")
	if !ok || before.Incarnation != "r1-a" {
		t.Fatalf("fixture: line %+v, r1's store attested: %t", before, ok)
	}
	good := PromotionCandidateEvidence{TableValid: true, StoreID: store, LastDataEpoch: 1, LastDataFirstLSN: 1}
	p := &ownProbe{switchProbe: &switchProbe{}, own: good}
	h.SetPromotionEvidenceProvider(p)
	for _, c := range []struct {
		name string
		mut  func()
	}{
		{"it does not answer", func() { p.currentUnknown = true }},
		{"it does not tell its epoch table", func() { p.own.TableValid = false }},
		{"it has no store yet", func() { p.own.StoreID = storage.StoreID{} }},
		{"it answers for another store", func() { p.own.StoreID = storeID(0xEE) }},
	} {
		p.currentUnknown, p.own = false, good
		c.mut()
		asks, outcome := restartTick(t, h, restarting)
		if line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3"); asks != 0 || outcome != leftToTheGate || line != before {
			t.Fatalf("%s: %d asks, outcome %q, line %+v; want none and the line as it was", c.name, asks, outcome, line)
		}
	}

	p.currentUnknown, p.own = false, good
	if asks, outcome := restartTick(t, h, restarting); asks != 1 || outcome != leftToTheGate {
		t.Fatalf("%d asks, outcome %q; want one, from the gate", asks, outcome)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "r1's next line", 5*time.Millisecond, func(context.Context) (bool, error) {
		line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3")
		return line != before, nil
	}); err != nil {
		t.Fatal(err)
	}
	line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3")
	if line.ReplicaID != "r1" || line.Epoch != 2 || line.Incarnation != "r1-b" || line.DataAddr != before.DataAddr {
		t.Fatalf("the line after the restart: %+v; want r1@2 for the process r1-b", line)
	}
	got, _ := h.Publisher().LastPublished("vol-rf3", "r1")
	if want := (adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion, DurableLSN: 70, DataEpoch: 1, DataFirstLSN: 1, StoreID: store, FencedEpoch: 2, Basis: adapter.BasisHeal}); got.Primary != want {
		t.Fatalf("evidence %+v; want %+v", got.Primary, want)
	}
	if asks, _ := restartTick(t, h, restarting); asks != 0 {
		t.Fatalf("the tick after it asked %d more times", asks)
	}
}

// Where the process before has acknowledged nothing in the epoch, the line is
// refreshed at that epoch: creation ends before the first acknowledged write,
// and a primary's first act on its line makes its epoch table valid.
func TestARestartedPrimaryThatAcknowledgedNothingIsRefreshed(t *testing.T) {
	for _, c := range []struct {
		name  string
		fresh func(*testing.T, Config) *Host
	}{
		{"its volume is being created", newBootGraceMasterCreating},
		{"a recovery left its epoch table invalid", func(t *testing.T, cfg Config) *Host {
			h := newBootGraceMaster(t, cfg)
			store, _ := h.AttestedStore("vol-rf3", "r1")
			h.SetPromotionEvidenceProvider(&ownProbe{switchProbe: &switchProbe{}, own: PromotionCandidateEvidence{TableInvalid: true, StoreID: store}})
			return h
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := c.fresh(t, Config{LifecycleProductLoop: true})
			defer closeTestMaster(t, h)
			before := waitAuthorityLine(t, h.Publisher(), "vol-rf3")
			line := before
			ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "r1's next line", 5*time.Millisecond, func(context.Context) (bool, error) {
				restartTick(t, h, restarting)
				line, _ = h.Publisher().VolumeAuthorityLine("vol-rf3")
				return line != before, nil
			}); err != nil {
				t.Fatal(err)
			}
			if line.ReplicaID != "r1" || line.Epoch != 1 || line.EndpointVersion != 2 || line.Incarnation != "r1-b" {
				t.Fatalf("the line after the restart: %+v; want r1@1 refreshed for the process r1-b", line)
			}
		})
	}
}

// A process that reports only while the round is out may not be the one that
// answered it: the round's answer is not used for it, the next one is.
func TestARestartedPrimaryIsNotContinuedOnAnAnswerFromBeforeItsReport(t *testing.T) {
	for _, c := range []struct {
		name    string
		r1b, r3 rf3Slot
		outcome string // of the snapshot, which is an ask too
	}{
		{"every replica reports", readySlot("r1-b"), readySlot("r3-a"), leftToTheGate},
		{"one is silent", restarting, silent, "no ask: unsupported: StaleObservation"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{LifecycleProductLoop: true})
			defer closeTestMaster(t, h)
			p := answersForItself(t, h)
			p.currentReady = !c.r3.skip
			unready := readySlot("r1-a")
			unready.ready = false
			ingestRF3Incarnations(t, h, unready, readySlot("r2-a"), c.r3)
			p.holdNext()
			type tick struct {
				res LifecycleProductTickResult
				err error
			}
			ran := make(chan tick, 1)
			go func() {
				res, err := h.RunLifecycleProductTick()
				ran <- tick{res, err}
			}()
			ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
			defer cancel()
			if err := waits.Closed(ctx, "the round is out", p.entered); err != nil {
				t.Fatal(err)
			}
			ingestRF3Incarnations(t, h, c.r1b, silent, silent)
			close(p.release)
			got, err := waits.Recv(ctx, "the tick", ran)
			if err != nil || got.err != nil {
				t.Fatal(err, got.err)
			}
			if o := h.Controller().LastOutcome("vol-rf3"); got.res.PublishedAsks != 1 || o != c.outcome {
				t.Fatalf("the tick in which r1-b reported: %+v, outcome %q; want no ask", got.res, o)
			}
			ingestRF3Incarnations(t, h, c.r1b, readySlot("r2-a"), c.r3)
			if res, err := h.RunLifecycleProductTick(); err != nil || res.PublishedAsks != 2 {
				t.Fatalf("the next tick: %+v, %v; want r1-b continued", res, err)
			}
		})
	}
}

// With a replica away the controller decides nothing for the volume, and the
// new process takes no line of the one before it. The gate continues the
// restarted primary here too, once, and only on its own answer and from its
// own server.
func TestARestartedPrimaryIsContinuedWhileAReplicaIsSilent(t *testing.T) {
	t.Run("the placement names addresses", func(t *testing.T) { testContinuedWhileAReplicaIsSilent(t, seedRF3PlacementForServersWithAddrs) })
	t.Run("a volume of the cluster spec: it names none", func(t *testing.T) { testContinuedWhileAReplicaIsSilent(t, seedRF3PlacementForServers) })
}

func testContinuedWhileAReplicaIsSilent(t *testing.T, seed func(t *testing.T, h *Host, volumeID, r1Server, r2Server, r3Server string)) {
	h := newBootGraceMaster(t, Config{})
	defer closeTestMaster(t, h)
	seed(t, h, "vol-rf3", "node-a", "node-b", "node-c")
	before := waitAuthorityLine(t, h.Publisher(), "vol-rf3")
	p := answersForItself(t, h)
	good := p.own
	tick := func() int {
		t.Helper()
		res, err := h.RunLifecycleProductTick()
		if err != nil || res.PromotionProbes != 1 {
			t.Fatalf("%+v, %v; want one round, of a volume with a silent replica", res, err)
		}
		return res.PublishedAsks - 1 // one is the snapshot itself
	}
	for _, c := range []struct {
		name string
		mut  func(r1 *rf3Slot)
	}{
		{"it does not answer", func(*rf3Slot) { p.currentUnknown = true }},
		{"it answers for another store", func(*rf3Slot) { p.own.StoreID = storeID(0xEE) }},
		{"it is not reachable, and no replica is ready", func(r1 *rf3Slot) { r1.reachable, p.alone = false, true }},
		{"it is not eligible, and no replica is ready", func(r1 *rf3Slot) { r1.eligible, p.alone = false, true }},
		{"it is withdrawn, and no replica is ready", func(r1 *rf3Slot) { r1.withdrawn, p.alone = true, true }},
	} {
		p.currentUnknown, p.own, p.alone = false, good, false
		r1 := restarting
		c.mut(&r1)
		ingestRF3Incarnations(t, h, r1, readySlot("r2-a"), silent)
		if asks := tick(); asks != 0 {
			t.Fatalf("%s: %d asks; want none", c.name, asks)
		}
	}
	p.currentUnknown, p.own, p.alone = false, good, false
	ingestRF3Incarnations(t, h, restarting, readySlot("r2-a"), silent)
	if asks := tick(); asks != 1 {
		t.Fatalf("%d asks; want r1-b continued", asks)
	}
	line := waitLossLine(t, h.Publisher(), "vol-rf3", func(l authority.AuthorityBasis) bool { return l != before })
	if line.ReplicaID != "r1" || line.Epoch != 2 || line.Incarnation != "r1-b" || line.DataAddr != before.DataAddr || line.CtrlAddr != before.CtrlAddr {
		t.Fatalf("the line after the restart: %+v; want r1@2 for the process r1-b", line)
	}
	if asks := tick(); asks != 0 {
		t.Fatalf("the tick after it asked %d more times", asks)
	}
}

// A master that starts while a replica is away never had a snapshot of the
// volume. It learns from the placement which server to ask for the primary.
func TestARestartedPrimaryIsContinuedByAMasterStartedWhileAReplicaIsSilent(t *testing.T) {
	h := newBootGraceMaster(t, Config{})
	defer closeTestMaster(t, h)
	h.probeSlots.mu.Lock()
	h.probeSlots.m = nil // as in a new process
	h.probeSlots.mu.Unlock()
	h.SetPromotionEvidenceProvider(h.NewRoundPromotionEvidenceProvider("sync_quorum", nil))
	for _, server := range []string{"node-a", "node-b"} {
		roundNode(t, h.probeHub, server, func(m *control.ProbeRound) *control.ProbeAnswer {
			a := readyAnswer(server)(m)
			a.ReplicaReady, a.AckProfile = m.GetReplicaId() != "r1", "sync_quorum"
			return a
		})
	}
	ingestRF3Incarnations(t, h, restarting, readySlot("r2-a"), silent)
	if res, err := h.RunLifecycleProductTick(); err != nil || res.PromotionProbes != 1 || res.PublishedAsks != 2 { // one is the snapshot itself
		t.Fatalf("%+v, %v; want r1-b continued", res, err)
	}
	line := waitLossLine(t, h.Publisher(), "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Epoch != 1 })
	if line.ReplicaID != "r1" || line.Epoch != 2 || line.Incarnation != "r1-b" {
		t.Fatalf("the line after the restart: %+v; want r1@2 for the process r1-b", line)
	}
}

// A replica that takes over now goes before the restarted primary. Where none
// does, that primary is continued, whatever the reason.
func TestARestartedPrimaryIsContinuedUnlessAReplicaTakesOver(t *testing.T) {
	for _, c := range []struct {
		name    string
		edit    func(*ownProbe)
		expired bool   // its boot grace is over
		want    string // the primary at epoch 2; "" if the line stays
		fences  int
		spec    bool                   // a volume of the cluster spec: its placement names no addresses
		r2      *authority.Observation // its only report, if not the usual one
	}{
		{name: "best effort: no replica takes over by itself", edit: func(p *ownProbe) { p.profile = "best_effort" }, expired: true, want: "r1"},
		{name: "no replica is ready", edit: func(p *ownProbe) { p.alone = true }, expired: true, want: "r1"},
		{name: "a replica is ready, in the boot grace", want: "r1"},
		{name: "a replica is ready, after the boot grace", expired: true, want: "r2", fences: 1},
		{name: "a replica is ready, after the boot grace, of a volume of the cluster spec", expired: true, want: "r2", fences: 1, spec: true},
		{name: "the replica that would take over is reported by another server", expired: true, want: "r1", fences: 1, spec: true, r2: reportOfR2("node-d", func(*authority.SlotFact) {})},
		{name: "it is not reachable, and no peer is left for an acknowledgement", expired: true, fences: 1, spec: true, r2: reportOfR2("node-b", func(s *authority.SlotFact) { s.Reachable = false })},
		{name: "it is not eligible", expired: true, want: "r1", fences: 1, spec: true, r2: reportOfR2("node-b", func(s *authority.SlotFact) { s.Eligible = false })},
		{name: "it is withdrawn", expired: true, want: "r1", fences: 1, spec: true, r2: reportOfR2("node-b", func(s *authority.SlotFact) { s.Withdrawn = true })},
		{name: "it reports no address", expired: true, want: "r1", fences: 1, spec: true, r2: reportOfR2("node-b", func(s *authority.SlotFact) { s.CtrlAddr = "" })},
		{name: "it does not report that it can be the primary", expired: true, want: "r1", fences: 1, spec: true, r2: reportOfR2("node-b", func(s *authority.SlotFact) { s.ReadyForPrimary = false })},
		{name: "it does not answer the fencing round", edit: func(p *ownProbe) { p.fenceSilent = true }, expired: true, want: "r1", fences: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: 300 * time.Millisecond}})
			defer closeTestMaster(t, h)
			p := answersForItself(t, h)
			if c.spec {
				seedRF3PlacementForServers(t, h, "vol-rf3", "node-a", "node-b", "node-c")
			}
			if c.expired { // its start is seen, and it does not answer yet
				p.currentUnknown = true
				r2 := readySlot("r2-a")
				r2.skip = c.r2 != nil
				ingestRF3Incarnations(t, h, restarting, r2, silent)
				if res, err := h.RunLifecycleProductTick(); err != nil || res.PromotionProbes != 1 {
					t.Fatalf("%+v, %v; want one promotion probe", res, err)
				}
				ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
				defer cancel()
				if err := waits.Poll(ctx, "the end of the boot grace", 5*time.Millisecond, func(context.Context) (bool, error) {
					return !h.primaryBootGraceHoldsNow("vol-rf3", "r1"), nil
				}); err != nil {
					t.Fatal(err)
				}
				p.currentUnknown = false
			}
			if c.edit != nil {
				c.edit(p)
			}
			if c.r2 == nil {
				unsupportedTick(t, h, restarting)
			} else {
				ingestRF3Incarnations(t, h, restarting, silent, silent)
				c.r2.ObservedAt = time.Now().UTC()
				if err := ingestV11(h, *c.r2); err != nil {
					t.Fatal(err)
				}
				res, err := h.RunLifecycleProductTick()
				if err != nil || res.PromotionProbes != 1 {
					t.Fatalf("%+v, %v; want one promotion probe", res, err)
				}
				if c.want == "" {
					if line := waitAuthorityLine(t, h.Publisher(), "vol-rf3"); res.PublishedAsks != 1 || line.Epoch != 1 || p.fenceCalls != c.fences { // one is the snapshot itself
						t.Fatalf("%+v, line %+v after %d fencing rounds; want no ask after %d", res, line, p.fenceCalls, c.fences)
					}
					if !h.pendingFence("vol-rf3", 1) {
						t.Fatal("the fencing round is forgotten: the replicas refuse epoch 1 now")
					}
					return
				}
			}
			line := waitLossLine(t, h.Publisher(), "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Epoch != 1 })
			addr := map[string]string{"r1": "127.0.0.1:19101", "r2": "127.0.0.1:19201"}[c.want]
			if line.ReplicaID != c.want || line.Epoch != 2 || c.want == "r1" && line.Incarnation != "r1-b" || line.DataAddr != addr || p.fenceCalls != c.fences {
				t.Fatalf("line %+v after %d fencing rounds; want %s@2 at %s after %d", line, p.fenceCalls, c.want, addr, c.fences)
			}
		})
	}
}

func reportOfR2(server string, edit func(*authority.SlotFact)) *authority.Observation {
	slot := authority.SlotFact{VolumeID: "vol-rf3", ReplicaID: "r2", DataAddr: "127.0.0.1:19201", CtrlAddr: "127.0.0.1:19202", Reachable: true, ReadyForPrimary: true, Eligible: true, Incarnation: "r2-a"}
	edit(&slot)
	return &authority.Observation{ServerID: server, Server: authority.ServerFact{Reachable: true, Eligible: true}, Slots: []authority.SlotFact{slot}}
}

// The line names the peers that report. A primary counts its acknowledgements
// over those, so it is continued only if they are enough for its profile.
func TestARestartedPrimaryIsNotContinuedWithoutEnoughPeers(t *testing.T) {
	for _, c := range []struct {
		profile   string
		r2        rf3Slot
		continued bool
	}{
		{"sync-quorum", readySlot("r2-a"), true},
		{"sync-quorum", silent, false},
		{"sync-all", readySlot("r2-a"), false},
		{"best-effort", silent, true},
	} {
		h := newBootGraceMaster(t, Config{})
		p := answersForItself(t, h)
		p.profile, p.alone = c.profile, true
		ingestRF3Incarnations(t, h, restarting, c.r2, silent)
		res, err := h.RunLifecycleProductTick()
		if want := map[bool]int{false: 1, true: 2}[c.continued]; err != nil || res.PromotionProbes != 1 || res.PublishedAsks != want { // one is the snapshot itself
			t.Errorf("%s, r2 silent %t: %+v, %v; want continued %t", c.profile, c.r2.skip, res, err, c.continued)
		}
		closeTestMaster(t, h)
	}
	for _, c := range []struct {
		profile      string
		peers, needs int
	}{{"sync_quorum", 1, 1}, {"sync_quorum", 2, 1}, {"sync_quorum", 4, 3}, {"sync_all", 2, 2}, {"best_effort", 2, 0}, {"", 2, 3}} {
		for fresh := 0; fresh <= c.peers; fresh++ {
			if got := enoughPeers(c.profile, c.peers, fresh); got != (fresh >= c.needs) {
				t.Errorf("%s: %d of %d peers are enough: %t; want %d", c.profile, fresh, c.peers, got, c.needs)
			}
		}
	}
}

// A process that claims the primary's replica on a server the volume is not
// placed on does not get the line.
func TestAPrimaryClaimedOnAnotherServerIsNotContinued(t *testing.T) {
	h := newBootGraceMaster(t, Config{})
	defer closeTestMaster(t, h)
	answersForItself(t, h)
	before := waitAuthorityLine(t, h.Publisher(), "vol-rf3")
	ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), silent)
	if err := ingestV11(h, authority.Observation{
		ServerID: "node-d", ObservedAt: time.Now().UTC(), Server: authority.ServerFact{Reachable: true, Eligible: true},
		Slots: []authority.SlotFact{{VolumeID: "vol-rf3", ReplicaID: "r1", DataAddr: before.DataAddr, CtrlAddr: before.CtrlAddr, Reachable: true, Eligible: true, Incarnation: "r1-elsewhere"}},
	}); err != nil {
		t.Fatal(err)
	}
	if res, err := h.RunLifecycleProductTick(); err != nil || res.PromotionProbes != 1 || res.PublishedAsks != 1 {
		t.Fatalf("%+v, %v; want one round and no ask but the snapshot", res, err)
	}
}

// restartedRF3 is an RF3 snapshot whose primary r1, its line at epoch 1 issued
// for the process a, is reported by the process b at other addresses.
func restartedRF3() authority.ClusterSnapshot {
	snap := rf3DeadPrimary()
	vol := &snap.Volumes[0]
	vol.Authority.Incarnation = "a"
	r1 := &vol.Slots[0]
	r1.Reachable, r1.ReadyForPrimary, r1.Incarnation, r1.DataAddr, r1.CtrlAddr = true, true, "b", "d-new", "c-new"
	return snap
}

// newestReport gives h an observation store whose newest report of a replica
// of vol-rf3 is slot, on a server with the facts of server.
func newestReport(t *testing.T, h *Host, slot authority.ReplicaCandidate, server authority.ServerObservation) {
	t.Helper()
	h.obs = authority.NewObservationHost(authority.ObservationHostConfig{Freshness: h.cfg.Freshness})
	if err := h.obs.Store().Ingest(authority.Observation{
		ServerID: slot.ServerID, ObservedAt: time.Now(), Server: authority.ServerFact{Reachable: server.Reachable, Eligible: server.Eligible},
		Slots: []authority.SlotFact{{VolumeID: "vol-rf3", ReplicaID: slot.ReplicaID, DataAddr: slot.DataAddr, CtrlAddr: slot.CtrlAddr,
			Reachable: slot.Reachable, ReadyForPrimary: slot.ReadyForPrimary, Eligible: slot.Eligible, Withdrawn: slot.Withdrawn, Incarnation: slot.Incarnation}},
	}); err != nil {
		t.Fatal(err)
	}
}

// The gate alone, over one snapshot: whom it continues, and which slot it
// leaves to the controller. Its ask does not pass the controller, so a report
// newer than the snapshot counts here.
func TestPromotionGate_ARestartedPrimary(t *testing.T) {
	survivor := func(ready bool) []PromotionCandidateEvidence {
		return []PromotionCandidateEvidence{
			{ReplicaID: "r2", Ready: ready, DurableLSN: 80, LastDataEpoch: 1, LastDataFirstLSN: 1, TableValid: true},
			{ReplicaID: "r3", Ready: ready, DurableLSN: 64, LastDataEpoch: 1, LastDataFirstLSN: 1, TableValid: true}}
	}
	own := PromotionCandidateEvidence{ReplicaID: "r1", DurableLSN: 64, LastDataEpoch: 1, LastDataFirstLSN: 1, StoreID: storage.StoreID{7}, TableValid: true}
	for _, c := range []struct {
		name              string
		noProber          bool
		survivorsReady    bool
		edit              func(vol *authority.VolumeTopologySnapshot)
		server            func(s1 *authority.ServerObservation)
		newest            func(r1 *authority.ReplicaCandidate) // the report since the snapshot
		marked, continued bool
	}{
		{name: "nobody can replace it: continued", marked: true, continued: true},
		{name: "it is not ready and nobody can replace it: continued", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].ReadyForPrimary = false }, marked: true, continued: true},
		{name: "no survivor is acceptable: continued", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[1].Reachable, v.Slots[2].Reachable = false, false }, marked: true, continued: true},
		{name: "its first report is newer than the snapshot: continued",
			edit: func(v *authority.VolumeTopologySnapshot) {
				v.Slots[0] = authority.ReplicaCandidate{ReplicaID: "r1", ServerID: v.Slots[0].ServerID, Unheard: true}
			},
			newest: func(r1 *authority.ReplicaCandidate) { *r1 = restartedRF3().Volumes[0].Slots[0] }, marked: true, continued: true},
		{name: "a survivor replaces it", survivorsReady: true},
		{name: "it is withdrawn", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].Withdrawn = true }, marked: true},
		{name: "it is not reachable", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].Reachable = false }, marked: true},
		{name: "it is not eligible", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].Eligible = false }, marked: true},
		{name: "its server is not reachable", server: func(s *authority.ServerObservation) { s.Reachable = false }, marked: true},
		{name: "its server is not eligible", server: func(s *authority.ServerObservation) { s.Eligible = false }, marked: true},
		{name: "it is withdrawn since the snapshot", newest: func(r1 *authority.ReplicaCandidate) { r1.Withdrawn = true }, marked: true},
		{name: "it is not reachable since the snapshot", newest: func(r1 *authority.ReplicaCandidate) { r1.Reachable = false }, marked: true},
		{name: "it is not eligible since the snapshot", newest: func(r1 *authority.ReplicaCandidate) { r1.Eligible = false }, marked: true},
		{name: "it restarted again since the snapshot", newest: func(r1 *authority.ReplicaCandidate) { r1.Incarnation = "c" }, marked: true},
		{name: "another server reports it since the snapshot", newest: func(r1 *authority.ReplicaCandidate) { r1.ServerID = "s4" }, marked: true},
		{name: "its report has expired", newest: func(r1 *authority.ReplicaCandidate) { r1.ReplicaID = "r9" }, marked: true},
		{name: "the same process", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].Incarnation = "a" }},
		{name: "the line names no process", edit: func(v *authority.VolumeTopologySnapshot) { v.Authority.Incarnation = "" }},
		{name: "the report names no process", edit: func(v *authority.VolumeTopologySnapshot) { v.Slots[0].Incarnation = "" }},
		{name: "the round fails: the next tick has another", noProber: true, marked: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, buf := lossMaster(t, &fenceProbe{
				plain:  PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, CurrentKnown: true, Current: own, Candidates: survivor(c.survivorsReady)},
				fenced: fenceObeyed,
				heal:   PromotionProbeResult{CurrentKnown: true, Current: own},
			})
			if c.noProber {
				h.SetPromotionEvidenceProvider(nil)
			}
			snap := restartedRF3()
			vol := &snap.Volumes[0]
			if c.edit != nil {
				c.edit(vol)
			}
			if c.server != nil {
				c.server(&snap.Servers[0])
			}
			r1 := vol.Slots[0]
			if c.newest != nil {
				c.newest(&r1)
			}
			newestReport(t, h, r1, snap.Servers[0])
			_, _, asks := h.applyPromotionEvidenceGate(&snap)
			continued := len(asks) == 1 && asks[0].ReplicaID == "r1"
			if vol.Slots[0].ReissuedByGate != c.marked || continued != c.continued || !continued && !c.survivorsReady && len(asks) != 0 {
				t.Fatalf("marked %t, asks %+v; want marked %t, continued %t\n%s", vol.Slots[0].ReissuedByGate, asks, c.marked, c.continued, buf.String())
			}
			if c.continued {
				want := authority.AssignmentAsk{VolumeID: "vol-rf3", ReplicaID: "r1", DataAddr: "d-new", CtrlAddr: "c-new", Intent: authority.IntentReassign, Incarnation: "b",
					Evidence: adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion, DurableLSN: 64, DataEpoch: 1, DataFirstLSN: 1, StoreID: own.StoreID, FencedEpoch: 2, Basis: adapter.BasisHeal}}
				if asks[0] != want {
					t.Fatalf("ask %+v; want %+v", asks[0], want)
				}
			}
			if got := allowedSlots(snap); len(got) != 0 != c.survivorsReady {
				t.Fatalf("allowed targets %v; want some: %t", got, c.survivorsReady)
			}
		})
	}
}

// A fencing round that published nothing is followed by one ask for the primary
// at the next epoch. A restarted primary is asked for by its process and at the
// addresses it is back at, or the line would name neither, and one more restart
// would find a line that does not tell which process wrote its epoch.
func TestPromotionGate_AfterAFailedFenceThePrimaryIsAskedForOnce(t *testing.T) {
	const remembered, byTheFloors, thisTick = "remembered", "by the floors of the survivors", "in this tick"
	for _, round := range []string{remembered, byTheFloors, thisTick} {
		for _, process := range []string{"a", "b"} { // the line is for a
			own := PromotionCandidateEvidence{ReplicaID: "r1", Ready: true, DurableLSN: 64, LastDataEpoch: 1, LastDataFirstLSN: 1, StoreID: storage.StoreID{7}, TableValid: true}
			survivor := func(id string) PromotionCandidateEvidence {
				return PromotionCandidateEvidence{ReplicaID: id, Floor: 2, DurableLSN: 64, LastDataEpoch: 1, LastDataFirstLSN: 1, TableValid: true}
			}
			p := &fenceProbe{
				plain:  PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, CurrentKnown: true, Current: own, Candidates: []PromotionCandidateEvidence{survivor("r2")}},
				fenced: fencedAs(),
				heal:   PromotionProbeResult{CurrentKnown: true, Current: own},
			}
			h, buf := lossMaster(t, p)
			switch round {
			case remembered:
				h.noteFencePending("vol-rf3", 2)
			case thisTick: // they could replace it, and none answers the fence
				p.plain.Current.Ready = false
				p.plain.Candidates = append(p.plain.Candidates, survivor("r3"))
				for i := range p.plain.Candidates {
					p.plain.Candidates[i].Ready = true
				}
			}
			snap := restartedRF3()
			r1 := &snap.Volumes[0].Slots[0]
			r1.Incarnation = process
			newestReport(t, h, *r1, snap.Servers[0])
			_, _, asks := h.applyPromotionEvidenceGate(&snap)
			restarted, addr, asked := process == "b", "d-r1", ""
			if restarted {
				addr, asked = "d-new", "b"
			}
			if len(asks) != 1 || asks[0].ReplicaID != "r1" || asks[0].Evidence.FencedEpoch != 2 || asks[0].DataAddr != addr || asks[0].Incarnation != asked || r1.ReissuedByGate != restarted {
				t.Fatalf("the round %s, reported by the process %s: marked %t, asks %+v; want r1 at 2 once, at %s for the process %q, marked only when it restarted\n%s", round, process, r1.ReissuedByGate, asks, addr, asked, buf.String())
			}
			if (round == thisTick) != (len(p.survivors) != 0) {
				t.Fatalf("the round %s: this tick fenced %v", round, p.survivors)
			}
		}
	}
}

// The master's observation host feeds the same controller with snapshots that
// do not pass the gate. For a volume of the product loop it leaves the
// restarted primary to the gate; another volume it has refreshed as before.
func TestTheObservationHostLeavesARestartedPrimaryToTheGate(t *testing.T) {
	for _, c := range []struct {
		name string
		loop bool
		r3   string // the source of its slot in the placement; none: no placement
		left bool   // to the gate; else refreshed in its epoch
	}{
		{"a volume of the product loop", true, lifecycle.PlacementSourceExistingReplica, true},
		{"no product loop", false, lifecycle.PlacementSourceExistingReplica, false},
		{"no placement", true, "", false},
		{"a replica of the placement is still to be created", true, lifecycle.PlacementSourceBlankPool, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := startLoopbackMaster(t, Config{LifecycleProductLoop: c.loop,
				Freshness: authority.FreshnessConfig{FreshnessWindow: time.Hour, PendingGrace: time.Millisecond},
				Topology: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "vol-rf3", Slots: []authority.ExpectedSlot{
					{ReplicaID: "r1", ServerID: "node-a"}, {ReplicaID: "r2", ServerID: "node-b"}, {ReplicaID: "r3", ServerID: "node-c"}}}}}})
			defer closeTestMaster(t, h)
			ensureProductVolume(t, h, "vol-rf3", 3)
			if c.r3 != "" {
				seedRF3PlacementForServersWithAddrs(t, h, "vol-rf3", "node-a", "node-b", "node-c")
				p, _ := h.Lifecycle().Placements.GetPlacement("vol-rf3")
				plan := lifecycle.PlacementPlan{VolumeID: p.VolumeID, DesiredRF: p.DesiredRF}
				for _, s := range p.Slots {
					plan.Candidates = append(plan.Candidates, lifecycle.PlacementCandidate{VolumeID: p.VolumeID, ServerID: s.ServerID, ReplicaID: s.ReplicaID, PoolID: "pool-a", Source: s.Source, DataAddr: s.DataAddr, CtrlAddr: s.CtrlAddr})
				}
				if r3 := &plan.Candidates[2]; r3.Source != c.r3 {
					r3.Source, r3.ReplicaID = c.r3, ""
				}
				if _, err := h.Lifecycle().Placements.ApplyPlan(plan); err != nil {
					t.Fatal(err)
				}
			}
			ingestRF3Incarnations(t, h, readySlot("r1-a"), readySlot("r2-a"), readySlot("r3-a"))
			before := waitAuthorityLine(t, h.Publisher(), "vol-rf3")
			ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "the outcome for the running process", 2*time.Millisecond, func(context.Context) (bool, error) {
				return h.Controller().LastOutcome("vol-rf3") == "no ask: the current primary is acceptable", nil
			}); err != nil {
				t.Fatalf("%v: outcome %q", err, h.Controller().LastOutcome("vol-rf3"))
			}
			ingestRF3Incarnations(t, h, readySlot("r1-b"), readySlot("r2-a"), readySlot("r3-a"))
			if err := waits.Poll(ctx, "the controller's outcome", 2*time.Millisecond, func(context.Context) (bool, error) {
				if c.left {
					return h.Controller().LastOutcome("vol-rf3") == leftToTheGate, nil
				}
				line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3")
				return line != before, nil
			}); err != nil {
				t.Fatalf("%v: outcome %q, line %+v", err, h.Controller().LastOutcome("vol-rf3"), before)
			}
			want := before
			if !c.left {
				want.Incarnation, want.EndpointVersion = "r1-b", before.EndpointVersion+1
			}
			if line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3"); line != want {
				t.Fatalf("line %+v; want %+v", line, want)
			}
		})
	}
}

// The product loop takes no volume that the filer does not have yet
// (readyPlacements), so the gate does not continue its primary.
func TestARestartedPrimaryIsLeftToTheGateOnlyOnceItsVolumeIsReady(t *testing.T) {
	h := startLoopbackMaster(t, Config{LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume})
	defer closeTestMaster(t, h)
	seedRF3PlacementForServersWithAddrs(t, h, "vol-rf3", "node-a", "node-b", "node-c")
	marked := func() bool {
		snap := restartedRF3()
		h.leaveRestartsToGate(&snap)
		return snap.Volumes[0].Slots[0].LeftToGate
	}
	if marked() {
		t.Fatal("left to the gate, which does not see the volume")
	}
	rec, _ := h.Lifecycle().Volumes.GetVolume("vol-rf3")
	if _, err := h.Lifecycle().Volumes.MarkStoreReady("vol-rf3", rec.Spec.LayoutID); err != nil {
		t.Fatal(err)
	}
	if !marked() {
		t.Fatal("left to the controller, which refreshes it in the old epoch")
	}
}
