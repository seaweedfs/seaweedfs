package master

import (
	"context"
	"fmt"
	"log"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
)

// stampFacts gives every slot of snap its process incarnation ("<replica>-a")
// and the observation time at.
func stampFacts(snap *authority.ClusterSnapshot, at time.Time) {
	for vi := range snap.Volumes {
		for si := range snap.Volumes[vi].Slots {
			s := &snap.Volumes[vi].Slots[si]
			s.Incarnation, s.ObservedAt = s.ReplicaID+"-a", at
		}
	}
}

// The gate's snapshot is taken before its (remote) probes and submitted
// after them; the background observation host shares the controller and
// may submit newer facts in between. A fenced replace survives newer facts
// that do not touch what the decision depends on: survivors heartbeating
// with the same process, or a survivor the round neither picked nor
// counted restarting. It is dropped when a fact it depends on is newer:
// the replaced primary reported again, or a new process of the target or
// of a member the round counted (its evidence came from a process that no
// longer exists); the next tick probes again.
func TestAFencedReplaceSurvivesNewerFactsItDoesNotDependOn(t *testing.T) {
	t1 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2 := t1.Add(500 * time.Millisecond)
	// syncAll counts r2 alone (RF3 sync_all needs one fenced survivor): r3
	// answers the round without taking its floor, so it is not counted.
	syncAllPlain := lossPlain
	syncAllPlain.AckProfile = "sync_all"
	syncAllFenced := fencedAs(
		PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true},
		PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 10, Floor: 1, TableValid: true})
	const kept = `decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`
	const dropped = `decision=replace\(fenced_at=2\) controller: no ask: superseded slot facts`
	for _, c := range []struct {
		name      string
		plain     PromotionProbeResult
		fenced    func(authority.AuthorityBasis, []PromotionCandidateEvidence) (PromotionProbeResult, error)
		newer     []string // the replicas whose facts the intervening intake has at t2
		restarted []string // of those, the ones reporting a new process
		want      string
	}{
		{"newer survivor facts: still a failover", lossPlain, lossFenced, []string{"r2", "r3"}, nil, kept},
		{"the replaced primary reported again: dropped", lossPlain, lossFenced, []string{"r1"}, nil, dropped},
		{"a new process of the target: dropped", syncAllPlain, syncAllFenced, []string{"r2"}, []string{"r2"}, dropped},
		{"a new process of a counted member: dropped", lossPlain, lossFenced, []string{"r2", "r3"}, []string{"r2", "r3"}, dropped},
		{"a new process of an uncounted survivor: still a failover", syncAllPlain, syncAllFenced, []string{"r3"}, []string{"r3"}, `decision=replace\(fenced_at=2\) controller: enqueued Reassign r2 \(failover\)`},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
			stop() // the enqueued ask stays queued: the outcome is the controller's alone
			h, buf := lossMaster(t, &fenceProbe{plain: c.plain, fenced: c.fenced})
			h.ctrl = ctrl
			line, _ := pub.VolumeAuthorityLine("vol-rf3")
			gated := lossTicks(h) // facts read before the probe
			gated.Volumes[0].Authority = line
			stampFacts(&gated, t1)
			if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, "decision=replace(fenced_at=2)") {
				t.Fatalf("fixture: gate line %q; want a fenced replace", l)
			}
			// The background intake during the probe: the same flags, newer.
			bg := silentPrimary()
			bg.Volumes[0].Authority = line
			stampFacts(&bg, t1)
			for si := range bg.Volumes[0].Slots {
				s := &bg.Volumes[0].Slots[si]
				if slices.Contains(c.newer, s.ReplicaID) {
					s.ObservedAt = t2
				}
				if slices.Contains(c.restarted, s.ReplicaID) {
					s.Incarnation = s.ReplicaID + "-b"
				}
			}
			if err := ctrl.SubmitClusterSnapshot(bg); err != nil {
				t.Fatal(err)
			}
			outcomes, err := ctrl.SubmitObservedStateOutcomes(gated, authority.SupportabilityReport{})
			if err != nil {
				t.Fatal(err)
			}
			h.reportReplaces("", nil, outcomes)
			if !regexp.MustCompile(c.want).MatchString(buf.String()) {
				t.Fatalf("no line matching %q:\n%s", c.want, buf.String())
			}
		})
	}
}

// A member the fencing round counted that is not the target carries no
// promotion evidence: only its FenceCounted marker says the decision
// depends on its process. RF3 sync_quorum counts both survivors at floor
// 2; r2 holds the highest end (10) and is the target, r3 (end 5) is
// counted only. A new process of r3 alone drops the decision. Control
// (the marker's mutant): the same snapshot with r3's marker cleared is
// decided, so the drop comes from the marker.
func TestANewProcessOfACountedOnlyMemberDropsTheFencedReplace(t *testing.T) {
	t1 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2 := t1.Add(500 * time.Millisecond)
	plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
		{ReplicaID: "r2", Ready: true, DurableLSN: 10},
		{ReplicaID: "r3", Ready: true, DurableLSN: 5},
	}}
	fenced := fencedAs(
		PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true},
		PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 5, Floor: 2, TableValid: true})
	for _, c := range []struct {
		name        string
		clearMarker bool
		want        string
	}{
		{"a new process of r3: dropped", false, `decision=replace\(fenced_at=2\) controller: no ask: superseded slot facts`},
		{"control, r3's marker cleared: decided", true, `decision=replace\(fenced_at=2\) controller: enqueued Reassign r2 \(failover\)`},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
			stop()
			h, buf := lossMaster(t, &fenceProbe{plain: plain, fenced: fenced})
			h.ctrl = ctrl
			line, _ := pub.VolumeAuthorityLine("vol-rf3")
			gated := lossTicks(h)
			gated.Volumes[0].Authority = line
			stampFacts(&gated, t1)
			r2, r3 := gated.Volumes[0].Slots[1], &gated.Volumes[0].Slots[2]
			if r2.ReplicaID != "r2" || !r2.FenceCounted || r2.PromotionEvidence.Kind == 0 {
				t.Fatalf("fixture: r2 %+v; want the counted target with promotion evidence", r2)
			}
			if r3.ReplicaID != "r3" || !r3.FenceCounted || r3.PromotionEvidence != (adapter.PrimaryEvidence{}) {
				t.Fatalf("fixture: r3 %+v; want counted, without promotion evidence", *r3)
			}
			if c.clearMarker {
				r3.FenceCounted = false
			}
			bg := silentPrimary()
			bg.Volumes[0].Authority = line
			stampFacts(&bg, t1)
			bg.Volumes[0].Slots[2].ObservedAt, bg.Volumes[0].Slots[2].Incarnation = t2, "r3-b"
			if err := ctrl.SubmitClusterSnapshot(bg); err != nil {
				t.Fatal(err)
			}
			outcomes, err := ctrl.SubmitObservedStateOutcomes(gated, authority.SupportabilityReport{})
			if err != nil {
				t.Fatal(err)
			}
			h.reportReplaces("", nil, outcomes)
			if !regexp.MustCompile(c.want).MatchString(buf.String()) {
				t.Fatalf("no line matching %q:\n%s", c.want, buf.String())
			}
		})
	}
}

// cleanupTB is the part of testing.TB that startHeld needs.
type cleanupTB interface{ Cleanup(func()) }

// heldExit stops the test binary when a held call outlives its join bound
// (a variable so the harness test can observe it).
var heldExit = func(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(1)
}

// startHeld runs call on its own goroutine. Before the call starts it
// registers a cleanup that releases the hold (once) and joins the call
// within limit; registered after the fixture's own cleanups, it runs before
// them, so the call never outlives the fixture. A call that does not end
// within limit after the release stops the test binary. The returned
// channel carries the call's error.
func startHeld(tb cleanupTB, release func(), call func() error, limit time.Duration) (<-chan error, func()) {
	var once sync.Once
	rel := func() { once.Do(release) }
	done := make(chan error, 1)
	finished := make(chan struct{})
	tb.Cleanup(func() {
		rel()
		select {
		case <-finished:
		case <-time.After(limit):
			heldExit(fmt.Sprintf("held call did not end within %v of its release", limit))
		}
	})
	go func() {
		done <- call()
		close(finished)
	}()
	return done, rel
}

// within receives from ch within limit, or fails the test.
func within[T any](t *testing.T, ch <-chan T, limit time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(limit):
		t.Fatalf("%s: nothing within %v", what, limit)
		panic("unreachable")
	}
}

type fakeCleanups struct {
	mu  sync.Mutex
	fns []func()
}

func (f *fakeCleanups) Cleanup(fn func()) { f.mu.Lock(); f.fns = append(f.fns, fn); f.mu.Unlock() }

// run runs the cleanups last-registered first, as testing does.
func (f *fakeCleanups) run() {
	for i := len(f.fns) - 1; i >= 0; i-- {
		f.fns[i]()
	}
}

// The held-call harness: a test that fails before releasing still releases
// and joins the call before the fixture's cleanup, and a call that never
// ends stops the binary before the fixture is cleaned up.
func TestAHeldCallIsReleasedAndJoinedBeforeTheFixtureCleanup(t *testing.T) {
	t.Run("an early failure: released, joined, then the fixture", func(t *testing.T) {
		var order []string
		var mu sync.Mutex
		note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
		f := &fakeCleanups{}
		f.Cleanup(func() { note("fixture") })
		hold := make(chan struct{})
		startHeld(f, func() { note("release"); close(hold) }, func() error { <-hold; note("call ended"); return nil }, time.Second)
		f.run() // the test failed before it released
		if got := strings.Join(order, ","); got != "release,call ended,fixture" {
			t.Fatalf("cleanup order %q", got)
		}
	})
	t.Run("a call that never ends: stopped before the fixture cleanup", func(t *testing.T) {
		// heldExit does not return (os.Exit in production): the mock unwinds
		// with a sentinel, so the cleanups after it, the fixture's, never run.
		type stopped struct{}
		saved := heldExit
		heldExit = func(string) { panic(stopped{}) }
		fixtureRan := false
		f := &fakeCleanups{}
		f.Cleanup(func() { fixtureRan = true })
		stuck := make(chan struct{})
		done, _ := startHeld(f, func() {}, func() error { <-stuck; return nil }, 20*time.Millisecond)
		var got any
		func() {
			defer func() { got = recover() }()
			f.run()
		}()
		// The test owns its call: release it and join it (bounded) before
		// restoring the helper state.
		close(stuck)
		joined := false
		select {
		case <-done:
			joined = true
		case <-time.After(5 * time.Second):
		}
		heldExit = saved
		if _, ok := got.(stopped); !ok {
			t.Fatalf("the failed join did not stop: recovered %v", got)
		}
		if fixtureRan {
			t.Fatal("the fixture cleanup ran after a failed join")
		}
		if !joined {
			t.Fatal("the test's own held call did not end after its release")
		}
	})
}

// The same through the production tick: a survivor heartbeat that the
// background observation host submits while the gate's probe is in flight
// does not keep the volume on a primary the gate replaced.
func TestAProductTickReplaceSurvivesASurvivorHeartbeatDuringTheProbe(t *testing.T) {
	buf := &lockedBuffer{}
	h := newBootGraceMaster(t, Config{Logger: log.New(buf, "", 0)})
	t.Cleanup(func() { closeTestMaster(t, h) }) // after the held tick is joined
	p := probeOf(t, h)
	ineligible := restarting
	ineligible.eligible = false
	ingestRF3Incarnations(t, h, ineligible, readySlot("r2-a"), readySlot("r3-a"))
	p.holdNext()
	p.mu.Lock()
	entered, hold := p.entered, p.release
	p.mu.Unlock()
	done, release := startHeld(t, func() { close(hold) }, func() error { _, err := h.RunLifecycleProductTick(); return err }, 10*time.Second)
	within(t, entered, 5*time.Second, "the tick's probe") // the tick's snapshot is taken
	time.Sleep(2 * time.Millisecond)
	ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), readySlot("r3-a"))
	topo, ok := acceptedTopologyFromPlacementIntents(h.Lifecycle().Placements.ListPlacements())
	if !ok {
		t.Fatal("no accepted topology from placements")
	}
	bg := authority.BuildSnapshot(h.obs.Store().Snapshot(), topo, h.Publisher())
	if err := h.ctrl.SubmitObservedState(bg.Snapshot, bg.Report); err != nil {
		t.Fatal(err)
	}
	release()
	if err := within(t, done, 10*time.Second, "the product tick"); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	waitLogLine(t, buf, `promotion gate volume=vol-rf3 decision=replace\(fenced_at=2\) controller: `, 5*time.Second)
	if strings.Contains(buf.String(), "controller: no ask: superseded slot facts") {
		t.Fatalf("the survivor heartbeat dropped the gate's replace:\n%s", buf.String())
	}
	expectFailoverToR2(t, h, "fenced survivors")
}

// A delayed ungated build (the background host's snapshot built before the
// tick, submitted after it) carries older survivor facts and no gate
// evidence; it reads the replaced primary as acceptable and decides
// nothing. It must not discard the fenced replace the tick queued.
func TestADelayedUngatedIntakeKeepsTheQueuedFencedReplace(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(400*time.Millisecond), t0.Add(800*time.Millisecond)
	ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
	stop() // the queued ask stays queued
	h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	h.ctrl = ctrl
	line, _ := pub.VolumeAuthorityLine("vol-rf3")
	gated := lossTicks(h)
	gated.Volumes[0].Authority = line
	stampFacts(&gated, t2)
	gated.Volumes[0].Slots[0].ObservedAt = t0 // the lost primary's last fact
	outcomes, err := ctrl.SubmitObservedStateOutcomes(gated, authority.SupportabilityReport{})
	if err != nil {
		t.Fatal(err)
	}
	h.reportReplaces("", nil, outcomes)
	if !regexp.MustCompile(`decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`).MatchString(buf.String()) {
		t.Fatalf("fixture: the tick did not queue the fenced replace:\n%s", buf.String())
	}
	delayed := silentPrimary()
	delayed.Volumes[0].Authority = line
	stampFacts(&delayed, t1)
	delayed.Volumes[0].Slots[0].ObservedAt = t0
	if err := ctrl.SubmitClusterSnapshot(delayed); err != nil {
		t.Fatal(err)
	}
	d, ok := ctrl.DesiredFor("vol-rf3")
	if !ok || d.Ask.Intent != authority.IntentReassign {
		t.Fatalf("the delayed ungated intake replaced the queued fenced replace (outcome %q, desired %+v %t)", ctrl.LastOutcome("vol-rf3"), d, ok)
	}
	if o := ctrl.LastOutcome("vol-rf3"); !strings.HasPrefix(o, "no ask: superseded slot facts, desired kept") {
		t.Fatalf("outcome %q; want the desired kept", o)
	}
	// The queued ask itself is still the fenced Reassign.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ask, err := ctrl.Next(ctx)
	if err != nil || ask.Intent != authority.IntentReassign || ask.ReplicaID == "r1" {
		t.Fatalf("queued ask %+v (%v); want the fenced Reassign", ask, err)
	}
}

// Control for the keep rule: it holds only for a behind intake. An
// ungated intake whose facts are all current is not behind, and it still
// decides the volume over a queued fenced replace (the fresh-ungated case,
// a bounded delay outside this rule).
func TestAnIntakeThatIsNotBehindStillReplacesTheQueuedFencedReplace(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2, t3 := t0.Add(800*time.Millisecond), t0.Add(1200*time.Millisecond)
	ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
	stop()
	h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	h.ctrl = ctrl
	line, _ := pub.VolumeAuthorityLine("vol-rf3")
	gated := lossTicks(h)
	gated.Volumes[0].Authority = line
	stampFacts(&gated, t2)
	gated.Volumes[0].Slots[0].ObservedAt = t0
	outcomes, err := ctrl.SubmitObservedStateOutcomes(gated, authority.SupportabilityReport{})
	if err != nil {
		t.Fatal(err)
	}
	h.reportReplaces("", nil, outcomes)
	if !regexp.MustCompile(`decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`).MatchString(buf.String()) {
		t.Fatalf("fixture: the tick did not queue the fenced replace:\n%s", buf.String())
	}
	fresh := silentPrimary()
	fresh.Volumes[0].Authority = line
	stampFacts(&fresh, t3)
	fresh.Volumes[0].Slots[0].ObservedAt = t0
	if err := ctrl.SubmitClusterSnapshot(fresh); err != nil {
		t.Fatal(err)
	}
	o := ctrl.LastOutcome("vol-rf3")
	if strings.Contains(o, "desired kept") || strings.Contains(o, "superseded") {
		t.Fatalf("outcome %q; an intake that is not behind must decide, not be kept back", o)
	}
	if d, ok := ctrl.DesiredFor("vol-rf3"); ok && d.Ask.Intent == authority.IntentReassign && d.Ask.ReplicaID != "r1" {
		t.Fatalf("desired %+v; want the current intake's ask, not the fenced Reassign", d)
	}
}

// Control for the keep rule: it guards only a desired ask backed by
// promotion evidence. A behind intake still replaces an ungated desired
// ask; here the gate's delayed fenced replace replaces a queued refresh.
func TestABehindIntakeStillReplacesADesiredAskWithoutEvidence(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(400*time.Millisecond), t0.Add(800*time.Millisecond)
	ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
	stop()
	h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	h.ctrl = ctrl
	line, _ := pub.VolumeAuthorityLine("vol-rf3")
	ungated := silentPrimary()
	ungated.Volumes[0].Authority = line
	stampFacts(&ungated, t2)
	ungated.Volumes[0].Slots[0].ObservedAt = t0
	if err := ctrl.SubmitClusterSnapshot(ungated); err != nil {
		t.Fatal(err)
	}
	if d, ok := ctrl.DesiredFor("vol-rf3"); !ok || d.Ask.Evidence.Kind != 0 {
		t.Fatalf("fixture: want an ungated desired ask queued (outcome %q, desired %+v %t)", ctrl.LastOutcome("vol-rf3"), d, ok)
	}
	behind := lossTicks(h)
	behind.Volumes[0].Authority = line
	stampFacts(&behind, t1)
	behind.Volumes[0].Slots[0].ObservedAt = t0
	outcomes, err := ctrl.SubmitObservedStateOutcomes(behind, authority.SupportabilityReport{})
	if err != nil {
		t.Fatal(err)
	}
	h.reportReplaces("", nil, outcomes)
	d, ok := ctrl.DesiredFor("vol-rf3")
	if !ok || d.Ask.Intent != authority.IntentReassign || d.Ask.ReplicaID == "r1" || d.Ask.Evidence.Kind == 0 {
		t.Fatalf("the behind intake did not replace the ungated desired ask (outcome %q, desired %+v %t):\n%s", ctrl.LastOutcome("vol-rf3"), d, ok, buf.String())
	}
}
