package authority

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func countingStore(t *testing.T, clk *fakeClock, window time.Duration) (*ObservationStore, *atomic.Int64) {
	t.Helper()
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: window}, clk.Now)
	var wakes atomic.Int64
	s.SetOnMutation(func() { wakes.Add(1) })
	return s, &wakes
}

func oneSlotObs(server string, at time.Time, slots ...SlotFact) Observation {
	return Observation{ServerID: server, ObservedAt: at, Server: ServerFact{Reachable: true, Eligible: true}, Slots: slots}
}

// A heartbeat that refreshes only timestamps (every volume process sends one
// every 2 s) wakes no rebuild; a changed slot, a new server, or a refresh of
// a volume two servers report does. On main every heartbeat woke a full
// rebuild.
func TestObservationStoreTimestampOnlyRefreshWakesNothing(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(start)
	s, wakes := countingStore(t, clk, 30*time.Second)
	const servers = 200
	for i := 0; i < servers; i++ {
		if err := s.Ingest(oneSlotObs(fmt.Sprintf("s%03d", i), start, healthySlot(fmt.Sprintf("v%03d", i), "r1"))); err != nil {
			t.Fatal(err)
		}
	}
	if wakes.Load() != servers {
		t.Fatalf("%d wakes for %d new servers", wakes.Load(), servers)
	}
	wakes.Store(0)
	clk.Advance(2 * time.Second)
	for round := 0; round < 3; round++ {
		for i := 0; i < 100; i++ {
			if err := s.Ingest(oneSlotObs(fmt.Sprintf("s%03d", i), clk.Now(), healthySlot(fmt.Sprintf("v%03d", i), "r1"))); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(2 * time.Second)
	}
	if n := wakes.Load(); n != 0 {
		t.Fatalf("300 timestamp-only heartbeats woke %d rebuilds, want 0", n)
	}
	changed := healthySlot("v007", "r1")
	changed.ReadyForPrimary = false
	if err := s.Ingest(oneSlotObs("s007", clk.Now(), changed)); err != nil {
		t.Fatal(err)
	}
	if n := wakes.Load(); n != 1 {
		t.Fatalf("a changed slot woke %d rebuilds, want 1", n)
	}
	// A volume two servers report: a refresh of either wakes.
	if err := s.Ingest(oneSlotObs("s900", clk.Now(), healthySlot("v008", "r2"))); err != nil {
		t.Fatal(err)
	}
	wakes.Store(0)
	if err := s.Ingest(oneSlotObs("s008", clk.Now(), healthySlot("v008", "r1"))); err != nil {
		t.Fatal(err)
	}
	if n := wakes.Load(); n != 1 {
		t.Fatalf("a refresh of a volume two servers report woke %d rebuilds, want 1", n)
	}
}

// What changes with time wakes the host at its deadline, with no heartbeat:
// a server whose heartbeats stop is seen expired once its freshness window
// passes.
func TestObservationHostRebuildsAtAnExpiryWithNoHeartbeat(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(start)
	host := NewObservationHost(ObservationHostConfig{
		Freshness: FreshnessConfig{FreshnessWindow: 100 * time.Millisecond},
		Topology:  AcceptedTopology{Volumes: []VolumeExpected{threeSlotVolume("v1")}},
		Now:       clk.Now,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host.Start(ctx)
	defer host.Stop()
	_ = host.IngestHeartbeat(serverObs("s1", start, healthySlot("v1", "r1")))
	waitFor := func(what string, ok func(BuildResult) bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if b, have := host.LastBuild(); have && ok(b) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		b, _ := host.LastBuild()
		t.Fatalf("%s: last build at %v with %d servers", what, b.BuiltAt, len(b.Snapshot.Servers))
	}
	waitFor("the heartbeat's build", func(b BuildResult) bool { return len(b.Snapshot.Servers) == 1 })
	clk.Advance(time.Second) // past s1's freshness; no heartbeat follows
	waitFor("the expiry's build", func(b BuildResult) bool { return len(b.Snapshot.Servers) == 0 && b.BuiltAt.Equal(clk.Now()) })
}

// A clock swapped while the host runs is the one its next build uses; under
// -race the swap does not race the host reading the clock for its deadline.
func TestObservationHostClockSwappedWhileRunning(t *testing.T) {
	start := time.Now()
	host := NewObservationHost(ObservationHostConfig{
		Freshness: FreshnessConfig{FreshnessWindow: time.Hour},
		Topology:  AcceptedTopology{Volumes: []VolumeExpected{threeSlotVolume("v1")}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host.Start(ctx)
	defer host.Stop()
	_ = host.IngestHeartbeat(serverObs("s1", start, healthySlot("v1", "r1")))
	time.Sleep(50 * time.Millisecond) // the host is waiting on s1's expiry

	clk := newFakeClock(start.Add(2 * time.Hour))
	host.SetNowForTest(clk.Now)
	host.Wake()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b, have := host.LastBuild(); have && len(b.Snapshot.Servers) == 0 && b.BuiltAt.Equal(clk.Now()) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	b, _ := host.LastBuild()
	t.Fatalf("s1 not expired on the swapped clock: last build at %v with %d servers", b.BuiltAt, len(b.Snapshot.Servers))
}

// normalizedBuild is a build with its stamps cleared: when it was built, the
// store revision, and the timestamps the evidence carries.
func normalizedBuild(b BuildResult) BuildResult {
	b.BuiltAt, b.InputRev = time.Time{}, 0
	b.Snapshot.CollectedAt, b.Snapshot.CollectedRevision = time.Time{}, 0
	vols := make([]VolumeTopologySnapshot, len(b.Snapshot.Volumes))
	for i, v := range b.Snapshot.Volumes {
		v.Slots = append([]ReplicaCandidate(nil), v.Slots...)
		for j := range v.Slots {
			v.Slots[j].ObservedAt = time.Time{}
		}
		vols[i] = v
	}
	b.Snapshot.Volumes = vols
	pend := map[string]VolumePendingStatus{}
	for k, v := range b.Report.Pending {
		v.EvaluatedAt = time.Time{}
		pend[k] = v
	}
	b.Report.Pending = pend
	uns := map[string]VolumeUnsupportedEvidence{}
	for k, v := range b.Report.Unsupported {
		v.EvaluatedAt, v.SnapshotRevision = time.Time{}, 0
		facts := make([]Observation, len(v.OffendingFacts))
		for i, o := range v.OffendingFacts {
			o.ObservedAt, o.ExpiresAt = time.Time{}, time.Time{}
			o.Slots = append([]SlotFact(nil), o.Slots...)
			for j := range o.Slots {
				o.Slots[j].ObservedAt, o.Slots[j].ExpiresAt = time.Time{}, time.Time{}
			}
			facts[i] = o
		}
		v.OffendingFacts = facts
		uns[k] = v
	}
	b.Report.Unsupported = uns
	return b
}

// Whenever the store reports no change (no wake, no passed deadline), a
// build now equals the last build, but for its stamps: random heartbeats
// (new, changed, timestamp-only, of a shared volume), time steps past
// freshness windows and the pending grace, and GC.
func TestObservationStoreNoWakeMeansTheSameBuild(t *testing.T) {
	topo := AcceptedTopology{Volumes: []VolumeExpected{
		{VolumeID: "va", Slots: []ExpectedSlot{{ReplicaID: "r1", ServerID: "s1"}}},
		{VolumeID: "vb", Slots: []ExpectedSlot{{ReplicaID: "r1", ServerID: "s2"}}},
		threeSlotVolume("vc"),
	}}
	for seed := int64(1); seed <= 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		clk := newFakeClock(start)
		s := NewObservationStore(FreshnessConfig{FreshnessWindow: 5 * time.Second, PendingGrace: 7 * time.Second}, clk.Now)
		var woke bool
		s.SetOnMutation(func() { woke = true })
		last := BuildSnapshot(s.Snapshot(), topo, nil)
		s.ExpireDue()
		reports := map[string][]SlotFact{
			"s1": {healthySlot("va", "r1"), healthySlot("vc", "r1")},
			"s2": {healthySlot("vb", "r1"), healthySlot("vc", "r2")},
			"s3": {healthySlot("vc", "r3")},
			"s4": {healthySlot("vx", "r1")},
		}
		names := []string{"s1", "s2", "s3", "s4"}
		for step := 0; step < 300; step++ {
			woke = false
			switch rng.Intn(7) {
			case 0, 1, 2: // a heartbeat, maybe with a change
				srv := names[rng.Intn(len(names))]
				slots := append([]SlotFact(nil), reports[srv]...)
				if rng.Intn(4) == 0 {
					i := rng.Intn(len(slots))
					slots[i].ReadyForPrimary = !slots[i].ReadyForPrimary
					reports[srv] = slots
				}
				obs := oneSlotObs(srv, clk.Now(), slots...)
				if rng.Intn(8) == 0 {
					obs.Server.Eligible = false
				}
				_ = s.Ingest(obs)
			case 3: // time passes
				clk.Advance(time.Duration(rng.Intn(4000)) * time.Millisecond)
			case 4: // time passes to the next deadline the host would wake at
				if at := s.NextDeadline(); !at.IsZero() {
					clk.Set(at.Add(time.Millisecond))
				}
			case 5:
				s.GC(time.Duration(rng.Intn(20)) * time.Second)
			case 6: // exactly at the next deadline, or just past it
				if at := s.NextDeadline(); !at.IsZero() {
					clk.Set(at.Add(time.Duration(rng.Intn(2))))
				}
			}
			// The host's timer: it fires at NextDeadline (a deadline NextDeadline
			// leaves out never fires).
			if at := s.NextDeadline(); !at.IsZero() && !at.After(clk.Now()) && s.ExpireDue() {
				woke = true
			}
			now := BuildSnapshot(s.Snapshot(), topo, nil)
			if woke {
				last = now
				continue
			}
			if !reflect.DeepEqual(normalizedBuild(now), normalizedBuild(last)) {
				t.Fatalf("seed %d step %d: the store reported no change, but the build changed:\nlast %+v\nnow  %+v", seed, step, normalizedBuild(last), normalizedBuild(now))
			}
		}
	}
}

// A published line wakes the observation build (no heartbeat carries it):
// the publisher tells its line-change hook the volume of every publication,
// and only of a publication.
func TestPublisherTellsItsLineChangeHook(t *testing.T) {
	var told []string
	pub := NewPublisher(NewStaticDirective(nil))
	pub.SetLineChangeHook(func(v string) { told = append(told, v) })
	ask := AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}
	if err := pub.apply(ask); err != nil {
		t.Fatal(err)
	}
	if len(told) != 1 || told[0] != "v1" {
		t.Fatalf("hook told %v after one publication, want [v1]", told)
	}
	if err := pub.apply(ask); err == nil {
		t.Fatal("a second bind was accepted")
	}
	if len(told) != 1 {
		t.Fatalf("hook told %v after a refused ask", told)
	}
}

// submitHook is a sink that runs a function at each submission (the
// submission is where a real build can cross a deadline).
type submitHook struct {
	recordingSink
	on func(n int)
	n  int
}

func (s *submitHook) SubmitObservedState(snap ClusterSnapshot, report SupportabilityReport) error {
	s.n++
	if s.on != nil {
		s.on(s.n)
	}
	return s.recordingSink.SubmitObservedState(snap, report)
}

// The pending grace's end is rebuilt even when a build taken just before it
// is submitted just after it, with no heartbeat ever arriving: the deadline
// stays until it is consumed.
func TestObservationHostRebuildsAfterTheGraceCrossedDuringASubmission(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(start)
	grace := 100 * time.Millisecond
	sink := &submitHook{}
	sink.on = func(n int) {
		if n == 1 {
			clk.Set(start.Add(grace + time.Millisecond)) // the first build crosses the grace's end
		}
	}
	host := NewObservationHost(ObservationHostConfig{
		Freshness: FreshnessConfig{FreshnessWindow: time.Hour, PendingGrace: grace},
		Topology:  AcceptedTopology{Volumes: []VolumeExpected{threeSlotVolume("v1")}},
		Sink:      sink,
		Now:       clk.Now,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host.Start(ctx)
	defer host.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b, ok := host.LastBuild(); ok {
			if _, pending := b.Report.Pending["v1"]; !pending {
				if _, unsupported := b.Report.Unsupported["v1"]; unsupported {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	b, _ := host.LastBuild()
	t.Fatalf("v1 is still pending past the grace with no heartbeat: pending %v, unsupported %v", b.Report.Pending, b.Report.Unsupported)
}
