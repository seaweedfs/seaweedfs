package master

import (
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
