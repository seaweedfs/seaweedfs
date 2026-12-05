package master

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"
)

// lockedBuffer is a log sink safe for the master's goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// gateLogMaster is a bare master (no stores, no servers) whose log is
// captured: the gate reads only its snapshot, its prober and its own
// bookkeeping.
func gateLogMaster(t *testing.T) (*Host, *lockedBuffer) {
	t.Helper()
	buf := &lockedBuffer{}
	return &Host{log: log.New(buf, "", 0)}, buf
}

func gateLine(t *testing.T, out, volume string) string {
	t.Helper()
	var last string
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "promotion gate volume="+volume+" ") && strings.Contains(l, "current_known=") {
			last = l
		}
	}
	if last == "" {
		t.Fatalf("no gate line for %s in:\n%s", volume, out)
	}
	return last
}

// Every gate line names the branch its tick took. A primary that did not
// answer but whose slot the master still reads as acceptable is kept, and
// the line names the fields that made it acceptable; a primary the master
// reads as lost is replaced through a fencing round, and the line names the
// fenced epoch (or that the round published nothing).
func TestThePromotionGateSaysWhyItKeepsOrReplacesThePrimary(t *testing.T) {
	plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
		{ReplicaID: "r2", Ready: true, DurableLSN: 10},
		{ReplicaID: "r3", Ready: true, DurableLSN: 10},
	}}
	both := fencedAs(PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true}, PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true})
	one := fencedAs(PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true})

	t.Run("lost primary, fenced", func(t *testing.T) {
		h, buf := gateLogMaster(t)
		h.SetPromotionEvidenceProvider(&fenceProbe{plain: plain, fenced: both})
		snap := rf3DeadPrimary()
		h.applyPromotionEvidenceGate(&snap)
		if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " decision=replace(fenced_at=2)") {
			t.Fatalf("gate line %q; want decision=replace(fenced_at=2)", l)
		}
	})
	t.Run("lost primary, the fencing round counts too few", func(t *testing.T) {
		h, buf := gateLogMaster(t)
		h.SetPromotionEvidenceProvider(&fenceProbe{plain: plain, fenced: one})
		snap := rf3DeadPrimary()
		h.applyPromotionEvidenceGate(&snap)
		if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " decision=replace(fencing_round_published_nothing)") {
			t.Fatalf("gate line %q; want decision=replace(fencing_round_published_nothing)", l)
		}
	})
	t.Run("silent primary whose slot is still acceptable", func(t *testing.T) {
		h, buf := gateLogMaster(t)
		p := &fenceProbe{plain: plain, fenced: both}
		h.SetPromotionEvidenceProvider(p)
		snap := rf3DeadPrimary()
		r1 := &snap.Volumes[0].Slots[0]
		r1.Reachable, r1.ReadyForPrimary = true, true // the master's view of r1 has not gone stale
		h.applyPromotionEvidenceGate(&snap)
		l := gateLine(t, buf.String(), "vol-rf3")
		want := " decision=keep_current(slot reachable=true ready_for_primary=true eligible=true withdrawn=false; server known=true reachable=true eligible=true; placement_eligible=true)"
		if !strings.HasSuffix(l, want) {
			t.Fatalf("gate line %q; want the suffix %q", l, want)
		}
		if len(p.survivors) != 0 {
			t.Fatalf("a kept primary ran a fencing round over %v", p.survivors)
		}
	})
}

// A tick that skipped the gate, or ran it and dropped its decisions, says
// why, once per change; a submitted tick re-arms it. The bound-volume filter
// is its own kind: it repeating every tick beside a drop logs neither again.
func TestADroppedGateTickSaysWhyOnce(t *testing.T) {
	buf := &lockedBuffer{}
	h := &Host{log: log.New(buf, "", 0)}
	const drop = "decisions not submitted: the placements changed during the probe"
	const bound = "volumes with a workspace binding are left out of this gate: [v2]"
	for i := 0; i < 3; i++ { // three ticks, each filtering v2 and dropping
		h.noteGate(gateNoteBound, bound)
		h.noteGate(gateNoteTick, drop)
	}
	if n, m := strings.Count(buf.String(), "promotion gate tick: "+drop), strings.Count(buf.String(), "promotion gate tick: "+bound); n != 1 || m != 1 {
		t.Fatalf("drop logged %d times, filter %d times; want once each:\n%s", n, m, buf.String())
	}
	h.noteGate(gateNoteTick, "") // a submitted tick
	h.noteGate(gateNoteTick, drop)
	if n := strings.Count(buf.String(), drop); n != 2 {
		t.Fatalf("after a submitted tick the same drop logged %d times in total; want 2:\n%s", n, buf.String())
	}
}
