package authority

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFormatFinalizeIntentRequiresRegrantReport(t *testing.T) {
	disk, _ := newTempStore(t)
	clock := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, clock)
	bindAndGrant(t, p, "v", "r")
	p.RequireFormatReadProofs()
	clock.at(120) // both the deadline and level-0 persisted horizon have ended
	if blocked := p.BeginFormatFinalize(nil, true); len(blocked) != 0 {
		t.Fatalf("ended lease blocks finalize: %v", blocked)
	}
	// The durable envelope has not yet been written: the actual level stays 0.
	if got := p.FormatLevel(); got != 0 {
		t.Fatalf("intent prematurely raised level=%d", got)
	}
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err == nil || !strings.Contains(err.Error(), "must report") {
		t.Fatalf("regrant without report during durable raise: %v", err)
	}
	revision := &atomic.Uint64{}
	proof := FormatReadProof{Server: "node", Replica: "r", Epoch: 1, Reported: true, Reads: 1, Revision: revision}
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1, proof); err != nil {
		t.Fatalf("capable regrant during intent: %v", err)
	}
	clock.at(240)
	revision.Add(1) // report changed after a proof was captured, before re-grant
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1, proof); err == nil {
		t.Fatal("stale process proof revived a lease")
	}
	proof.Version = revision.Load()
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1, proof); err != nil {
		t.Fatalf("fresh proof did not retry: %v", err)
	}
	p.CancelFormatFinalize()
	if p.formatFinalizing {
		t.Fatal("failed raise kept the intent")
	}
	// Clearing a failed raise restores the level-0 path (no report required).
	clock.at(360)
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil {
		t.Fatalf("level-0 retry after failed finalize: %v", err)
	}
}

func TestFormatFinalizeCountsOnlyPossiblyLiveCurrentLeases(t *testing.T) {
	for _, state := range []string{"live", "released", "ended", "unserved"} {
		t.Run(state, func(t *testing.T) {
			clock := newTestClock()
			disk, _ := newTempStore(t)
			p := level0Publisher(t, disk, 30*time.Second, clock)
			bindAndGrant(t, p, "v", "r")
			switch state {
			case "released":
				ctx := context.Background()
				if err := p.BeginWorkspaceRevocation(ctx, "v", "r", 1); err != nil {
					t.Fatal(err)
				}
				if err := p.AckWorkspaceRevocation(ctx, "v", WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, HeadGen: 7, Holder: "host/r", RemoteLSN: 42}, WorkspaceHead{Gen: 7, Detached: true, Epoch: 1, Holder: "host/r", RemoteLSN: 42}); err != nil {
					t.Fatal(err)
				}
			case "ended":
				clock.at(120)
			case "unserved":
				// An authority line alone is not a grant: reconstruct its no-lease view.
				p.mu.Lock()
				p.workspace["v"] = &WorkspaceState{}
				p.refreshLeaseViewLocked("v")
				p.mu.Unlock()
			}
			blocked := p.BeginFormatFinalize(nil, true)
			if (len(blocked) > 0) != (state == "live") {
				t.Fatalf("%s: blockers=%v", state, blocked)
			}
			if state == "live" && (blocked[0].Volume != "v" || !strings.Contains(blocked[0].Detail, "serving")) {
				t.Fatalf("unnamed live holder: %v", blocked)
			}
		})
	}
}

func TestFormatFinalizeIntentChecksTheMintReportAtCommit(t *testing.T) {
	disk, _ := newTempStore(t)
	clock := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, clock)
	revision := &atomic.Uint64{}
	var reads atomic.Uint32
	p.SetFormatGrantProofSource(func(ask AssignmentAsk, _ string) FormatReadProof {
		return FormatReadProof{Server: "node", Process: "process", Replica: ask.ReplicaID, Reported: true, Reads: reads.Load(), Revision: revision, Version: revision.Load()}
	})
	if blocked := p.BeginFormatFinalize(nil, true); len(blocked) != 0 {
		t.Fatal(blocked)
	}
	ask := AssignmentAsk{VolumeID: "fresh", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Incarnation: "process", Intent: IntentBind}
	if err := p.apply(ask); err == nil {
		t.Fatal("level-0 mint crossed intent with an old report")
	}
	reads.Store(1)
	revision.Add(1)
	p.testBeforeGrantLock = func(site string) {
		if site == "publication" {
			reads.Store(0)
			revision.Add(1)
		}
	}
	if err := p.apply(ask); err == nil {
		t.Fatal("report changed after capture but the mint committed")
	}
	p.testBeforeGrantLock = nil
	reads.Store(1)
	revision.Add(1)
	if err := p.apply(ask); err != nil {
		t.Fatalf("capable mint during intent: %v", err)
	}
	if _, ok := p.PublishedAuthorityLine("fresh"); !ok {
		t.Fatal("capable mint did not publish")
	}
}
