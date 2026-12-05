package authority

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Both the abrupt exit and recovery lifetime are bounded by the parent.
func TestFormatFinalizeIntentDoesNotSurviveProcessExit(t *testing.T) {
	if phase := os.Getenv("FORMAT_INTENT_CRASH_PHASE"); phase != "" {
		disk, err := NewFileAuthorityStore(os.Getenv("FORMAT_INTENT_CRASH_STORE"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		clock := newTestClock()
		p := level0Publisher(t, disk, 30*time.Second, clock)
		if phase == "crash" {
			bindAndGrant(t, p, "v", "r")
			clock.at(120)
			if blocked := p.BeginFormatFinalize(nil, true); len(blocked) != 0 || !p.formatFinalizing || p.FormatLevel() != 0 {
				t.Fatalf("before durable raise: intent=%v level=%d blockers=%v", p.formatFinalizing, p.FormatLevel(), blocked)
			}
			os.Exit(23) // no Close, no Cancel, no durable raise
		}
		p.RequireFormatReadProofs()
		if p.FormatLevel() != 0 || p.formatFinalizing {
			t.Fatalf("restart retained intent or raised level: intent=%v level=%d", p.formatFinalizing, p.FormatLevel())
		}
		clock.at(360)
		if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil {
			t.Fatalf("restart changed the level-0 regrant path: %v", err)
		}
		return
	}
	dir := t.TempDir()
	for _, phase := range []string{"crash", "recover"} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1")
		cmd.Env = append(os.Environ(), "FORMAT_INTENT_CRASH_PHASE="+phase, "FORMAT_INTENT_CRASH_STORE="+dir)
		out, err := cmd.CombinedOutput()
		cancel()
		if phase == "crash" {
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 23 {
				t.Fatalf("intent child did not reach its own crash boundary: %v\n%s", err, out)
			}
		} else if err != nil {
			t.Fatalf("bounded recovery: %v\n%s", err, out)
		}
	}
}

func TestFormatFinalizeFailedCheckLeavesLevelZeroGrantsOpen(t *testing.T) {
	for _, otherGuardsPassed := range []bool{false, true} {
		t.Run(fmt.Sprint(otherGuardsPassed), func(t *testing.T) {
			disk, _ := newTempStore(t)
			clock := newTestClock()
			p := level0Publisher(t, disk, 30*time.Second, clock)
			p.RequireFormatReadProofs()
			if otherGuardsPassed {
				bindAndGrant(t, p, "v", "r") // serving-report check fails
			}
			blocked := p.BeginFormatFinalize(nil, otherGuardsPassed)
			if otherGuardsPassed && len(blocked) == 0 {
				t.Fatal("unreported serving holder was not refused")
			}
			if p.formatFinalizing || p.FormatLevel() != 0 {
				t.Fatal("failed check left an admission intent or raised the level")
			}
			if err := p.apply(AssignmentAsk{VolumeID: "fresh", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}); err != nil {
				t.Fatalf("failed finalize changed level-0 publication: %v", err)
			}
		})
	}
}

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

func TestFormatFinalizeCompletedRaiseKeepsMintReportGate(t *testing.T) {
	for _, state := range []string{"missing", "old", "changed-across-completion", "capable"} {
		t.Run(state, func(t *testing.T) {
			disk, _ := newTempStore(t)
			p := level0Publisher(t, disk, 30*time.Second, newTestClock())
			revision := &atomic.Uint64{}
			var reads atomic.Uint32
			reads.Store(1)
			p.SetFormatGrantProofSource(func(ask AssignmentAsk, _ string) FormatReadProof {
				return FormatReadProof{Server: "node", Process: "process", Replica: ask.ReplicaID, Reported: state != "missing", Reads: reads.Load(), Revision: revision, Version: revision.Load()}
			})
			if blocked := p.BeginFormatFinalize(nil, true); len(blocked) != 0 {
				t.Fatal(blocked)
			}
			if state == "changed-across-completion" {
				p.testBeforeGrantLock = func(site string) {
					if site == "publication" {
						reads.Store(0)
						revision.Add(1)
						p.FinalizeFormatLevel()
					}
				}
			} else {
				p.FinalizeFormatLevel()
				if state == "old" {
					reads.Store(0)
				}
			}
			err := p.apply(AssignmentAsk{VolumeID: "fresh", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Incarnation: "process", Intent: IntentBind})
			_, published := p.PublishedAuthorityLine("fresh")
			if state == "capable" {
				if err != nil || !published {
					t.Fatalf("current capable publication failed: published=%v err=%v", published, err)
				}
			} else if err == nil || published {
				t.Fatalf("invalid report crossed completed finalize: published=%v err=%v", published, err)
			}
		})
	}
}

func TestFormatFinalizeLiveRenewalChecksCurrentProcess(t *testing.T) {
	disk, _ := newTempStore(t)
	p := level0Publisher(t, disk, 30*time.Second, newTestClock())
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Incarnation: "capable", Intent: IntentBind}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	revision := &atomic.Uint64{}
	proof := FormatReadProof{Server: "node", Process: "capable", Replica: "r", Epoch: 1, Reported: true, Reads: 1, Revision: revision}
	if blocked := p.BeginFormatFinalize(map[string]FormatReadProof{"v": proof}, true); len(blocked) != 0 {
		t.Fatal(blocked)
	}
	for _, phase := range []string{"intent", "complete"} {
		if phase == "complete" {
			p.FinalizeFormatLevel()
		}
		for _, invalid := range []string{"missing", "old", "replacement", "stale"} {
			bad := proof
			switch invalid {
			case "missing":
				bad.Reported = false
			case "old":
				bad.Reads = 0
			case "replacement":
				bad.Process = "replacement"
			case "stale":
				bad.Version++
			}
			if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1, bad); err == nil {
				t.Fatalf("%s: %s report renewed a live lease", phase, invalid)
			}
		}
		if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1, proof); err != nil {
			t.Fatalf("%s: current capable process could not renew: %v", phase, err)
		}
	}
}
