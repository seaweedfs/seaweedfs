package master

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A replica that was just made the primary answers not ready until it has its
// line, while the others are ready, the old primary among them. It is kept for
// a boot grace, and replaced if it does not serve by then. One that reports a
// fault is replaced at once.
func TestANewPrimaryGetsABootGraceToTakeOver(t *testing.T) {
	const grace = 600 * time.Millisecond
	notReady, faulty := readySlot("r2-a"), readySlot("r2-a")
	notReady.ready, faulty.eligible = false, false
	for _, tc := range []struct {
		name   string
		r2, r3 rf3Slot
	}{
		{"every replica reports", readySlot("r2-a"), readySlot("r3-a")},
		{"the new primary reports not ready", notReady, readySlot("r3-a")},
		{"a survivor's reports have stopped", readySlot("r2-a"), silent},
		{"the new primary reports a fault", faulty, readySlot("r3-a")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: grace}})
			defer closeTestMaster(t, h)
			// The primary answers not ready, next is ready, and r3 lags.
			primaryNotReady := func(primary, next string, floor uint64) *fenceProbe {
				p := &fenceProbe{
					plain: PromotionProbeResult{AckProfile: "sync-quorum", SyncAckLSN: 70, CurrentKnown: true, Current: PromotionCandidateEvidence{ReplicaID: primary},
						Candidates: []PromotionCandidateEvidence{{ReplicaID: next, Ready: true, DurableLSN: 70}, {ReplicaID: "r3", DurableLSN: 60}}},
					fenced: fencedAs(PromotionCandidateEvidence{ReplicaID: next, Ready: true, DurableLSN: 70, Floor: floor, TableValid: true},
						PromotionCandidateEvidence{ReplicaID: "r3", DurableLSN: 60, Floor: floor, TableValid: true}),
				}
				h.SetPromotionEvidenceProvider(p)
				return p
			}
			tick := func(r2 rf3Slot) LifecycleProductTickResult {
				ingestRF3Incarnations(t, h, readySlot("r1-a"), r2, tc.r3)
				done, err := h.RunLifecycleProductTick()
				if err != nil {
					t.Fatal(err)
				}
				return done
			}
			primaryNotReady("r1", "r2", 2)
			tick(readySlot("r2-a"))
			expectFailoverToR2(t, h, "a primary that answers not ready")

			moved := h.Publisher().ReassignedAt("vol-rf3", "r2", 2)

			p := primaryNotReady("r2", "r1", 3)
			done := tick(tc.r2)
			if !tc.r2.eligible { // replaced by this tick, with no other one
				waitAuthorityReplica(t, h.Publisher(), "vol-rf3", "r1")
				return
			}
			out := h.ctrl.LastOutcome("vol-rf3")
			if late := time.Since(moved); late >= grace {
				t.Fatalf("no tick within the boot grace of %s: the first one ended %s after the move", grace, late)
			}
			if done.PublishedAsks > 1 || strings.Contains(out, "Reassign") { // the snapshot counts as one
				t.Fatalf("a new primary that is not ready yet: %d asks, the controller %s; want it kept", done.PublishedAsks, out)
			}
			if len(p.survivors) != 0 {
				t.Fatalf("a new primary that is not ready yet was fenced from %v", p.survivors)
			}
			ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "the new primary, which never serves, to be replaced", 20*time.Millisecond, func(context.Context) (bool, error) {
				line, _ := h.Publisher().VolumeAuthorityLine("vol-rf3")
				if line.ReplicaID == "r2" {
					tick(tc.r2)
				}
				return line.ReplicaID == "r1", nil
			}); err != nil {
				t.Fatal(err)
			}
			if took := h.Publisher().ReassignedAt("vol-rf3", "r1", 3).Sub(moved); took < grace {
				t.Fatalf("the new primary was replaced within %s; want it kept for its boot grace, %s", took, grace)
			}
		})
	}
}
