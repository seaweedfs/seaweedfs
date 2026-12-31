package master

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// timedProbe is a fenceProbe whose plain rounds take wait: probeRoundWait when
// a replica does not answer, less when they all do.
type timedProbe struct {
	fenceProbe
	wait time.Duration
	ctx  context.Context
}

func (p *timedProbe) ProbePromotionCandidates(volumeID string, current authority.AuthorityBasis, candidates []authority.ReplicaCandidate) (PromotionProbeResult, error) {
	select {
	case <-time.After(p.wait): // on the test's clock
		return p.fenceProbe.ProbePromotionCandidates(volumeID, current, candidates)
	case <-p.ctx.Done():
		return PromotionProbeResult{}, p.ctx.Err()
	}
}

func (p *timedProbe) FencePromotionCandidates(_ string, current authority.AuthorityBasis, _ []PromotionCandidateEvidence) (PromotionProbeResult, error) {
	return p.fenced(current, nil)
}

// A lost server has a replica of many volumes, and the round of each of them
// waits for it. A tick then takes one such wait and turnLimit for each volume,
// not a wait for each volume: the master reads a tick longer than the
// freshness window as its own pause, and records no loss. Volumes whose
// replicas all answer are decided one at a time.
func TestAVolumeThatWaitsDoesNotHoldUpTheOthers(t *testing.T) {
	const volumes = 50
	type gate func() (probes, blocked int, asks []authority.AssignmentAsk)
	name := func(i int) string { return fmt.Sprintf("v%d", i) }
	supported := func(t *testing.T, p PromotionEvidenceProvider) gate {
		h, _ := lossMaster(t, nil)
		h.SetPromotionEvidenceProvider(p)
		snap := rf3DeadPrimary()
		snap.Volumes = nil
		for i := range volumes {
			vol := rf3DeadPrimary().Volumes[0]
			vol.VolumeID = name(i)
			snap.Volumes = append(snap.Volumes, vol)
		}
		return func() (int, int, []authority.AssignmentAsk) { return h.applyPromotionEvidenceGate(&snap) }
	}
	unsupported := func(t *testing.T, p PromotionEvidenceProvider) gate {
		h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
		h.SetPromotionEvidenceProvider(p)
		report := authority.SupportabilityReport{Unsupported: map[string]authority.VolumeUnsupportedEvidence{}}
		placements := make([]lifecycle.PlacementIntent, volumes)
		for i := range placements {
			v := name(i)
			placements[i].VolumeID = v
			for _, n := range []string{"1", "2", "3"} {
				placements[i].Slots = append(placements[i].Slots, lifecycle.PlacementSlotIntent{ServerID: "s" + n, ReplicaID: "r" + n, Source: lifecycle.PlacementSourceExistingReplica, DataAddr: v + "-d" + n, CtrlAddr: v + "-c" + n})
			}
			report.Unsupported[v] = authority.VolumeUnsupportedEvidence{VolumeID: v, Reasons: []string{authority.ReasonStaleObservation}}
			ensureProductVolume(t, h, v, 3)
			if err := h.ctrl.SubmitAssignmentAsk(authority.AssignmentAsk{VolumeID: v, ReplicaID: "r1", DataAddr: v + "-d1", CtrlAddr: v + "-c1", Intent: authority.IntentBind}); err != nil {
				t.Fatal(err)
			}
		}
		for i := range volumes {
			waitAuthorityLine(t, h.Publisher(), name(i))
		}
		closeTestMaster(t, h) // the gate alone runs on the test's clock
		return func() (int, int, []authority.AssignmentAsk) {
			return h.applyUnsupportedPromotionEvidenceGate(placements, report, nil)
		}
	}
	// Each primary answers that it does not serve: the gates ask to replace it.
	answers := lossPlain
	answers.CurrentKnown, answers.Current = true, PromotionCandidateEvidence{ReplicaID: "r1"}
	for _, c := range []struct {
		name       string
		wait, tick time.Duration
	}{
		{"a replica of each volume does not answer", probeRoundWait, probeRoundWait + (volumes-1)*turnLimit},
		{"every replica answers", time.Millisecond, volumes * time.Millisecond},
	} {
		for kind, prepare := range map[string]func(*testing.T, PromotionEvidenceProvider) gate{"supported": supported, "unsupported": unsupported} {
			t.Run(kind+"/"+c.name, func(t *testing.T) {
				p := &timedProbe{fenceProbe: fenceProbe{plain: answers, fenced: lossFenced}, wait: c.wait}
				run := prepare(t, p)
				synctest.Test(t, func(t *testing.T) {
					p.ctx = t.Context()
					began := time.Now()
					probes, _, asks := run()
					if took := time.Since(began); took != c.tick {
						t.Errorf("the gate took %v; want %v", took, c.tick)
					}
					if probes != volumes || len(asks) != volumes {
						t.Fatalf("%d probes, %d asks; want one of each for each of %d volumes", probes, len(asks), volumes)
					}
					for i, ask := range asks {
						if ask.VolumeID != name(i) || ask.ReplicaID == "r1" {
							t.Errorf("ask %d replaces the primary of %s by %s; want one of %s, by another replica", i, ask.VolumeID, ask.ReplicaID, name(i))
						}
					}
				})
			})
		}
	}
}
