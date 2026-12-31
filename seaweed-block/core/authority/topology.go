package authority

import (
	"fmt"
	"sort"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
)

// ServerObservation is one server's cluster-visible readiness for
// placement, failover, and rebalance. It is intentionally bounded:
// operator/API surfaces remain P15 work.
type ServerObservation struct {
	ServerID  string
	Reachable bool
	Eligible  bool
}

// ReplicaCandidate is one accepted replica slot in the richer P14
// topology package. Unlike the first S3 slice, the multi-volume
// package carries an explicit evidence score so failover/rebalance
// can be evidence-backed rather than reachability-only.
type ReplicaCandidate struct {
	ReplicaID       string
	ServerID        string
	DataAddr        string
	CtrlAddr        string
	Reachable       bool
	ReadyForPrimary bool
	// PromotionEvidence is what the promotion gate probed on this replica
	// when it allowed it (kind PROMOTION); a reassign to it carries this to
	// the target. A replica without it is never promoted.
	PromotionEvidence adapter.PrimaryEvidence
	// PlannedMoveAllowed: the gate also allows a move to this replica while
	// the current primary is alive (the planned-move guard of the volume's
	// ack profile and replica count held). A rebalance needs it.
	PlannedMoveAllowed bool
	Eligible           bool
	Withdrawn          bool
	// Unheard: the snapshot has no fresh report of this slot (the current
	// primary's placeholder), so the flags above say nothing about it.
	Unheard       bool
	EvidenceScore uint64
	// Incarnation identifies the reporting volume process; it changes
	// on every process start. Empty from older volume binaries.
	Incarnation string
	// ObservedAt is the observation time of the slot fact this
	// candidate was built from (zero when synthesized). It orders boot
	// facts: an older fact never changes boot-grace history.
	ObservedAt time.Time
	// FenceCounted: the gate's fencing round counted this replica among
	// the survivors it needs (its answer took the fenced epoch as its
	// floor). A fenced replace depends on that process: a newer fact of
	// another incarnation drops the decision (supersededFactsLocked).
	FenceCounted bool
	// ReissuedByGate: this current primary restarted, and the promotion gate
	// continues it at the next epoch. The controller asks nothing for the
	// volume: a refresh would let it write on in the epoch it has.
	ReissuedByGate bool
	// LeftToGate: this current primary restarted, and the snapshot did not
	// pass the promotion gate. The controller asks nothing on it and keeps
	// what it asked for on the gate's last snapshot.
	LeftToGate bool
}

// VolumeTopologySnapshot is the complete point-in-time topology and
// authority view for one volume in the accepted full P14 topology
// set: one current primary and exactly three candidate slots on
// distinct servers.
type VolumeTopologySnapshot struct {
	VolumeID  string
	Authority AuthorityBasis
	Slots     []ReplicaCandidate
}

// ClusterSnapshot is the cluster-scoped observation submitted to the
// multi-volume controller. Later snapshots supersede earlier ones.
type ClusterSnapshot struct {
	CollectedRevision uint64
	CollectedAt       time.Time
	Servers           []ServerObservation
	Volumes           []VolumeTopologySnapshot
}

// TopologyControllerConfig pins the accepted richer topology set:
// multi-volume, three slots per volume, and bounded rebalance
// pressure when server load skew exceeds RebalanceSkew.
//
// RetryWindow is the S6 bounded-wait clock: how long a desired
// assignment may remain unconfirmed before it is marked Stuck and
// ConvergenceStuckEvidence is recorded for the volume. S6 retry
// is PASSIVE — this clock governs when Stuck surfaces, not when
// an ask is re-emitted into the publisher. See
// sw-block/design/v3-phase-14-s6-sketch.md §7.
type TopologyControllerConfig struct {
	ExpectedSlotsPerVolume int
	RebalanceSkew          int
	RetryWindow            time.Duration
	// PrimaryBootGrace bounds how long a restarted current primary is
	// kept while it reports not-ready (see primary_boot_grace.go).
	// The master sets it to its observation freshness window.
	PrimaryBootGrace time.Duration
	// PrimaryBootFlapRestarts process starts within
	// PrimaryBootFlapWindow mark a replica as flapping: no grace.
	PrimaryBootFlapRestarts int
	PrimaryBootFlapWindow   time.Duration
}

func (c TopologyControllerConfig) withDefaults() TopologyControllerConfig {
	if c.ExpectedSlotsPerVolume == 0 {
		c.ExpectedSlotsPerVolume = 3
	}
	if c.RebalanceSkew == 0 {
		c.RebalanceSkew = 1
	}
	if c.RetryWindow == 0 {
		c.RetryWindow = 5 * time.Second
	}
	if c.PrimaryBootGrace == 0 {
		c.PrimaryBootGrace = 10 * time.Second // the observation store's default freshness window
	}
	if c.PrimaryBootFlapRestarts == 0 {
		c.PrimaryBootFlapRestarts = 3
	}
	if c.PrimaryBootFlapWindow == 0 {
		c.PrimaryBootFlapWindow = 10 * time.Minute
	}
	return c
}

// DesiredAssignment is the convergence loop's per-volume desired
// state. It intentionally stays at the AssignmentAsk level; the
// publisher remains the sole minter of Epoch/EndpointVersion.
//
// P14 S6 convergence bookkeeping:
//
//   - ProposedBasis is the publisher's current line at the moment
//     this desired ask was decided. Supersede uses it as the basis
//     to compare against any later publisher line: only a publisher
//     epoch STRICTLY greater than ProposedBasis.Epoch that also
//     targets a replica OTHER than Ask.ReplicaID drops the desired
//     (§9 case 1). For a Bind decided from no line, Assigned=false
//     and Epoch=0.
//
//   - DesiredAt is the controller-side activation clock. Set when
//     the desired entry is first recorded (i.e., at enqueue time),
//     NOT when the publisher later applies the ask. The controller
//     has no feedback channel from publisher to observe actual
//     apply time; anchoring the clock at activation is the honest
//     semantic.
//
//   - LastRetryAt records the last time the desired was re-
//     evaluated on a fresh observation. Diagnostic only.
//
//   - Stuck is true once DesiredAt + RetryWindow has elapsed
//     without confirmation. Stuck does NOT re-emit into the
//     publisher; it surfaces ConvergenceStuckEvidence and keeps
//     the desired entry so a later snapshot can still confirm or
//     supersede.
type DesiredAssignment struct {
	Ask           AssignmentAsk
	Reason        string
	Revision      uint64
	Observed      bool
	ProposedBasis AuthorityBasis
	DesiredAt     time.Time
	LastRetryAt   time.Time
	Stuck         bool
}

func sortVolumeSnapshots(vols []VolumeTopologySnapshot) {
	sort.Slice(vols, func(i, j int) bool {
		return vols[i].VolumeID < vols[j].VolumeID
	})
}

func indexServers(servers []ServerObservation) map[string]ServerObservation {
	idx := make(map[string]ServerObservation, len(servers))
	for _, s := range servers {
		idx[s.ServerID] = s
	}
	return idx
}

func validateVolumeTopology(snap VolumeTopologySnapshot, expectedSlots int) error {
	if snap.VolumeID == "" {
		return fmt.Errorf("topology: volume snapshot missing VolumeID")
	}
	if len(snap.Slots) != expectedSlots {
		return fmt.Errorf("topology: volume %s has %d slots, want %d", snap.VolumeID, len(snap.Slots), expectedSlots)
	}
	seenReplica := make(map[string]struct{}, len(snap.Slots))
	seenServer := make(map[string]struct{}, len(snap.Slots))
	for _, slot := range snap.Slots {
		if slot.ReplicaID == "" {
			return fmt.Errorf("topology: volume %s slot missing ReplicaID", snap.VolumeID)
		}
		if slot.ServerID == "" {
			return fmt.Errorf("topology: volume %s slot %s missing ServerID", snap.VolumeID, slot.ReplicaID)
		}
		if slot.DataAddr == "" || slot.CtrlAddr == "" {
			return fmt.Errorf("topology: volume %s slot %s missing addr", snap.VolumeID, slot.ReplicaID)
		}
		if _, ok := seenReplica[slot.ReplicaID]; ok {
			return fmt.Errorf("topology: volume %s duplicate ReplicaID %s", snap.VolumeID, slot.ReplicaID)
		}
		if _, ok := seenServer[slot.ServerID]; ok {
			return fmt.Errorf("topology: volume %s duplicate ServerID %s", snap.VolumeID, slot.ServerID)
		}
		seenReplica[slot.ReplicaID] = struct{}{}
		seenServer[slot.ServerID] = struct{}{}
	}
	return nil
}
