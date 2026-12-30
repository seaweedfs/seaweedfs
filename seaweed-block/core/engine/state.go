// Package engine implements the V3 mini semantic core.
//
// The engine is a deterministic reducer: Apply(state, event) → (state, commands, projection).
// It reasons about one volume × replica pair. No runtime, no goroutines, no TCP.
//
// Five truth domains:
//   - Identity: who this replica is (from master)
//   - Reachability: can primary talk to it (from probe/transport)
//   - Recovery: what recovery class is needed (from R/S/H boundaries)
//   - Session: is there an active recovery contract (from session lifecycle)
//   - Publication: what to project outward (derived, never fed back)
package engine

// ReplicaState is the full semantic state for one volume × replica.
type ReplicaState struct {
	Identity     IdentityTruth
	Reachability ReachabilityTruth
	Recovery     RecoveryTruth
	Session      SessionTruth
	Publication  PublicationTruth
}

// IdentityTruth: who this replica is. Authority: master.
type IdentityTruth struct {
	VolumeID        string
	ReplicaID       string
	Epoch           uint64
	EndpointVersion uint64
	DataAddr        string
	CtrlAddr        string
	MemberPresent   bool
	PrimaryStartLSN uint64 // see AssignmentObserved.PrimaryStartLSN
}

// ProbeStatus represents the current reachability state.
type ProbeStatus string

const (
	ProbeUnknown     ProbeStatus = "unknown"
	ProbeProbing     ProbeStatus = "probing"
	ProbeReachable   ProbeStatus = "reachable"
	ProbeUnreachable ProbeStatus = "unreachable"
)

// ContactKind represents the type of last successful contact.
type ContactKind string

const (
	ContactNone    ContactKind = "none"
	ContactShip    ContactKind = "ship"
	ContactBarrier ContactKind = "barrier"
	ContactProbe   ContactKind = "probe"
	ContactCtrlAck ContactKind = "ctrl_ack"
)

// ReachabilityTruth: can primary talk to the replica. Authority: primary.
type ReachabilityTruth struct {
	Status                  ProbeStatus
	LastContactKind         ContactKind
	ObservedEndpointVersion uint64
	TransportEpoch          uint64

	// FencedEpoch is the highest epoch for which a FenceAtEpoch
	// barrier has completed successfully on the replica's lineage
	// gate. Bumped by applyFenceCompleted; reset on identity change.
	// Used by decide() to gate PublishHealthy on the R>=H branch:
	// caught-up handoff is only considered safe once the replica's
	// lineage gate has observed the new epoch via mutating traffic
	// (the fence barrier). Engine-internal; not exposed in
	// ReplicaProjection.
	FencedEpoch uint64
}

// RecoveryDecision represents the recovery classification.
type RecoveryDecision string

const (
	DecisionUnknown RecoveryDecision = "unknown"
	DecisionNone    RecoveryDecision = "none"
	DecisionCatchUp RecoveryDecision = "catch_up"
	DecisionRebuild RecoveryDecision = "rebuild"
)

// RecoveryTruth: what recovery is needed. Authority: primary.
type RecoveryTruth struct {
	// FactsMissing preserves an all-zero probe's unknown confidence even
	// while R retains already-confirmed durable progress.
	FactsMissing bool
	// Diverged is the last probe's word that the replica holds entries that
	// the primary never had: a rebuild, whatever R, S and H say. A completed
	// rebuild clears it.
	Diverged bool
	// RebuiltAt is when the last rebuild completed, in the replica's session
	// order. A Diverged read before it says nothing about the rebuilt replica.
	RebuiltAt      uint64
	R              uint64 // replica durable/achieved boundary
	S              uint64 // primary recoverable start boundary (WAL tail)
	H              uint64 // primary target boundary (head)
	Decision       RecoveryDecision
	DecisionReason string

	// DurableAckR is the latest replica durable-ack frontier observed
	// by the engine. It is progress telemetry for lag policy and WAL
	// release authority, not a recovery-class predicate by itself.
	DurableAckR             uint64
	DurableAckKnown         bool
	DurableAckPrimaryH      uint64
	DurableAckStalledSample int

	// LagDecision records the latest coordinator interpretation of durable
	// ack progress. This is policy state only; the raw recovery class still
	// comes from R/S/H facts and ClassifyProgress.
	LagDecision LagDecision

	// RecoveryWindowClosed is set when a catch-up/rebuild session closes
	// successfully. For rebuild, SessionClosedCompleted is the aggregate
	// receiver proof that base + WAL + barrier closed; engine does not
	// need a separate base-complete event in this slice.
	RecoveryWindowClosed bool

	// PostCloseDurableAckKnown means the primary observed durable progress
	// after the recovery window closed. A recovered replica is not ready
	// for publication until this confirms live-feed continuity beyond the
	// recovery close point.
	PostCloseDurableAckKnown bool
	PostCloseDurableAckR     uint64

	// Attempts tracks how many StartCatchUp / StartRecovery commands
	// the engine has emitted for the current Decision. Engine
	// SessionFailed handler increments on close-with-non-recycled-
	// error; cleared by SessionCompleted (success), by ErrWALRecycled
	// escalation (Decision flips to Rebuild), and by identity changes
	// (Recovery is reset wholesale).
	//
	// Per T4c-2 G-1 §4.1 architect Option B (retry budget lives in
	// RuntimePolicy) + T4c-3 retry-loop wiring (round-38, this batch):
	// when Attempts exceeds DefaultRuntimePolicyFor(kind).MaxRetries,
	// the engine stops emitting fresh StartCatchUp and either escalates
	// to Rebuild (if applicable) or falls back to Degraded.
	Attempts int

	// RebuildPinned makes the rebuild decision sticky against probe
	// re-classification. Set by:
	//   - WALRecycled escalation (catch-up failed because primary
	//     truncated the requested LSN range — gap is unrecoverable
	//     via WAL replay)
	//   - SessionClosedFailed.FailureKind == Diverged (the replica holds
	//     entries that the primary never had)
	//   - catch-up retry-budget exhaustion (round-47:
	//     INV-REPL-CATCHUP-EXHAUSTION-ESCALATES-TO-REBUILD)
	// Cleared by:
	//   - successful rebuild SessionCompleted
	//   - identity change / assignment reset
	//
	// While set, decide() forces Decision=Rebuild regardless of
	// R/S/H — pins INV-REPL-REBUILD-DECISION-STICKY so a stale
	// auto-probe arriving mid-flight cannot downgrade back to
	// CatchUp before the rebuild lands.
	RebuildPinned bool
}

// SessionKind identifies the type of recovery session.
type SessionKind string

const (
	SessionNone    SessionKind = ""
	SessionCatchUp SessionKind = "catch_up"
	SessionRebuild SessionKind = "rebuild"
)

// SessionPhase tracks the lifecycle of a recovery session.
type SessionPhase string

const (
	PhaseNone      SessionPhase = "" // zero value = no session
	PhaseStarting  SessionPhase = "starting"
	PhaseRunning   SessionPhase = "running"
	PhaseCompleted SessionPhase = "completed"
	PhaseFailed    SessionPhase = "failed"
)

// SessionTruth: is there an active recovery contract. Authority: session owner.
type SessionTruth struct {
	SessionID     uint64
	Kind          SessionKind
	FrontierHint  uint64
	TargetLSN     uint64 // legacy alias for FrontierHint
	AchievedLSN   uint64
	Phase         SessionPhase
	FailureReason string
}

// PublicationTruth: what to project outward. Derived, never fed back.
type PublicationTruth struct {
	Publishable    bool
	Healthy        bool
	Degraded       bool
	NeedsAttention bool
}
