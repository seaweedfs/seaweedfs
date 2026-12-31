package engine

// Event is the input vocabulary for the mini engine.
// Each event carries bounded facts from one authority domain.
type Event interface {
	eventKind() string
}

// --- Identity events (authority: master) ---

// AssignmentObserved: master assigned this replica to the volume.
type AssignmentObserved struct {
	VolumeID        string
	ReplicaID       string
	Epoch           uint64
	EndpointVersion uint64
	DataAddr        string
	CtrlAddr        string
	// PrimaryStartLSN is this primary's durable LSN when it took the primary
	// role at Epoch; 0 = not known, or the replica was in sync with it then.
	// Entries a replica holds above it from an older epoch were never
	// acknowledged (a divergent tail).
	PrimaryStartLSN uint64
}

func (AssignmentObserved) eventKind() string { return "AssignmentObserved" }

// EndpointObserved: master updated the replica's endpoint.
type EndpointObserved struct {
	ReplicaID       string
	EndpointVersion uint64
	DataAddr        string
	CtrlAddr        string
}

func (EndpointObserved) eventKind() string { return "EndpointObserved" }

// ReplicaRemoved: master removed this replica from the roster.
type ReplicaRemoved struct {
	ReplicaID string
	Reason    string
}

func (ReplicaRemoved) eventKind() string { return "ReplicaRemoved" }

// --- Reachability events (authority: primary) ---

// ProbeSucceeded: primary confirmed transport contact with replica.
type ProbeSucceeded struct {
	ReplicaID       string
	EndpointVersion uint64
	TransportEpoch  uint64
}

func (ProbeSucceeded) eventKind() string { return "ProbeSucceeded" }

// ProbeFailed: primary could not reach the replica.
type ProbeFailed struct {
	ReplicaID       string
	EndpointVersion uint64
	TransportEpoch  uint64
	Reason          string
}

func (ProbeFailed) eventKind() string { return "ProbeFailed" }

// --- Recovery-fact events (authority: primary) ---

// RecoveryFactsObserved: primary reports the R/S/H boundaries.
type RecoveryFactsObserved struct {
	ReplicaID       string
	EndpointVersion uint64
	TransportEpoch  uint64
	R               uint64 // replica durable boundary
	S               uint64 // primary WAL tail (recoverable start)
	H               uint64 // primary head (target)
	Diverged        bool   // the replica holds entries that the primary never had
	ObservedAt      uint64 // when Diverged was read, in the replica's session order
}

func (RecoveryFactsObserved) eventKind() string { return "RecoveryFactsObserved" }

// DurableAckObserved reports a replica durable frontier learned from
// recovery-session feedback (for example BaseBatchAck). It is not probe
// reachability and does not by itself decide health or start recovery.
type DurableAckObserved struct {
	ReplicaID       string
	EndpointVersion uint64
	TransportEpoch  uint64
	DurableLSN      uint64
	PrimaryTailLSN  uint64
	PrimaryHeadLSN  uint64
}

func (DurableAckObserved) eventKind() string { return "DurableAckObserved" }

// --- Session events (authority: session owner / executor) ---

// SessionPrepared: a recovery session has been planned but not started.
type SessionPrepared struct {
	ReplicaID    string
	SessionID    uint64
	Kind         SessionKind
	FrontierHint uint64
	// TargetLSN is a legacy alias kept while adapter/executor/wire
	// vocabulary migrates. Prefer FrontierHint for new engine code.
	TargetLSN uint64
}

func (SessionPrepared) eventKind() string { return "SessionPrepared" }

// SessionStarted: the recovery session began execution.
type SessionStarted struct {
	ReplicaID string
	SessionID uint64
}

func (SessionStarted) eventKind() string { return "SessionStarted" }

// SessionProgressObserved: the session made progress.
type SessionProgressObserved struct {
	ReplicaID   string
	SessionID   uint64
	AchievedLSN uint64
}

func (SessionProgressObserved) eventKind() string { return "SessionProgressObserved" }

// SessionClosedCompleted: the session finished successfully.
// This is one of only two terminal session events.
type SessionClosedCompleted struct {
	ReplicaID   string
	SessionID   uint64
	AchievedLSN uint64
	ClosedAt    uint64 // when it finished, in the replica's session order
}

func (SessionClosedCompleted) eventKind() string { return "SessionClosedCompleted" }

// RecoveryFailureKind is the engine-owned classification of why a
// recovery session failed. Engine MUST NOT import core/storage —
// substrate-side classification (`storage.StorageRecoveryFailureKind`)
// is mapped at the transport boundary into this engine-local enum.
//
// Per architect kickoff §9.3 + T4d mini-plan v0.3 boundary discipline:
// engine consumes its own type; storage owns its type; transport does
// the mapping. See `feedback_engine_no_storage_import.md`.
type RecoveryFailureKind int

const (
	// RecoveryFailureUnknown — default zero value; treat as generic
	// failure (retryable per RecoveryRuntimePolicy.MaxRetries).
	RecoveryFailureUnknown RecoveryFailureKind = iota

	// RecoveryFailureWALRecycled — substrate's retention boundary
	// crossed. Engine escalates to Decision=Rebuild (skips retry
	// budget; tier-class change).
	RecoveryFailureWALRecycled

	// RecoveryFailureTransport — transport / connection error.
	// Retryable up to RecoveryRuntimePolicy.MaxRetries.
	RecoveryFailureTransport

	// RecoveryFailureSubstrateIO — substrate IO failure during the
	// scan (read error, decode error mid-scan). Retryable.
	RecoveryFailureSubstrateIO

	// RecoveryFailureTargetNotReached — legacy diagnostic for old
	// catch-up senders that explicitly failed a target-band compare.
	// Current recover(a) transport should prefer concrete causes such
	// as WALRecycled, ack-behind-last-sent (Transport), or SubstrateIO.
	// Retryable while the legacy kind remains accepted.
	RecoveryFailureTargetNotReached

	// RecoveryFailureStartTimeout — adapter watchdog: executor
	// never signaled SessionStart within the configured window.
	// Engine's applySessionFailed BYPASSES retry for this kind
	// (executor never started; retrying an unreachable executor
	// doesn't help).
	RecoveryFailureStartTimeout

	// RecoveryFailureSessionInvalidated — session canceled by
	// control path (identity changed, peer removed, etc.). Not
	// retried as a recovery failure; engine handles via the
	// invalidation path.
	RecoveryFailureSessionInvalidated

	// RecoveryFailurePinUnderRetention — mid-session contract
	// violation observed by sender: a `BaseBatchAck` arrived with
	// `AcknowledgedLSN` below primary's current S boundary, so
	// `coord.SetPinFloor(replicaID, ack, primaryS)` returned the
	// typed `recovery.Failure(PinUnderRetention)`. The peer's
	// progress fell behind the primary's WAL retention while the
	// session was streaming — see INV-PIN-COMPATIBLE-WITH-RETENTION,
	// docs/recovery-pin-floor-wire.md §5, and feedback round-43
	// `INV-REPL-RECOVERY-STALE-ENTRY-SKIP-PER-LBA`.
	//
	// NOT RETRYABLE on the same lineage. Engine MUST treat this as
	// terminal for the active recovery: skip the retry budget,
	// emit `PublishDegraded`, and rely on the next probe to mint a
	// fresh lineage with `fromLSN ≥ current S`. Same shape as
	// `RecoveryFailureStartTimeout` — see `applySessionFailed` in
	// apply.go.
	//
	// Mapping ratified by architect 2026-04-29 (Option A: bug-fix
	// shape). Distinct from `RecoveryFailureWALRecycled` because
	// WALRecycled is a cold-start scan failure (escalates to
	// Rebuild); PinUnderRetention is a mid-session violation
	// (terminal for current lineage, no auto-escalation).
	RecoveryFailurePinUnderRetention

	// RecoveryFailureDiverged — the replica holds entries that this
	// primary's history does not have: a catch-up would leave them there
	// under a history that is not theirs. Only a rebuild replaces them, so
	// the engine escalates at once, as for WALRecycled.
	RecoveryFailureDiverged
)

// String returns the human-readable kind name for diagnostics. NOT
// parsed by anyone — typed branching uses the int constants directly.
func (k RecoveryFailureKind) String() string {
	switch k {
	case RecoveryFailureWALRecycled:
		return "WALRecycled"
	case RecoveryFailureTransport:
		return "Transport"
	case RecoveryFailureSubstrateIO:
		return "SubstrateIO"
	case RecoveryFailureTargetNotReached:
		return "TargetNotReached"
	case RecoveryFailureStartTimeout:
		return "StartTimeout"
	case RecoveryFailureSessionInvalidated:
		return "SessionInvalidated"
	case RecoveryFailurePinUnderRetention:
		return "PinUnderRetention"
	case RecoveryFailureDiverged:
		return "Diverged"
	default:
		return "Unknown"
	}
}

// SessionClosedFailed: the session failed.
// This is one of only two terminal session events.
//
// Per T4d-1 (architect HIGH v0.1 #1 + v0.3 boundary fix): `FailureKind`
// carries the typed classification engine branches on. `Reason` is
// DIAGNOSTIC TEXT ONLY — engine MUST NOT parse it. Engine reads
// `FailureKind` to decide retry vs escalate.
type SessionClosedFailed struct {
	ReplicaID   string
	SessionID   uint64
	FailureKind RecoveryFailureKind // typed branch field
	Reason      string              // DIAGNOSTIC TEXT ONLY — do NOT parse
}

func (SessionClosedFailed) eventKind() string { return "SessionClosedFailed" }

// SessionInvalidated: a session was invalidated due to stale state.
type SessionInvalidated struct {
	ReplicaID string
	SessionID uint64
	Reason    string
}

func (SessionInvalidated) eventKind() string { return "SessionInvalidated" }

// --- Fence events (authority: transport) ---

// FenceCompleted: a FenceAtEpoch command completed successfully —
// the replica's lineage gate has now observed this epoch via a
// barrier ack. Advances Reachability.FencedEpoch.
type FenceCompleted struct {
	ReplicaID       string
	Epoch           uint64
	EndpointVersion uint64
}

func (FenceCompleted) eventKind() string { return "FenceCompleted" }

// FenceFailed: a FenceAtEpoch command did not complete (timeout,
// dial failure, replica unreachable mid-barrier). Reachability.
// FencedEpoch is NOT advanced; the next probe will re-trigger
// decide(), which will re-emit FenceAtEpoch if the engine still
// thinks the replica is caught up under the newer epoch.
type FenceFailed struct {
	ReplicaID       string
	Epoch           uint64
	EndpointVersion uint64
	Reason          string
}

func (FenceFailed) eventKind() string { return "FenceFailed" }

// EventKind returns the string name of an event for tracing.
func EventKind(e Event) string {
	if e == nil {
		return "<nil>"
	}
	return e.eventKind()
}
