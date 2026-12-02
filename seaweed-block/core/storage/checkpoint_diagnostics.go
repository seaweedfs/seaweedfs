package storage

import (
	"errors"
	"log"
	"syscall"
	"time"
)

// CheckpointPersistenceStatus counts flusher checkpoint calls in this open.
// Success includes a safely clamped/unchanged checkpoint; it is not a slot-write
// count. Advances counts only the successes that moved the persisted
// CheckpointLSN, and LastAdvance is when the latest one did (zero: none in
// this open), so a starved checkpoint shows Successes rising while
// LastAdvance stays frozen. Fields are cumulative atomic observations, not a
// coherent frontier.
//
// The reclaim fields tell slow reclaim from none: a write waiting for WAL
// space sees progress when the checkpoint advances (Advances, LastAdvance,
// ReclaimedBytes) or the cycle in progress writes extent bytes
// (CycleExtentBytes, LastExtentWrite); FlusherPhase says what the flusher is
// doing or waits on.
type CheckpointPersistenceStatus struct {
	Successes        uint64               // checkpoint calls that succeeded (including unchanged ones)
	Refusals         uint64               // checkpoint calls refused because the map coverage was stale
	Failures         uint64               // checkpoint calls that failed with an error
	CheckpointLSN    uint64               // the persisted checkpoint LSN
	Advances         uint64               // successes that moved CheckpointLSN forward
	LastAdvance      time.Time            // when the latest advance happened; zero if none in this open
	ReclaimedBytes   uint64               // WAL bytes the checkpoint advances released in this open
	BoundedCycles    uint64               // flusher cycles that stopped at the batch bound (a sixteenth of the WAL) with entries left for the next
	FlusherPhase     string               // idle, drain_held (before the chunk layer attaches), wal_sync (every dirty entry above the synced WAL), writing, extent_sync or checkpoint
	CycleStarted     time.Time            // when the flusher cycle in progress started; zero when none is
	CycleExtentBytes uint64               // extent bytes the cycle in progress (or the latest) has written
	LastExtentWrite  time.Time            // when the flusher last wrote extent bytes; zero if never in this open
	CheckpointSteps  CheckpointStepStatus // the checkpoint's step in progress and its per-step time, count and bytes
	FencePunched     uint64               // WAL fence bytes deallocated by hole punching in this open, counted after the fsync
	FenceZeroed      uint64               // WAL fence bytes written as zeros in this open (no hole punching), counted after the fsync
	FenceSkips       uint64               // recovery fences skipped: the same range was fenced in this open with no WAL write since
}

// ReclaimProgress is the flusher's reclaim progress for a write waiting for
// WAL space. It reads atomics only, never a store lock, so it answers while a
// cycle or a publication holds one. A waiter sees progress when ReclaimedBytes
// or ExtentBytes moves.
type ReclaimProgress struct {
	ReclaimedBytes uint64 // WAL bytes made reusable in this open: the moves of the same-nonce reuse floor (the lower of both descriptor slots' retained tails) at the flusher's checkpoints
	Advances       uint64 // checkpoint advances in this open
	ExtentBytes    uint64 // extent bytes the flusher wrote in this open
	Phase          string // the flusher's phase (CheckpointPersistenceStatus.FlusherPhase)
}

func (s *WALStore) ReclaimProgress() ReclaimProgress {
	if s.flusher == nil {
		return ReclaimProgress{Phase: flusherPhaseNames[flusherIdle]}
	}
	i := &s.flusher.instr
	return ReclaimProgress{
		ReclaimedBytes: i.reclaimedBytes.Load(),
		Advances:       i.checkpointAdvances.Load(),
		ExtentBytes:    i.extentWriteBytes.Load(),
		Phase:          i.phaseName(),
	}
}

func (s *WALStore) CheckpointPersistence() CheckpointPersistenceStatus {
	if s.flusher == nil {
		return CheckpointPersistenceStatus{CheckpointLSN: s.CheckpointLSN()}
	}
	i := &s.flusher.instr
	st := CheckpointPersistenceStatus{
		Successes:     i.checkpointSuccesses.Load(),
		Refusals:      i.checkpointRefusals.Load(),
		Failures:      i.checkpointFailures.Load(),
		CheckpointLSN: s.CheckpointLSN(),
		Advances:      i.checkpointAdvances.Load(),

		ReclaimedBytes:   i.reclaimedBytes.Load(),
		BoundedCycles:    i.boundedCycles.Load(),
		FlusherPhase:     i.phaseName(),
		CycleExtentBytes: i.cycleExtentBytes.Load(),
		CheckpointSteps:  s.ckpt.status(),
		FencePunched:     s.fencePunchedBytes.Load(),
		FenceZeroed:      s.fenceZeroBytes.Load(),
		FenceSkips:       s.fenceSkips.Load(),
	}
	if ns := i.checkpointLastAdvanceNanos.Load(); ns != 0 {
		st.LastAdvance = time.Unix(0, ns)
	}
	if ns := i.cycleStartNanos.Load(); ns != 0 {
		st.CycleStarted = time.Unix(0, ns)
	}
	if ns := i.lastExtentWriteNanos.Load(); ns != 0 {
		st.LastExtentWrite = time.Unix(0, ns)
	}
	return st
}

// recordCheckpoint classifies one flusher checkpoint call; before and after
// are the persisted CheckpointLSN around it.
func (i *flusherInstrumentation) recordCheckpoint(err error, before, after uint64, now time.Time) {
	switch {
	case err == nil:
		i.checkpointSuccesses.Add(1)
		if after > before {
			i.checkpointAdvances.Add(1)
			i.checkpointLastAdvanceNanos.Store(now.UnixNano())
		}
	case errors.Is(err, ErrMapCoverageStale):
		i.checkpointRefusals.Add(1)
	default:
		i.checkpointFailures.Add(1)
	}
}

type mapCoverageRefusal string

func (r mapCoverageRefusal) Error() string { return ErrMapCoverageStale.Error() + ": " + string(r) }
func (r mapCoverageRefusal) Unwrap() error { return ErrMapCoverageStale }

// Owned exclusively by the flusher run loop; no storage lock or I/O ordering
// changes. Terminal errors are never rate limited; a retried ENOSPC is.
type checkpointLogLimiter struct {
	last       time.Time
	suppressed uint64
	// A full local disk fails every retry with ENOSPC; one line per 30 s.
	noSpaceLast       time.Time
	noSpaceSuppressed uint64
}

func (l *checkpointLogLimiter) report(err error, now time.Time) {
	// A latched store fault is terminal even when ENOSPC is its cause: it is
	// logged every time. Only a retried ENOSPC (no RecoveryFailure) is limited.
	var terminal *RecoveryFailure
	if errors.Is(err, syscall.ENOSPC) && !errors.As(err, &terminal) {
		if !l.noSpaceLast.IsZero() && now.Sub(l.noSpaceLast) < 30*time.Second {
			l.noSpaceSuppressed++
			return
		}
		log.Printf("storage: flusher: local disk full, retrying suppressed=%d: %v", l.noSpaceSuppressed, err)
		l.noSpaceLast, l.noSpaceSuppressed = now, 0
		return
	}
	if !errors.Is(err, ErrMapCoverageStale) {
		log.Printf("storage: flusher: %v", err)
		return
	}
	if !l.last.IsZero() && now.Sub(l.last) < 30*time.Second {
		l.suppressed++
		return
	}
	var reason mapCoverageRefusal
	if !errors.As(err, &reason) {
		reason = "unspecified"
	}
	log.Printf("storage: flusher: checkpoint deferred reason=%s suppressed=%d: %v", string(reason), l.suppressed, err)
	l.last, l.suppressed = now, 0
}
