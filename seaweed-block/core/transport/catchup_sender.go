package transport

import (
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// StartCatchUp ships entries from the primary to the replica when
// the replica is behind but still within the primary's retained
// window. Runs asynchronously — calls OnSessionClose when done.
//
// This is one of the two byte-movement entry points of the data-sync
// institution; the other is StartRebuild. Both share session
// registration, conn lifecycle, and the barrier exchange, but each
// owns its own ship loop so the two protocols stay distinct.
// T4d-3: signature gains `fromLSN uint64` per G-1 §6.1 architect
// Option A. Engine populates `FromLSN = Recovery.R + 1`; sender
// scans from there. Sender does NOT add `+1` — the off-by-one
// "skip already-applied" policy lives at the engine.
func (e *BlockExecutor) StartCatchUp(replicaID string, sessionID, epoch, endpointVersion, fromLSN, frontierHint uint64) error {
	lineage := RecoveryLineage{
		SessionID:       sessionID,
		Epoch:           epoch,
		EndpointVersion: endpointVersion,
		FrontierHint:    frontierHint,
		TargetLSN:       frontierHint,
	}
	session, err := e.registerAsyncSession(lineage)
	if err != nil {
		return err
	}

	go func() {
		defer e.asyncWG.Done()
		achieved, err := e.doCatchUp(replicaID, session, fromLSN, frontierHint)
		e.finishSession(replicaID, session, achieved, err)
	}()
	return nil
}

// doCatchUp performs the T4c-2 catch-up muscle path:
//
//  1. dial the replica and ask for its history in a barrier: one that is
//     not this primary's is refused (requireSharedHistory)
//  2. stream the substrate's retained-WAL window via ScanLBAs starting
//     at the replica's flushed frontier; each entry ships as
//     MsgShipEntry carrying the session lineage
//  3. send MsgBarrierReq + read typed BarrierResponse. AchievedLSN is
//     the replica frontier observation; legacy catch-up closes when
//     the replica witnesses the last WAL entry this feeder actually
//     wrote, not when it crosses the compat target band.
//
// Substrate sub-mode is reported via storage.RecoveryMode (memo §5.1)
// in the success log line so operators can tell at a glance whether
// catch-up ran wal_replay (walstore) or state_convergence (smartwal).
//
// Error classes (G-1 §3 row #8 + INV-REPL-CATCHUP-TARGET-NOT-REACHED-
// VS-RECYCLED-DISTINGUISHED):
//   - storage.ErrWALRecycled wrapped → tier-class change; engine
//     SessionClose handler maps to peer NeedsRebuild (G-1 §4.3
//     Option B)
//   - errReplicaDiverged → no catch-up repairs it; the engine starts a
//     rebuild
//   - ack-behind-last-sent after clean scan → stream-level error;
//     engine retries until RecoveryRuntimePolicy.MaxRetries (G-1 §4.1)
//   - other stream errors → same retry path
//
// Hidden invariants honored:
//   - INV-REPL-CATCHUP-FEEDS-AVAILABLE-WAL — callback does not cap
//     entries at targetLSN; target remains a compat lineage band, not
//     a feeder stop line.
//   - INV-REPL-CATCHUP-LASTSENT-MONOTONIC — `lastSent` only advances
//     on successful frame write, so partial-progress achievedLSN is
//     surfaceable to the caller
//   - INV-REPL-CATCHUP-DEADLINE-PER-CALL-SCOPE — conn deadline is set
//     for each frame, cleared at exit; subsequent steady-state ships
//     start fresh
//
// Called by: BlockExecutor.StartCatchUp goroutine after registerSession
// returns. Owns: per-call conn deadline; ScanLBAs callback closure.
// Borrows: primaryStore (substrate handle for ScanLBAs); session
// (cancel channel + lineage).
func (e *BlockExecutor) doCatchUp(replicaID string, session *activeSession, fromLSN, frontierHint uint64) (uint64, error) {
	conn, err := net.DialTimeout("tcp", e.replicaAddr, 2*time.Second)
	if err != nil {
		return 0, fmt.Errorf("catch-up dial: %w", err)
	}
	if err := e.attachConn(session, conn); err != nil {
		_ = conn.Close()
		return 0, err
	}
	defer func() {
		e.detachConn(session, conn)
		// Clear the deadline so subsequent steady-state ships on the
		// same conn don't inherit it — INV-REPL-CATCHUP-DEADLINE-PER-
		// CALL-SCOPE.
		_ = conn.SetDeadline(time.Time{})
		_ = conn.Close()
	}()
	e.signalSessionStart(replicaID, session.lineage.SessionID)

	if err := e.requireSharedHistory(conn, session.lineage); err != nil {
		return 0, err
	}

	// Per-call deadline: for the lane start here, then for each entry. The
	// stream has none of its own: it is as long as the replica lacks entries.
	if err := conn.SetDeadline(time.Now().Add(recoveryConnTimeout)); err != nil {
		return 0, fmt.Errorf("catch-up set deadline: %w", err)
	}
	// The lane start states the LSN the catch-up starts after: the replica
	// takes its epoch-table mark only if its durable end is that LSN.
	// fromLSN is the first LSN to send (the engine's R + 1), so the catch-up
	// starts after fromLSN - 1, the replica end the engine's probe saw.
	after := uint64(0)
	if fromLSN > 0 {
		after = fromLSN - 1
	}
	if err := WriteMsg(conn, MsgRecoveryLaneStart, EncodeRecoveryLaneStart(session.lineage, after)); err != nil {
		return 0, fmt.Errorf("catch-up recovery lane start: %w", err)
	}

	// Replica's flushed LSN is what catch-up streams from. The
	// scan starts at fromLSN, inclusive: the first entry after the
	// replica's frontier. T4b probe handshake delivered the replica's R; the
	// engine's StartCatchUp command embeds H as the frontier hint.
	// V2 used `runCatchUpTo(replicaFlushedLSN, targetLSN)` (line 845);
	// V3's executor doesn't yet thread replicaFlushedLSN through
	// StartCatchUp — for muscle parity, we scan from 0 and let the
	// substrate decide what's retained (BlockStore returns nothing
	// at fromLSN >= H; walstore + smartwal return ErrWALRecycled at
	// retention boundary; substrate-internal filtering handles the
	// rest). This works because the replica's `acceptMutationLineage`
	// is idempotent on already-applied LSNs. T4c-3 integration tests
	// will cover the replicaFlushedLSN threading at the StartCatchUp
	// command boundary if needed.
	// T4d-3: scan from `fromLSN` (passed by caller, originating at
	// engine as Recovery.R + 1 per G-1 §6.1 architect Option A).
	// Sender does NOT add any further `+1` adjustment — the off-by-
	// one "skip already-applied LSN" policy lives at the engine
	// (INV-REPL-CATCHUP-FROMLSN-IS-REPLICA-FLUSHED-PLUS-1).
	//
	// Floor to 1: LSN=0 is not a real entry (substrates start
	// nextLSN at 1). smartwal's `oldestPreserved` defaults to 1 with
	// no recycling; ScanLBAs(0, ...) would trip `fromLSN <
	// oldestPreserved` and spuriously return ErrWALRecycled. The
	// floor is a sender-side belt-and-braces; engine should always
	// emit FromLSN >= 1 anyway.
	scanFromLSN := fromLSN
	if scanFromLSN == 0 {
		scanFromLSN = 1
	}
	var lastSent uint64
	scanErr := storage.ScanFrom(e.primaryStore, scanFromLSN, func(entry storage.RecoveryEntry) error {
		select {
		case <-session.cancel:
			return errSessionInvalidated
		default:
		}
		shipPayload := EncodeShipEntry(ShipEntry{
			Lineage: session.lineage,
			LBA:     entry.LBA,
			LSN:     entry.LSN,
			Data:    entry.Data,
		})
		if err := conn.SetDeadline(time.Now().Add(recoveryConnTimeout)); err != nil {
			return fmt.Errorf("ship LBA %d: set deadline: %w", entry.LBA, err)
		}
		if err := WriteMsg(conn, MsgShipEntry, shipPayload); err != nil {
			return fmt.Errorf("ship LBA %d: %w", entry.LBA, err)
		}
		// Only advance lastSent AFTER the write succeeds —
		// INV-REPL-CATCHUP-LASTSENT-MONOTONIC.
		lastSent = entry.LSN
		if e.stepDelay > 0 {
			time.Sleep(e.stepDelay)
		}
		return nil
	})

	if scanErr != nil {
		// Distinguish error classes — INV-REPL-CATCHUP-TARGET-NOT-
		// REACHED-VS-RECYCLED-DISTINGUISHED. ErrWALRecycled is a
		// tier-class change; other errors are stream-level.
		if errors.Is(scanErr, storage.ErrWALRecycled) {
			return lastSent, fmt.Errorf("catch-up: WAL recycled: %w", scanErr)
		}
		if errors.Is(scanErr, errSessionInvalidated) {
			return lastSent, errSessionInvalidated
		}
		return lastSent, fmt.Errorf("catch-up: stream error: %w", scanErr)
	}

	select {
	case <-session.cancel:
		return lastSent, errSessionInvalidated
	default:
	}
	// The final barrier carries this primary's epoch rows: the replica's
	// entries up to its end are now this primary's history.
	if err := conn.SetDeadline(time.Now().Add(recoveryConnTimeout)); err != nil {
		return lastSent, fmt.Errorf("catch-up barrier: set deadline: %w", err)
	}
	req := EncodeLineage(session.lineage)
	if e.epochs != nil {
		req = append(req, EncodeEpochRows(e.epochs.Rows())...)
	}
	if err := WriteMsg(conn, MsgBarrierReq, req); err != nil {
		return lastSent, fmt.Errorf("catch-up barrier: %w", err)
	}
	resp, err := recvBarrierResp(conn, recoveryConnTimeout)
	if err != nil {
		return lastSent, fmt.Errorf("catch-up barrier resp: %w", err)
	}

	// Barrier-as-terminator (G-1 §4.2 architect Option B):
	// `BarrierResponse.AchievedLSN` is the replica's frontier
	// observation. The feeder's closure responsibility is the bytes it
	// actually wrote in this session: lastSent. frontierHint remains in
	// lineage/logging as a compat band, but is not the close predicate.
	if lastSent > 0 && resp.AchievedLSN < lastSent {
		return lastSent, fmt.Errorf("catch-up: ack %d behind last sent %d (frontier_hint=%d)",
			resp.AchievedLSN, lastSent, frontierHint)
	}

	// Mode label surfacing (memo §5.1). T4d-4 part A: ask the
	// substrate via the new RecoveryMode() interface method (T4c §I
	// row 6). Replaces the T4c-2 duck-typed CheckpointLSN probe,
	// which the component framework's storage-wrap pattern masked.
	// Now wrap impls forward RecoveryMode() cleanly through the
	// embedded LogicalStorage interface.
	mode := e.primaryStore.RecoveryMode()
	log.Printf("executor: catch-up complete replica=%s recovery_mode=%s achieved=%d frontier_hint=%d last_sent=%d",
		replicaID, mode, resp.AchievedLSN, frontierHint, lastSent)
	return resp.AchievedLSN, nil
}

// errReplicaDiverged: the replica holds entries that this primary's history
// does not have.
var errReplicaDiverged = errors.New("the replica's history is not this primary's")

// requireSharedHistory asks the replica, in a barrier before the lane start,
// for its last data epoch and its end, and compares them with this primary's
// epoch table, as a heal does (nil table: nothing to compare). The engine
// chose the catch-up by the replica's end alone. The entries below that end
// may still be a former primary's own, and after the final barrier the replica
// would hold them under this primary's rows, where nothing finds them again.
// The request is the first frame on its connection, so it does not block; the
// answer has the bound of recvBarrierResp.
func (e *BlockExecutor) requireSharedHistory(conn net.Conn, lineage RecoveryLineage) error {
	if e.epochs == nil {
		return nil
	}
	if err := WriteMsg(conn, MsgBarrierReq, EncodeLineage(lineage)); err != nil {
		return fmt.Errorf("catch-up history: %w", err)
	}
	resp, err := recvBarrierResp(conn, recoveryConnTimeout)
	if err != nil {
		return fmt.Errorf("catch-up history: %w", err)
	}
	if end, shared := e.epochs.SharedEnd(resp.LastDataEpoch, resp.LastDataFirstLSN, resp.AchievedLSN); !shared {
		return fmt.Errorf("catch-up: %w (last data epoch %d, end %d; shared up to %d)", errReplicaDiverged, resp.LastDataEpoch, resp.AchievedLSN, end)
	}
	return nil
}
