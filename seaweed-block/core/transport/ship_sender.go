package transport

import (
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/internal/logging"
)

type LiveWriteDisposition int

const (
	LiveWriteEmitted LiveWriteDisposition = iota
	LiveWriteRetained
	// LiveWriteNotEmitted: the steady shipper took the entry but wrote
	// nothing (it skipped it at or below its cursor, or had no
	// connection). The entry stays in the primary's WAL.
	LiveWriteNotEmitted
)

// shipWriteDeadline bounds Ship's TCP write so a dead replica can't
// wedge the caller on the ~120s TCP retransmission timeout.
// Matches V2 WALShipper.Ship (wal_shipper.go:240) verbatim.
const shipWriteDeadline = 3 * time.Second

// shipDialTimeout bounds the lazy-dial window inside Ship when an
// already-registered session has no attached conn yet. Matches V2
// WALShipper.ensureDataConn (wal_shipper.go:636) verbatim.
const shipDialTimeout = 3 * time.Second

// Ship sends one WAL entry live to the named replica over the session's
// attached data connection. Fire-and-forget: no per-entry ack at this
// layer — durability closure is T4b concern (Barrier / sync_all).
//
// Session contract: the session for lineage.SessionID MUST already be
// registered (e.g., from a prior Probe / StartCatchUp / StartRebuild /
// future steady-state attach). Ship does NOT auto-register from the
// incoming lineage — doing so would weaken the accepted-lineage model
// that the epoch fence depends on. If the session exists but has no
// attached conn yet, Ship lazy-dials e.replicaAddr and attaches. This
// preserves the V2 transport-muscle lazy-dial seam (wal_shipper.go:632
// ensureDataConn) at the V3 V2-faithful location (§0-B Stability-
// Locality rule).
//
// On dial or write failure, Ship returns error. The peer layer
// (ReplicaPeer.ShipEntry, T4a-3) translates the error to peer-state
// Degraded + Invalidate(reason). This is the architect-revised seam:
// V3 BlockExecutor does not own ReplicaState, so V2's silent
// return-nil-after-markDegraded cannot be literal-ported without a
// concrete executor→peer failure callback — error return is the
// correct V3-layering substitute (see v3-phase-15-t4a-2-g1-v2-read.md
// §6 architect review).
//
// Called by: ReplicaPeer.ShipEntry (T4a-3) on behalf of
// ReplicationVolume.OnLocalWrite fan-out.
// Owns: per-write deadline on the session's conn; lazy dial + attach
// of the session's data conn when missing.
// Borrows: session (by SessionID lookup); data slice — caller retains,
// Ship does not mutate and does not retain past return.
//
// Invariants preserved from V2 WALShipper.Ship:
//   - Lazy dial on missing conn (wal_shipper.go:632-643): same trigger,
//     same 3s DialTimeout; attach-under-mu races resolved by "first
//     winner keeps" semantics.
//   - Epoch-== silent drop (L1 §2.1 invariant #2, wal_shipper.go:217-221):
//     entries whose lineage.Epoch does not match the session's accepted
//     epoch return nil without writing anything to the wire.
//   - 3s write deadline (wal_shipper.go:240): byte-identical bound.
func (e *BlockExecutor) Ship(replicaID string, lineage RecoveryLineage, lba uint32, lsn uint64, data []byte) error {
	_, err := e.FeedLiveWrite(replicaID, lineage, true, lba, lsn, data)
	return err
}

// FeedLiveWrite is the single primary-side ingress for one committed WAL
// fact toward a peer. It owns the route decision between an active
// recovery session and the legacy steady sender. Health state is a hint:
// when allowSteady is false and no recovery session claims the write, the
// WAL fact is retained in the primary WAL for future recovery instead of
// being emitted on the legacy steady connection.
func (e *BlockExecutor) FeedLiveWrite(replicaID string, lineage RecoveryLineage, allowSteady bool, lba uint32, lsn uint64, data []byte) (LiveWriteDisposition, error) {
	// Global single-emitter gate: an active recovery session owns the
	// peer's live WAL egress. Ship must not fall through to the legacy
	// steady MsgShip path because that path mutates the resident
	// WalShipper's emit context. During recovery, every live write must
	// enter through the active session sink so the one monotonic cursor
	// speaks through one wire profile.
	if e.dualLane != nil && e.dualLane.Bridge.HasRegisteredSession(recovery.ReplicaID(replicaID)) {
		wrote, err := e.dualLane.Bridge.PushLiveWrite(recovery.ReplicaID(replicaID), lba, lsn, data)
		if err == nil {
			// Emitted only if this push wrote it; the answer comes back
			// from the same call through bridge, sender and sink.
			if !wrote {
				logging.Debugf("transport: live write not emitted replica=%s lsn=%d route=recovery", replicaID, lsn)
				return LiveWriteNotEmitted, nil
			}
			return LiveWriteEmitted, nil
		}
		if errors.Is(err, recovery.ErrSessionNotLiveReady) {
			logging.Debugf("transport: live write retained replica=%s lsn=%d (recovery session registered but not live-ready)",
				replicaID, lsn)
			return LiveWriteRetained, nil
		}
		if errors.Is(err, ErrSinkBarrierSealed) {
			logging.Debugf("transport: live write retained replica=%s lsn=%d (recovery barrier cut established)",
				replicaID, lsn)
			return LiveWriteRetained, nil
		}
		if errors.Is(err, recovery.ErrNoActiveSession) {
			// Bridge sender-map deletion raced with our registered-session
			// snapshot. Recovery no longer owns this write; use the steady
			// path below.
		} else if !errors.Is(err, ErrSinkSealed) {
			return LiveWriteRetained, err
		}
		// The bridge map can briefly outlive sink.EndSession. Once
		// ErrSinkSealed is visible, RecoverySink has already restored
		// the steady emit context; fall through to the normal steady
		// Ship path instead of treating a closing session as having
		// claimed this live write.
	}
	if !allowSteady {
		logging.Debugf("transport: live write retained replica=%s lsn=%d (steady disallowed; recovery will replay)",
			replicaID, lsn)
		return LiveWriteRetained, nil
	}

	e.mu.Lock()
	session, ok := e.sessions[lineage.SessionID]
	if !ok || session == nil {
		e.mu.Unlock()
		return LiveWriteRetained, fmt.Errorf("transport: ship: no session for replica=%s sessionID=%d",
			replicaID, lineage.SessionID)
	}
	// Epoch-== fence. V2 wal_shipper.go:217-221 silent drop.
	// Source of epoch differs from V2 (V2: epochFn() callback; V3:
	// session.lineage.Epoch from registered session), but semantic is
	// identical — stale-epoch entries never reach the wire.
	if lineage.Epoch != session.lineage.Epoch {
		sessionEpoch := session.lineage.Epoch
		e.mu.Unlock()
		log.Printf("transport: ship: dropping LSN=%d replica=%s stale epoch %d (session epoch %d)",
			lsn, replicaID, lineage.Epoch, sessionEpoch)
		return LiveWriteRetained, nil
	}
	conn := session.conn
	e.mu.Unlock()

	// Lazy dial if the registered session has no conn attached yet.
	// Done outside e.mu so a slow dial doesn't wedge other sessions.
	if conn == nil {
		log.Printf("transport: ship lazy-dial replica=%s addr=%s sessionID=%d lsn=%d",
			replicaID, e.replicaAddr, lineage.SessionID, lsn)
		dialed, err := net.DialTimeout("tcp", e.replicaAddr, shipDialTimeout)
		if err != nil {
			log.Printf("transport: ship lazy-dial FAILED replica=%s addr=%s: %v",
				replicaID, e.replicaAddr, err)
			return LiveWriteRetained, fmt.Errorf("transport: ship: dial replica=%s sessionID=%d: %w",
				replicaID, lineage.SessionID, err)
		}
		log.Printf("transport: ship lazy-dial ok replica=%s addr=%s",
			replicaID, e.replicaAddr)
		// Re-acquire lock to attach. Handle three races:
		//   1. Session invalidated between release+reacquire → drop our conn.
		//   2. Another Ship already dialed and attached → use theirs, drop ours.
		//   3. We win → install our conn.
		e.mu.Lock()
		current, stillActive := e.sessions[lineage.SessionID]
		switch {
		case !stillActive || current != session:
			e.mu.Unlock()
			_ = dialed.Close()
			return LiveWriteRetained, fmt.Errorf("transport: ship: session %d invalidated during dial",
				lineage.SessionID)
		case session.conn != nil:
			conn = session.conn
			e.mu.Unlock()
			_ = dialed.Close()
		default:
			session.conn = dialed
			conn = dialed
			e.mu.Unlock()
		}
	}

	// P1 delegation (architect P1 review #1 — encoding seam fix):
	// hand RAW `(lba, lsn, data)` to the per-replica WalShipper. The
	// shipper's EmitFunc owns `EncodeShipEntry` so the wire-frame
	// shape is the SAME whether the bytes came from steady-state
	// Ship() (here) or backlog ScanLBAs (P2 DrainBacklog). One
	// encoding seam = one wire format.
	//
	// Update the emit context (conn + lineage) BEFORE NotifyAppend
	// per the ordering invariant in updateWalShipperEmitContext doc.
	// The shipper's EmitFunc will WriteMsg under shipMu —
	// INV-NO-DOUBLE-LIVE + INV-MONOTONIC-CURSOR enforced at one
	// place.
	//
	// Per v3-recovery-wal-shipper-mini-plan.md §3 P1.
	// The entry must exist before its emit context is set (an update
	// without one is a no-op).
	_ = e.walShipperEntryFor(replicaID)
	e.updateWalShipperEmitContext(replicaID, conn, lineage, EmitProfileSteadyMsgShip)
	// The answer is this call's own: the instance that took the write says
	// whether it wrote it.
	entry := e.walShipperEntryFor(replicaID)
	wrote, err := entry.shipper.NotifyAppend(lba, lsn, data)
	if err != nil {
		return LiveWriteRetained, fmt.Errorf("transport: ship: write failed replica=%s lsn=%d: %w",
			replicaID, lsn, err)
	}
	if !wrote {
		logging.Debugf("transport: live write not emitted replica=%s lsn=%d route=steady", replicaID, lsn)
		return LiveWriteNotEmitted, nil
	}
	return LiveWriteEmitted, nil
}

// ResumeLive makes the live lane to replicaID continue from endLSN, the end
// the replica has just reported in a barrier on lineage's session: it installs
// that session's connection as the shipper's and sends the entries above endLSN
// through head (see WalShipper.resumeSteady). Every later write then follows in
// order, whoever sends it: FeedLiveWrite or the shipper's timer.
//
// The entries go out under lineage's epoch, so the caller has made sure that
// they are of it.
//
// Called by: ReplicaPeer.resumeLive, on the peer's one worker, right after the
// barrier.
func (e *BlockExecutor) ResumeLive(replicaID string, lineage RecoveryLineage, endLSN, head uint64) error {
	if e.HasRecoverySession(replicaID) {
		return fmt.Errorf("transport: resume live: replica=%s has a recovery session", replicaID)
	}
	conn := e.sessionConn(lineage)
	if conn == nil {
		return fmt.Errorf("transport: resume live: replica=%s sessionID=%d has no connection", replicaID, lineage.SessionID)
	}
	entry := e.walShipperEntryFor(replicaID)
	err := entry.shipper.resumeSteady(endLSN, head, func() bool {
		entry.emitCtxMu.Lock()
		replaced := entry.emitConn != conn
		entry.emitCtxMu.Unlock()
		e.updateWalShipperEmitContext(replicaID, conn, lineage, EmitProfileSteadyMsgShip)
		return replaced
	})
	if err != nil {
		return fmt.Errorf("transport: resume live: replica=%s from lsn=%d: %w", replicaID, endLSN+1, err)
	}
	return nil
}

// SendLiveDebt sends replicaID what its live lane has not sent up to lsn: a
// write that was dispatched to no peer, during a membership change. The caller
// is about to ask for a barrier at lsn, whose answer says what has arrived.
//
// Called by: a healthy peer's one worker, right before the barrier.
func (e *BlockExecutor) SendLiveDebt(replicaID string, lsn uint64) {
	e.walShipperEntryFor(replicaID).shipper.sendDebtBelow(lsn)
}

// LiveLaneOn reports whether the live lane to replicaID writes to the connection
// of lineage's session: only then has the replica got there what the lane sent.
func (e *BlockExecutor) LiveLaneOn(replicaID string, lineage RecoveryLineage) bool {
	conn := e.sessionConn(lineage)
	entry := e.walShipperEntryFor(replicaID)
	entry.emitCtxMu.Lock()
	defer entry.emitCtxMu.Unlock()
	return conn != nil && entry.emitConn == conn
}

// HasRecoverySession reports whether a dual-lane recovery session has the live
// lane to replicaID.
func (e *BlockExecutor) HasRecoverySession(replicaID string) bool {
	return e.dualLane != nil && e.dualLane.Bridge.HasRegisteredSession(recovery.ReplicaID(replicaID))
}

// sessionConn returns the connection of lineage's session, nil if it has none.
func (e *BlockExecutor) sessionConn(lineage RecoveryLineage) net.Conn {
	e.mu.Lock()
	defer e.mu.Unlock()
	if session := e.sessions[lineage.SessionID]; session != nil && session.lineage.Epoch == lineage.Epoch {
		return session.conn
	}
	return nil
}

// HasSession reports whether a session with the given SessionID is
// currently registered on the executor. Diagnostic / test accessor —
// used by core/replication tests to assert session lifecycle (e.g.,
// that a peer's Close invalidates its session). Not intended for
// production flow-control.
//
// Called by: core/replication tests (Opt-3 executor-teardown fence).
// Owns: read-only snapshot under e.mu.
// Borrows: nothing.
func (e *BlockExecutor) HasSession(sessionID uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.sessions[sessionID]
	return ok
}

// RegisterLiveShipSession registers a session for steady-state live
// shipping. The session is registered without a conn — Ship will
// lazy-dial replicaAddr on first call. This is the V3 "steady-state
// attach" lifecycle entry point; recovery commands use StartCatchUp
// / StartRebuild instead.
//
// Called by: ReplicaPeer constructor (core/replication, T4a-3).
// Owns: the new activeSession entry in the executor's sessions map.
// Borrows: lineage — caller retains. Caller is responsible for a
// matching InvalidateSession on peer teardown.
func (e *BlockExecutor) RegisterLiveShipSession(lineage RecoveryLineage) error {
	if _, err := e.registerSession(lineage); err != nil {
		return err
	}
	return nil
}

// attachShipSession registers a session + attaches the given conn for
// Ship dispatch. Test-only helper — production code registers sessions
// via the normal lifecycle (RegisterLiveShipSession / StartCatchUp /
// StartRebuild) and relies on Ship's lazy dial for the conn-attach
// step.
func (e *BlockExecutor) attachShipSession(lineage RecoveryLineage, conn net.Conn) error {
	sess, err := e.registerSession(lineage)
	if err != nil {
		return err
	}
	if err := e.attachConn(sess, conn); err != nil {
		return err
	}
	return nil
}

// registerShipSessionForTest is a test-only helper that registers a
// session WITHOUT attaching any conn. Lets tests exercise Ship's
// lazy-dial path against a registered session whose conn is nil.
func (e *BlockExecutor) registerShipSessionForTest(lineage RecoveryLineage) error {
	_, err := e.registerSession(lineage)
	return err
}
