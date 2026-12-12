package authority

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrWorkspaceRevoked means this line's revocation stop is durably recorded.
// Restarting that holder cannot restore its lease.
var ErrWorkspaceRevoked = errors.New("workspace lease: revocation ACK is recorded")

// leaseDerived is the part of a volume's lease view that is a pure function
// of published publisher state (derive). Writers recompute it under
// p.mu -> leaseMu at every point where an input changes, so that whenever
// p.mu is released the view equals derive(published) (INV-LEASE-VIEW-001).
type leaseDerived struct {
	bound         bool // an authority line exists for the volume
	replica       string
	incarnation   string // current line's process identity; renewal reads only leaseMu
	epoch         uint64
	ownerFromMove bool
	issuedHost    string // NewHost of the issued move that minted the line; "" if none
	leasePresent  bool
	revoking      bool
	ackRecorded   bool
	movePending   bool // the last workspace move is reserved, not issued
	uncertain     bool // a workspace write of the volume failed (INV-AUTH-UNCERTAIN-001)
	storeless     bool
	horizon       int64 // published Lease.ExpiresAtNS: read by nothing but replyExpiryNS's unreachable fallback
	maxSkewNS     int64
	lease         WorkspaceLease // the published (durable) lease
}

// leaseView is one volume's renewal state. Guarded by Publisher.leaseMu.
// deadline (the latest grant, or after a restart the restart floor
// restart+TTL; a barrier adds the skew bound to it) is owned by the view; d
// is derived.
type leaseView struct {
	d         leaseDerived
	deadline  time.Time
	extending bool // format level 0: an extender of this volume's horizon is admitted
}

// deriveLeaseLocked computes the derived lease view from published state.
// Caller holds p.mu.
func (p *Publisher) deriveLeaseLocked(volume string) leaseDerived {
	d := leaseDerived{uncertain: p.workspaceUncertain[volume], storeless: p.store == nil, maxSkewNS: int64(p.workspaceSkew(nil))}
	if _, line, ok := p.workspaceLineLocked(volume); ok {
		d.bound, d.replica, d.epoch = true, line.info.ReplicaID, line.info.Epoch
		d.incarnation = line.info.Incarnation
		d.issuedHost, d.ownerFromMove = line.info.ServerID, line.info.OwnerFromMove
	}
	if s := p.workspace[volume]; s != nil {
		d.ackRecorded = s.Ack != nil && s.Ack.ReplicaID == d.replica && s.Ack.Epoch == d.epoch
		d.movePending = len(s.Moves) > 0 && !s.Moves[len(s.Moves)-1].Issued
		if s.Lease != nil {
			d.leasePresent, d.revoking, d.horizon, d.lease = true, s.Lease.Revoking, s.Lease.ExpiresAtNS, *s.Lease
			d.maxSkewNS = int64(p.workspaceSkew(s.Lease))
		}
	}
	return d
}

// refreshLeaseViewLocked republishes the derived view of volume. Caller holds
// p.mu; this takes leaseMu (the only p.mu -> leaseMu edge besides deadline
// reads). Called at every mutation of a derive input: the authority line, the
// published workspace state, uncertainty, and closing.
func (p *Publisher) refreshLeaseViewLocked(volume string) {
	d := p.deriveLeaseLocked(volume)
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	lv := p.leaseViews[volume]
	if lv == nil {
		lv = &leaseView{}
		p.leaseViews[volume] = lv
	}
	lv.d = d
	// The view PublishedAuthorityLines reads moved: count it (leaseMu held).
	p.stateChanges.Add(1)
}

// publishIssuedLeaseLocked publishes an issued move's derived view (the new
// epoch and the new holder's lease) and that lease's initial deadline in one
// leaseMu section: a renewal of the new epoch sees both or neither, so the
// issue never lowers a deadline a renewal has raised. Caller holds p.mu.
func (p *Publisher) publishIssuedLeaseLocked(volume string, deadline time.Time) {
	d := p.deriveLeaseLocked(volume)
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	lv := p.leaseViews[volume]
	if lv == nil {
		lv = &leaseView{}
		p.leaseViews[volume] = lv
	}
	lv.d = d
	p.stateChanges.Add(1)
	if deadline.After(lv.deadline) {
		lv.deadline = deadline
	}
}

// leaseDeadlineLocked reads the granted deadline. Caller holds p.mu.
func (p *Publisher) leaseDeadlineLocked(volume string) time.Time {
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	if lv := p.leaseViews[volume]; lv != nil {
		return lv.deadline
	}
	return time.Time{}
}

// setLeaseDeadlineLocked replaces the deadline (restart rule) or,
// with raise, raises it to at least t (a grant). Caller holds p.mu.
func (p *Publisher) setLeaseDeadlineLocked(volume string, t time.Time, raise bool) {
	d := p.deriveLeaseLocked(volume)
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	lv := p.leaseViews[volume]
	if lv == nil {
		lv = &leaseView{d: d}
		p.leaseViews[volume] = lv
		p.stateChanges.Add(1)
	}
	if !raise || t.After(lv.deadline) {
		lv.deadline = t
	}
}

// replyExpiryNS is the expiry reported to a host: what was granted (the
// deadline), never a persisted value. Without a deadline (a published lease
// always has one) it reports 0, which gives the host no validity: fail
// closed.
//
// At format level 0 it is v1.0's: the granted deadline, never above the
// persisted horizon (min(horizon, deadline)).
func (lv *leaseView) replyExpiryNS(level uint32) int64 {
	if level == 0 {
		if lv.deadline.IsZero() {
			return lv.d.horizon
		}
		return min(lv.deadline.UnixNano(), lv.d.horizon)
	}
	if lv.deadline.IsZero() {
		return 0
	}
	return lv.deadline.UnixNano()
}

// deadlineValidity is the host validity a grant expiring at deadline leaves
// at now: deadline minus half the skew bound, capped at the TTL, never
// negative. Both times are this process's, so the difference uses their
// monotonic readings.
func (p *Publisher) deadlineValidity(deadline time.Time, maxSkewNS int64, now time.Time) time.Duration {
	skew := p.workspaceSkew(&WorkspaceLease{MaxClockSkewNS: maxSkewNS})
	return max(0, min(deadline.Add(-skew/2).Sub(now), p.workspaceTTL))
}

// WorkspaceLeaseReply returns the published lease with its expiry set to
// what was granted (the deadline), for replies that report a lease to a host
// or operator. ok is false without a lease.
func (p *Publisher) WorkspaceLeaseReply(volume string) (WorkspaceLease, bool) {
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	lv := p.leaseViews[volume]
	if lv == nil || !lv.d.leasePresent {
		return WorkspaceLease{}, false
	}
	l := lv.d.lease
	l.ExpiresAtNS = lv.replyExpiryNS(p.formatLevel)
	return l, true
}

// WorkspaceLeaseValidity reports host validity on the publisher clock, with
// the configured TTL and the larger configured/persisted skew bound.
// M2 grant/revoke ACK; INV-WS-FORCED-MOVE-HALF-SKEW-001.
func (p *Publisher) WorkspaceLeaseValidity(l WorkspaceLease) time.Duration {
	return p.workspaceLeaseValidityAt(l, p.workspaceNow())
}

func (p *Publisher) workspaceLeaseValidityAt(l WorkspaceLease, now time.Time) time.Duration {
	remaining := time.Unix(0, l.ExpiresAtNS).Add(-p.workspaceSkew(&l) / 2).Sub(now)
	return max(0, min(remaining, p.workspaceTTL))
}

// PublishedLine is a volume's committed authority line as the lease view
// publishes it.
type PublishedLine struct {
	ReplicaID string
	Epoch     uint64
	// IssuedHost is the target host of the issued move that minted this line;
	// "" when no issued move did (a placement or static topology line).
	IssuedHost    string
	OwnerFromMove bool
}

// Owner is TERM-HOLDER-001's single owner decision for a line (INV-AUTH-HOLDER-IDENTITY-001), shared by the master's
// workspaceLineOwner and the snapshot builder. Three outcomes:
//   - fromMove, server != "": a move minted the line on server;
//   - fromMove, server == "": a move minted it but its owner is unknown: no server may supply its facts;
//   - !fromMove: no move minted it; the caller uses placement / the accepted topology.
func (pl PublishedLine) Owner() (server string, fromMove bool) {
	if pl.OwnerFromMove || pl.IssuedHost != "" {
		return pl.IssuedHost, true
	}
	return "", false
}

// The snapshot builder binds a moved line's replica to its owner through this method; the production reader must
// provide it (a refactor dropping it is a build error, not a silent return to placement).
var _ lineOwnerReader = (*Publisher)(nil)

// PublishedAuthorityLine reads one committed line under leaf leaseMu. Identity
// checks on renewal must not wait for p.mu, which spans authority store I/O
// (INV-LEASE-VIEW-001, INV-WS-RENEW-NONBLOCKING-001).
func (p *Publisher) PublishedAuthorityLine(volume string) (PublishedLine, bool) {
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	lv := p.leaseViews[volume]
	if lv == nil || !lv.d.bound {
		return PublishedLine{}, false
	}
	return PublishedLine{ReplicaID: lv.d.replica, Epoch: lv.d.epoch, IssuedHost: lv.d.issuedHost, OwnerFromMove: lv.d.ownerFromMove}, true
}

// PublishedAuthorityLines returns the committed authority line of every
// volume that has one. It reads the lease views under the leaf leaseMu only:
// it never waits on p.mu, which writers hold across store writes, and it
// sees only state those writers already published (a reserved, unissued
// move never shows here).
func (p *Publisher) PublishedAuthorityLines() map[string]PublishedLine {
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	out := make(map[string]PublishedLine, len(p.leaseViews))
	for volume, lv := range p.leaseViews {
		if lv.d.bound {
			out[volume] = PublishedLine{ReplicaID: lv.d.replica, Epoch: lv.d.epoch, IssuedHost: lv.d.issuedHost, OwnerFromMove: lv.d.ownerFromMove}
		}
	}
	return out
}

// RenewWorkspaceLease answers a live holder from memory: it takes only the
// leaf leaseMu, does no I/O and never waits on p.mu or the store. The grant
// is now+TTL; nothing is written. A restarted master grants a different
// holder only once its restart floor (deadline restart + TTL, set at load)
// plus the skew bound has passed, so no durable horizon is needed. A first grant and an
// expired re-grant after the shared move barrier write synchronously.
func (p *Publisher) RenewWorkspaceLease(ctx context.Context, volume, holder string, epoch uint64, proofs ...FormatReadProof) (WorkspaceLease, error) {
	if err := ctx.Err(); err != nil {
		return WorkspaceLease{}, err
	}
	var proof FormatReadProof
	if len(proofs) > 0 {
		proof = proofs[0]
	}
	p.beforeWorkspaceGrantLock("renewal")
	p.leaseMu.Lock()
	now := p.workspaceNow() // read under leaseMu: the forced-barrier argument needs it
	unlock := p.leaseMu.Unlock
	if p.deleteReserved[volume] {
		unlock()
		return WorkspaceLease{}, ErrWorkspaceDeleteReserved
	}
	lv := p.leaseViews[volume]
	if lv == nil || !lv.d.bound || lv.d.replica != holder || lv.d.epoch != epoch {
		unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: stale authority")
	}
	if lv.d.revoking && lv.d.ackRecorded {
		unlock()
		return WorkspaceLease{}, ErrWorkspaceRevoked
	}
	if lv.d.movePending {
		unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: move pending")
	}
	if !lv.d.leasePresent {
		unlock() // never re-enter p.mu while holding the leaf
		return p.firstWorkspaceGrant(ctx, volume, holder, epoch, proof)
	}
	if lv.d.revoking { // tell the host to drain; never extend
		l := lv.d.lease
		l.ExpiresAtNS = lv.replyExpiryNS(p.formatLevel)
		unlock()
		return l, nil
	}
	if !now.Before(lv.deadline) || (p.formatLevel == 0 && now.UnixNano() >= lv.d.horizon) {
		unlock()
		return p.regrantWorkspaceLease(ctx, volume, holder, epoch, proof)
	}
	// Where the synchronous write used to refuse (persistWorkspaceLocked):
	// a renewal never bypasses uncertainty (INV-AUTH-UNCERTAIN-001).
	if lv.d.storeless || lv.d.uncertain {
		unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace durable store unavailable or uncertain")
	}
	// A live deadline does not prove that the caller is the capable process
	// checked by finalize: a replacement may already have reported level 0.
	// Validate its current report under this leaf lock, without I/O or mu.
	if err := p.formatReadProofError(proof, holder, epoch, lv.d.incarnation); err != nil {
		unlock()
		return WorkspaceLease{}, err
	}
	if p.formatLevel == 0 {
		return p.renewV100Locked(volume, holder, epoch, lv, now) // releases leaseMu
	}
	// The grant stays a time.Time with its monotonic reading: the deadline
	// it raises is what admission compares (this process's own clock); only
	// the reply carries wall nanoseconds.
	grant := now.Add(p.workspaceTTL)
	// A grant without positive host validity (expiry minus half the skew
	// bound, leaseFact) would make the host fence on an invalid reply and lose
	// its remaining validity; refuse with an error instead.
	if p.deadlineValidity(grant, lv.d.maxSkewNS, now) == 0 {
		skew := lv.d.maxSkewNS // the view is leaseMu's: read it before the unlock
		unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: a grant of %s leaves no host validity under skew bound %s", p.workspaceTTL, time.Duration(skew))
	}
	if grant.After(lv.deadline) {
		lv.deadline = grant
	}
	l := WorkspaceLease{ReplicaID: holder, Epoch: epoch, ExpiresAtNS: grant.UnixNano(), MaxClockSkewNS: lv.d.maxSkewNS}
	p.leaseMu.Unlock()
	return l, nil
}

// firstWorkspaceGrant creates a lease synchronously under p.mu (one write per
// assignment epoch) for an epoch that has none: a move issue already started
// its holder's lease. A host whose first renewal fails does not fence: it has
// no deadline yet and retries. The record's ExpiresAtNS is now+1.5*TTL, the
// form v1.0.x reads; this process's deadline is now+TTL.
func (p *Publisher) firstWorkspaceGrant(ctx context.Context, volume, holder string, epoch uint64, proof FormatReadProof) (WorkspaceLease, error) {
	p.beforeWorkspaceGrantLock("first grant")
	p.mu.Lock()
	if p.deleteReserved[volume] {
		p.mu.Unlock()
		return WorkspaceLease{}, ErrWorkspaceDeleteReserved
	}
	_, line, ok := p.workspaceLineLocked(volume)
	if !ok || line.info.ReplicaID != holder || line.info.Epoch != epoch {
		p.mu.Unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: stale authority")
	}
	if err := p.formatReadProofError(proof, holder, epoch, line.info.Incarnation); err != nil {
		p.mu.Unlock()
		return WorkspaceLease{}, err
	}
	s := cloneWorkspace(p.workspace[volume])
	if s == nil {
		s = &WorkspaceState{}
	}
	if len(s.Moves) > 0 && !s.Moves[len(s.Moves)-1].Issued {
		p.mu.Unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: move pending")
	}
	if s.Lease != nil {
		// Another writer created the lease after the view was read. Do not
		// re-enter the memory path from here (no mutual recursion): the host has
		// no deadline yet, so a failed first renewal does not fence it, and its
		// retry takes the memory path.
		p.mu.Unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: created concurrently; retry")
	}
	lease, grant := p.newWorkspaceLease(holder, epoch, p.workspaceNow())
	s.Lease = lease
	if err := p.persistWorkspaceLocked(volume, s); err != nil {
		p.mu.Unlock()
		return WorkspaceLease{}, err
	}
	p.setLeaseDeadlineLocked(volume, grant, true)
	p.mu.Unlock()
	return WorkspaceLease{ReplicaID: holder, Epoch: epoch, ExpiresAtNS: grant.UnixNano(), MaxClockSkewNS: lease.MaxClockSkewNS}, nil
}

// ErrWorkspaceWriterBusy is an expired re-grant that could not take the
// publisher lock. No lease was issued and the holder may retry.
var ErrWorkspaceWriterBusy = errors.New("workspace lease: authority writer busy; retry")

// INV-WS-LEASE-REGRANT-001: serialize an expired re-grant with move issue,
// reusing the forced-move barrier so the old process's validity is past.
// The live renewal path releases leaseMu before entering this writer.
func (p *Publisher) regrantWorkspaceLease(ctx context.Context, volume, holder string, epoch uint64, proof FormatReadProof) (WorkspaceLease, error) {
	p.beforeWorkspaceGrantLock("regrant")
	// INV-WS-RENEW-NONBLOCKING-001: a held writer refuses this attempt;
	// a returning process can retry after that writer has settled.
	if !p.mu.TryLock() {
		return WorkspaceLease{}, ErrWorkspaceWriterBusy
	}
	defer p.mu.Unlock()
	if p.deleteReserved[volume] {
		return WorkspaceLease{}, ErrWorkspaceDeleteReserved
	}
	if err := ctx.Err(); err != nil {
		return WorkspaceLease{}, err
	}
	_, line, ok := p.workspaceLineLocked(volume)
	s := cloneWorkspace(p.workspace[volume])
	if !ok || line.info.ReplicaID != holder || line.info.Epoch != epoch || s == nil || s.Lease == nil ||
		s.Lease.ReplicaID != holder || s.Lease.Epoch != epoch {
		return WorkspaceLease{}, fmt.Errorf("workspace lease: stale authority")
	}
	if err := p.formatReadProofError(proof, holder, epoch, line.info.Incarnation); err != nil {
		return WorkspaceLease{}, err
	}
	if s.Lease.Revoking || s.Ack != nil || (len(s.Moves) > 0 && !s.Moves[len(s.Moves)-1].Issued) {
		return WorkspaceLease{}, fmt.Errorf("workspace lease: revocation or move pending")
	}
	if p.store == nil || p.workspaceUncertain[volume] {
		return WorkspaceLease{}, fmt.Errorf("workspace durable store unavailable or uncertain")
	}
	_, now, err := p.forcedMoveBarrierLocked(volume, s.Lease)
	if err != nil {
		// The admission's predicate: the grant deadline plus skew (this
		// process's monotonic clock; after a restart, the restart floor),
		// measured from now. A client adds the result to its own request
		// start; it never compares clocks.
		skew := p.workspaceSkew(s.Lease)
		retry := max(p.leaseDeadlineLocked(volume).Add(skew).Sub(now), 0)
		if p.formatLevel == 0 {
			retry = max(retry, time.Unix(0, s.Lease.ExpiresAtNS).Add(skew).Sub(now))
		}
		return WorkspaceLease{}, &LeaseBarrierError{Until: now.Add(retry), RetryAfter: retry, err: err}
	}
	lease, grant := p.newWorkspaceLease(holder, epoch, now)
	if p.formatLevel == 0 {
		lease.ExpiresAtNS = max(lease.ExpiresAtNS, s.Lease.ExpiresAtNS) // v1.0: the horizon never drops
	}
	lease.MaxClockSkewNS = int64(p.workspaceSkew(s.Lease))
	s.Lease = lease
	if err := p.persistWorkspaceLocked(volume, s); err != nil {
		return WorkspaceLease{}, err
	}
	p.setLeaseDeadlineLocked(volume, grant, true)
	return WorkspaceLease{ReplicaID: holder, Epoch: epoch, ExpiresAtNS: grant.UnixNano(), MaxClockSkewNS: lease.MaxClockSkewNS}, nil
}

// newWorkspaceLease starts a lease at now: the grant (the deadline) is
// now+TTL. The record's ExpiresAtNS (now+1.5*TTL) is kept for the record's
// shape and is read by nothing: a v1.0.x master would trust it, which is why
// the record's envelope version is 2. A first grant, expired re-grant and
// move issue start a lease this way.
func (p *Publisher) newWorkspaceLease(holder string, epoch uint64, now time.Time) (*WorkspaceLease, time.Time) {
	return &WorkspaceLease{ReplicaID: holder, Epoch: epoch, ExpiresAtNS: now.Add(p.workspaceTTL + p.workspaceTTL/2).UnixNano(), MaxClockSkewNS: int64(p.workspaceSkew(nil))}, now.Add(p.workspaceTTL)
}

// LeaseBarrierError is an expired re-grant refused because the forced-move
// barrier has not passed. Until is when it passes (master wall time) and
// RetryAfter is Until minus the master's time at the refusal, so a client
// can anchor it to its own request start. The text keeps the barrier's.
type LeaseBarrierError struct {
	Until      time.Time
	RetryAfter time.Duration
	err        error
}

func (e *LeaseBarrierError) Error() string {
	return fmt.Sprintf("%v (re-grant refused until %s, in %s)", e.err, e.Until.UTC().Format(time.RFC3339Nano), e.RetryAfter.Round(time.Millisecond))
}

func (e *LeaseBarrierError) Unwrap() error { return e.err }
