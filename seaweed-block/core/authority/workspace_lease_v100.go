package authority

import (
	"fmt"
	"log"
	"time"
)

// The cluster format level (FORMAT-GATE). Until the operator finalizes the
// v1.1 format the master keeps v1.0's semantics, so a v1.0.x master started
// on its store is safe: renewals keep the persisted lease horizon current
// (a background extender writes it ahead, and a grant is clamped to it),
// the forced-move barrier is the later of that horizon and the grant
// deadline plus skew, and records are written in envelope version 1. The
// finalize raises the level to 1, v1.1's semantics, in one step.

// WithFormatLevel sets the publisher's starting format level (0 or 1; the
// default is 1). A master sets it from its store before it serves.
func WithFormatLevel(level uint32) PublisherOption {
	return func(p *Publisher) {
		if level <= 1 {
			p.formatLevel = level
		}
	}
}

// SetFormatLevelBeforeServing sets the format level a master read from its
// store. It is called before anything is served (no renewal, write or
// move has run); afterwards only FinalizeFormatLevel changes the level.
func (p *Publisher) SetFormatLevelBeforeServing(level uint32) {
	if level > 1 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	p.formatLevel = level
}

// FormatLevel is the publisher's format level.
func (p *Publisher) FormatLevel() uint32 {
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	return p.formatLevel
}

// FinalizeFormatLevel switches the publisher to level 1. The caller has
// already made the level durable. It flips under mu and leaseMu, so forced
// moves (mu) and renewals (leaseMu, which read the level, grant and raise
// the deadline in one section) see one level. Every lease's deadline was
// raised by every grant at level 0 as well, so the level-1 barrier
// (deadline plus skew) still covers every grant made before the switch. An
// extender already admitted finds level 1 and writes nothing.
func (p *Publisher) FinalizeFormatLevel() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	p.formatLevel = 1
	p.formatFinalizing = false
}

// envelopeVersionLocked is the record envelope version the level writes:
// v1.0's (1) at level 0. Caller holds mu.
func (p *Publisher) envelopeVersionLocked() int {
	if p.formatLevel == 0 {
		return storeEnvelopeVersionV100
	}
	return storeEnvelopeVersion
}

// ackValidityLocked is the host validity a revocation ACK is judged by: at
// level 0 v1.0's (the granted deadline, never above the persisted horizon),
// at level 1 the deadline's. Caller holds mu.
func (p *Publisher) ackValidityLocked(volume string, lease *WorkspaceLease) time.Duration {
	deadline := p.leaseDeadlineLocked(volume)
	if p.formatLevel == 0 {
		l := *lease
		l.ExpiresAtNS = min(l.ExpiresAtNS, deadline.UnixNano())
		return p.WorkspaceLeaseValidity(l)
	}
	return p.deadlineValidity(deadline, lease.MaxClockSkewNS, p.workspaceNow())
}

// forcedMoveBarrierV100Locked is v1.0's forced-move barrier: the later of
// the persisted horizon and the grant (or restart) deadline, each plus
// skew. The audit bound is in wall time; the admission keeps both
// predicates, the deadline's monotonic reading included. Caller holds mu.
func (p *Publisher) forcedMoveBarrierV100Locked(lease *WorkspaceLease, deadline time.Time, skew time.Duration, now time.Time) (int64, time.Time, error) {
	lostUntil := time.Unix(0, lease.ExpiresAtNS).Add(skew).UnixNano()
	if d := deadline.Add(skew).UnixNano(); d > lostUntil {
		lostUntil = d
	}
	if now.Before(time.Unix(0, lease.ExpiresAtNS).Add(skew)) || now.Before(deadline.Add(skew)) {
		return lostUntil, now, fmt.Errorf("workspace forced move lease expiry plus clock-skew margin has not elapsed")
	}
	return lostUntil, now, nil
}

// renewV100Locked is a level-0 renewal of a live lease, v1.0's: the grant
// is min(now+TTL, horizon), it raises the deadline, and once the horizon is
// less than 1.25 TTL ahead an extender is admitted to write it ahead. It
// releases leaseMu. Caller holds leaseMu and has checked the lease.
func (p *Publisher) renewV100Locked(volume, holder string, epoch uint64, lv *leaseView, now time.Time) (WorkspaceLease, error) {
	grant := now.Add(p.workspaceTTL)
	if h := time.Unix(0, lv.d.horizon); grant.After(h) {
		// Clamped to the horizon, as the time left to it from now: the grant
		// (and the deadline it raises, which the level-1 barrier reads after
		// a finalize) keeps now's monotonic reading, so a wall-clock step
		// cannot move it.
		grant = now.Add(h.Sub(now))
	}
	// A grant without positive host validity would make the host fence on an
	// invalid reply; refuse with an error instead.
	if p.workspaceLeaseValidityAt(WorkspaceLease{ExpiresAtNS: grant.UnixNano(), MaxClockSkewNS: lv.d.maxSkewNS}, now) == 0 {
		horizon := lv.d.horizon
		p.leaseMu.Unlock()
		return WorkspaceLease{}, fmt.Errorf("workspace lease: durable horizon %s leaves no host validity", time.Unix(0, horizon).UTC().Format(time.RFC3339Nano))
	}
	if grant.After(lv.deadline) {
		lv.deadline = grant
	}
	if lv.d.horizon < now.Add(p.workspaceTTL+p.workspaceTTL/4).UnixNano() && !lv.extending && !p.leaseClosing {
		lv.extending = true
		p.extWG.Add(1) // under leaseMu with !closing: no Add can follow CloseWorkspaceExtenders
		go p.extendWorkspaceLease(volume, holder, epoch, now)
	}
	l := WorkspaceLease{ReplicaID: holder, Epoch: epoch, ExpiresAtNS: grant.UnixNano(), MaxClockSkewNS: lv.d.maxSkewNS}
	p.leaseMu.Unlock()
	return l, nil
}

// extendWorkspaceLease is an ordinary writer: under mu it rechecks the
// lease (and that the level is still 0) and writes horizon H = trigger +
// 1.5 TTL through persistWorkspaceLocked, so its write and its publication
// are one mu section. A write error latches uncertainty
// (INV-AUTH-UNCERTAIN-001); a failed recheck is a known no-write.
func (p *Publisher) extendWorkspaceLease(volume, holder string, epoch uint64, trigger time.Time) {
	defer p.extWG.Done()
	p.beforeWorkspaceGrantLock("extension")
	var note string
	defer func() {
		if note != "" {
			log.Print(note)
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	defer func() {
		p.leaseMu.Lock()
		if lv := p.leaseViews[volume]; lv != nil {
			lv.extending = false
		}
		p.leaseMu.Unlock()
	}()
	if p.leaseClosing || p.formatLevel != 0 || p.deleteReserved[volume] {
		return
	}
	_, line, ok := p.workspaceLineLocked(volume)
	s := cloneWorkspace(p.workspace[volume])
	if !ok || line.info.ReplicaID != holder || line.info.Epoch != epoch || s == nil || s.Lease == nil || s.Lease.Revoking ||
		s.Lease.ReplicaID != holder || s.Lease.Epoch != epoch || (len(s.Moves) > 0 && !s.Moves[len(s.Moves)-1].Issued) ||
		p.workspaceUncertain[volume] || p.store == nil {
		return
	}
	h := trigger.Add(p.workspaceTTL + p.workspaceTTL/2).UnixNano()
	old := s.Lease.ExpiresAtNS
	if h <= old {
		return
	}
	s.Lease.ExpiresAtNS = h
	write, _, err := p.persistWorkspaceTimedLocked(volume, s)
	took := write.Round(time.Millisecond)
	if err != nil {
		if p.extendFailures[volume] == 0 {
			note = fmt.Sprintf("workspace lease: extension of volume=%s failed after %s (horizon %s, %s remaining); the volume is now uncertain and its renewals are refused: %v",
				volume, took, time.Unix(0, old).UTC().Format(time.RFC3339Nano), time.Until(time.Unix(0, old)).Round(time.Millisecond), err)
		}
		p.extendFailures[volume]++
		return
	}
	if n := p.extendFailures[volume]; n > 0 {
		note = fmt.Sprintf("workspace lease: extension of volume=%s recovered after %d failures, took %s, horizon now %s", volume, n, took, time.Unix(0, h).UTC().Format(time.RFC3339Nano))
		delete(p.extendFailures, volume)
	}
}

// CloseWorkspaceExtenders stops admitting lease extensions and joins every
// admitted extender. Owners call it before closing the authority store:
// closing is set under mu and leaseMu, so an extender either finished its
// write before or sees closing and does not write.
func (p *Publisher) CloseWorkspaceExtenders() {
	p.mu.Lock()
	p.leaseMu.Lock()
	p.leaseClosing = true
	p.leaseMu.Unlock()
	p.mu.Unlock()
	p.extWG.Wait()
}
