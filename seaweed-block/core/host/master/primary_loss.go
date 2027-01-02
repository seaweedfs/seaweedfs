package master

import (
	"fmt"
	"slices"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// primaryLoss tracks a volume's current line (primary and epoch) and whether
// its primary is lost: no report of the primary's own slot reached the
// master for a freshness window, measured on the master's receipt clock from
// max(last receipt, store start, when the master first saw this line, the
// master's last resume) - a line the master has just seen, or a master that
// just started or resumed, has heard nothing yet, which is not silence. Time
// in which fewer other replicas were heard than a failover may need
// (unknownFrontierSurvivorsNeeded) does not count: after an outage of the
// master's own network the replicas come back one by one, and the primary may
// be the last. A primary that reports again is not
// lost any more: a loss that nothing could be done about, for want of a ready
// replica, must not replace it once there is one. A line with another primary
// or epoch starts afresh.
type primaryLoss struct {
	replica string
	epoch   uint64
	seen    time.Time // when the master first saw this line
	heard   bool      // a report of its slot arrived less than a window ago, and after seen and the master's last resume
	lost    bool
	silent  time.Time                    // the instant the window is measured from
	left    time.Duration                // the time since then that does not count: too few other replicas were heard
	tick    time.Time                    // the last tick
	slots   []authority.ReplicaCandidate // the volume's replicas, as its last snapshot had them
	others  map[string]time.Time         // the last receipt of each other replica, at the last tick
	at      time.Time                    // when lost last changed
}

// primaryLosses holds each volume's primaryLoss and the master's own clock
// for them. A resume restarts every silence clock: the master's own loop
// paused longer than the window (a process pause, resume = that tick), or no
// report from any server was accepted for the window (its ingest blocked, or
// every server unheard: resume = the store's first accepted report after
// the gap, and every tick while the gap lasts); either leaves every
// primary's last receipt old at once, and that is the master's silence, not
// the primaries'.
type primaryLosses struct {
	lines    map[string]primaryLoss
	lastTick time.Time // the previous product-loop tick's evaluation
	resume   time.Time // the master's last resume (zero: none since start)
}

// primaryReceipts is the observation store's receipt clock
// (authority.ObservationStore's snapshot).
type primaryReceipts interface {
	SlotSilentSince(serverID, volumeID, replicaID string) time.Time
	LastIngest() time.Time
	IngestResume() time.Time
	EvaluatedAt() time.Time
}

// notePrimaryLosses tracks each replicated volume's current line in snap and
// records whether its primary is lost: the primary's own slot has been
// silent for the freshness window; a line with another primary or epoch
// starts afresh. It runs once per product-loop tick, before the promotion
// gate.
func (h *Host) notePrimaryLosses(receipts primaryReceipts, snap *authority.ClusterSnapshot) {
	if receipts == nil || snap == nil {
		return
	}
	window := h.cfg.Freshness.EffectiveFreshnessWindow()
	now := receipts.EvaluatedAt()
	type recorded struct {
		volume string
		loss   primaryLoss
	}
	var logs []recorded
	profile := h.lineAckProfile()
	h.primaryLossMu.Lock()
	L := &h.primaryLoss
	if L.lines == nil {
		L.lines = map[string]primaryLoss{}
	}
	prevTick := L.lastTick
	paused := !prevTick.IsZero() && now.Sub(prevTick) > window
	// deaf: an ingest gap that has not ended yet (no accepted report since a
	// window or more). A gap that ended is the store's IngestResume, taken
	// below as a floor at the instant ingest resumed, sampled or not.
	deaf := now.Sub(receipts.LastIngest()) >= window
	if paused || deaf {
		L.resume = now
	}
	resume := L.resume
	if r := receipts.IngestResume(); r.After(resume) {
		resume = r
	}
	L.lastTick = now
	inSnapshot := map[string]bool{}
	for _, vol := range snap.Volumes {
		if len(vol.Slots) < 2 || !vol.Authority.Assigned {
			continue
		}
		idx := replicaIndex(vol.Slots, vol.Authority.ReplicaID)
		if idx < 0 {
			continue
		}
		cur := vol.Authority
		l, ok := L.lines[vol.VolumeID]
		if !ok || l.replica != cur.ReplicaID || l.epoch != cur.Epoch {
			l = primaryLoss{replica: cur.ReplicaID, epoch: cur.Epoch, seen: now, tick: now, others: map[string]time.Time{}} // an older line's loss never acts on this one
		}
		l.slots = vol.Slots
		l.listen(receipts, vol.VolumeID, profile, resume, now, window)
		inSnapshot[vol.VolumeID] = true
		if lost := now.Sub(l.silent)-l.left >= window; lost != l.lost {
			l.lost, l.at = lost, now
			logs = append(logs, recorded{vol.VolumeID, l})
		}
		L.lines[vol.VolumeID] = l
	}
	// A volume is out of the snapshot while another replica has no fresh report.
	// Who was heard meanwhile counts when it is back.
	for volume, l := range L.lines {
		if !inSnapshot[volume] {
			l.listen(receipts, volume, profile, resume, now, window)
			L.lines[volume] = l
		}
	}
	h.primaryLossMu.Unlock()
	if paused {
		h.log.Printf("blockmaster: promotion gate: the master's own loop paused %v (longer than the freshness window %v): every primary's silence counts afresh", now.Sub(prevTick), window)
	}
	switch {
	case deaf:
		h.noteGate(gateNoteIngest, fmt.Sprintf("no report accepted from any server for %v or more: every primary's silence counts afresh", window))
	default:
		h.noteGate(gateNoteIngest, "")
	}
	for _, r := range logs {
		if !r.loss.lost {
			h.log.Printf("blockmaster: promotion gate volume=%s current=%s epoch=%d: primary not lost any more: its silence counts from %s",
				r.volume, r.loss.replica, r.loss.epoch, r.loss.silent.UTC().Format(time.RFC3339Nano))
			continue
		}
		h.log.Printf("blockmaster: promotion gate volume=%s current=%s epoch=%d: primary lost: no report of its slot received for %v (since %s); the gate replaces it (a fencing round, or too-few)",
			r.volume, r.loss.replica, r.loss.epoch, r.loss.at.Sub(r.loss.silent).Round(time.Millisecond), r.loss.silent.UTC().Format(time.RFC3339Nano))
	}
}

// listen takes in the receipts up to now: since when the primary is silent, and
// how much of that time does not count.
func (l *primaryLoss) listen(receipts primaryReceipts, volume, profile string, resume, now time.Time, window time.Duration) {
	primary := l.slots[replicaIndex(l.slots, l.replica)]
	silent, floor := receipts.SlotSilentSince(primary.ServerID, volume, l.replica), latest(l.seen, resume)
	l.heard = silent.After(floor) && now.Sub(silent) < window
	if silent = latest(silent, floor); silent.After(l.silent) {
		l.silent, l.left = silent, 0
	}
	l.left += l.unheard(receipts, volume, profile, resume, latest(l.tick, l.silent), now, window/2)
	l.tick = now
}

// unheard is how much of the time from from to now fewer other replicas were
// heard than a failover under profile may need. One that had been silent for
// more than limit was not heard. It is read from the receipts, not from how the
// replicas stand at now: one can return, or fall silent, between two ticks. A
// resume restarts their silence as it does the primary's.
func (l *primaryLoss) unheard(receipts primaryReceipts, volume, profile string, resume, from, now time.Time, limit time.Duration) time.Duration {
	type edge struct {
		at     time.Time
		silent int // 1: a replica is not heard from here on; -1: it is again
	}
	var edges []edge
	silence := func(start, end time.Time) {
		if start = latest(start, from); end.After(start) {
			edges = append(edges, edge{start, 1}, edge{end, -1})
		}
	}
	for _, s := range l.slots {
		if s.ReplicaID == l.replica {
			continue
		}
		last := latest(receipts.SlotSilentSince(s.ServerID, volume, s.ReplicaID), resume)
		if before, ok := l.others[s.ReplicaID]; ok {
			before = latest(before, resume)
			last = latest(last, before)
			silence(before.Add(limit), last)
		}
		l.others[s.ReplicaID] = last
		silence(last.Add(limit), now)
	}
	slices.SortFunc(edges, func(a, b edge) int { return a.at.Compare(b.at) })
	others := len(l.slots) - 1
	needed := unknownFrontierSurvivorsNeeded(profile, others)
	var sum time.Duration
	silent := 0
	for i, e := range edges {
		if others-silent < needed {
			sum += e.at.Sub(edges[i-1].at)
		}
		silent += e.silent
	}
	return sum
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// primaryHeardAt reports whether replica's reports arrive, as volume's
// primary at epoch: one did less than a window ago, and after the master
// started, resumed or first saw the line. The report may read as expired: its
// freshness is on the sender's clock.
func (h *Host) primaryHeardAt(volume, replica string, epoch uint64) bool {
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss.lines[volume]
	return ok && l.heard && l.replica == replica && l.epoch == epoch
}

// primaryReportedSinceLoss reports whether the store has received a report of
// slot, volume's primary at epoch, since its loss was recorded. The slot can
// read as fresh without one: that freshness is on the sender's clock, which may
// be ahead, and a report of another volume brings its server back.
func (h *Host) primaryReportedSinceLoss(volume string, slot authority.ReplicaCandidate, epoch uint64) bool {
	if h.obs == nil {
		return false
	}
	last := h.obs.Store().Snapshot().SlotSilentSince(slot.ServerID, volume, slot.ReplicaID)
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss.lines[volume]
	return ok && l.replica == slot.ReplicaID && l.epoch == epoch && last.After(l.silent)
}

// primaryLostAt reports whether replica is lost as volume's primary at
// epoch.
func (h *Host) primaryLostAt(volume, replica string, epoch uint64) bool {
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss.lines[volume]
	return ok && l.lost && l.replica == replica && l.epoch == epoch
}
