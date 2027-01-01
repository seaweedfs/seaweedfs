package master

import (
	"fmt"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// primaryLoss tracks a volume's current line (primary and epoch) and whether
// its primary is lost: no report of the primary's own slot reached the
// master for a freshness window, measured on the master's receipt clock from
// max(last receipt, store start, when the master first saw this line, the
// master's last resume) - a line the master has just seen, or a master that
// just started or resumed, has heard nothing yet, which is not silence. A
// primary that reports again is not lost any more: a loss that nothing could
// be done about, for want of a ready replica, must not replace it once there
// is one. A line with another primary or epoch starts afresh.
type primaryLoss struct {
	replica string
	epoch   uint64
	seen    time.Time // when the master first saw this line
	heard   bool      // a report of its slot arrived since its silence began to count
	lost    bool
	silent  time.Time // the instant the window is measured from, when lost last changed
	at      time.Time // when lost last changed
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
			l = primaryLoss{replica: cur.ReplicaID, epoch: cur.Epoch, seen: now} // an older line's loss never acts on this one
			L.lines[vol.VolumeID] = l
		}
		silent, floor := receipts.SlotSilentSince(vol.Slots[idx].ServerID, vol.VolumeID, cur.ReplicaID), l.seen
		if floor.Before(resume) {
			floor = resume
		}
		l.heard = silent.After(floor)
		if !l.heard {
			silent = floor
		}
		L.lines[vol.VolumeID] = l
		lost := now.Sub(silent) >= window
		if lost == l.lost {
			continue
		}
		l.lost, l.silent, l.at = lost, silent, now
		L.lines[vol.VolumeID] = l
		logs = append(logs, recorded{vol.VolumeID, l})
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

// primaryHeardAt reports whether a report of replica arrived since the master
// started, resumed or first saw it as volume's primary at epoch. The report
// may read as expired: its freshness is on the sender's clock.
func (h *Host) primaryHeardAt(volume, replica string, epoch uint64) bool {
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss.lines[volume]
	return ok && l.heard && l.replica == replica && l.epoch == epoch
}

// primaryLostAt reports whether replica is lost as volume's primary at
// epoch.
func (h *Host) primaryLostAt(volume, replica string, epoch uint64) bool {
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss.lines[volume]
	return ok && l.lost && l.replica == replica && l.epoch == epoch
}
