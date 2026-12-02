package storage

import "time"

const walReclaimWindow = 5 * time.Second

type walHoldReason string

const (
	walReclaimStalled walHoldReason = "wal_reclaim_stalled"
	walHoldCap        walHoldReason = "wal_hold_cap"
)

// walHoldWindow belongs to one command. Global reclaim observations may renew
// its inactivity deadline, but can never shorten its initial window or move
// its absolute command cap. The admission waiter owns it; it needs no lock.
type walHoldWindow struct {
	capAt      time.Time
	progressAt time.Time
}

func newWALHoldWindow(arrival, holdStarted time.Time, maxHold time.Duration) walHoldWindow {
	return walHoldWindow{capAt: arrival.Add(maxHold), progressAt: holdStarted}
}

// observeProgress is called only when a same-scope checkpoint advanced or
// the current flusher cycle successfully wrote new extent bytes. An unchanged
// sample, failed write, phase heartbeat or empty cycle must not call it.
func (w *walHoldWindow) observeProgress(at time.Time) {
	if at.After(w.progressAt) {
		w.progressAt = at
	}
}

func (w *walHoldWindow) expired(now time.Time) walHoldReason {
	if !now.Before(w.capAt) {
		return walHoldCap
	}
	if !now.Before(w.progressAt.Add(walReclaimWindow)) {
		return walReclaimStalled
	}
	return ""
}
