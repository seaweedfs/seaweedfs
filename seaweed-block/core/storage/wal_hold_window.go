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
	stallAfter time.Duration
}

func newWALHoldWindow(arrival, holdStarted time.Time, maxHold time.Duration) walHoldWindow {
	return walHoldWindow{capAt: arrival.Add(maxHold), progressAt: holdStarted, stallAfter: walReclaimWindow}
}

// newWALNoRetryHoldWindow is for protocols whose error completion is final.
// A zero device cap means no device timeout; it does not inherit a network
// frontend's cap. Diagnostic degradation still starts at five seconds.
func newWALNoRetryHoldWindow(arrival, holdStarted time.Time, deviceCap time.Duration) walHoldWindow {
	w := walHoldWindow{progressAt: holdStarted, stallAfter: 30 * time.Second}
	if deviceCap > 0 {
		w.capAt = arrival.Add(deviceCap)
	}
	return w
}

func (w *walHoldWindow) degraded(now time.Time) bool {
	return !now.Before(w.progressAt.Add(walReclaimWindow))
}

// observeProgress is called only when a same-scope checkpoint advanced, the
// current flusher cycle successfully wrote new extent bytes, or a fresh WAL
// sample at the stall boundary is already below the hard mark. An unchanged
// sample, failed write, phase heartbeat or empty cycle must not call it.
func (w *walHoldWindow) observeProgress(at time.Time) {
	if at.After(w.progressAt) {
		w.progressAt = at
	}
}

func (w *walHoldWindow) expired(now time.Time) walHoldReason {
	if !w.capAt.IsZero() && !now.Before(w.capAt) {
		return walHoldCap
	}
	if !now.Before(w.progressAt.Add(w.stallAfter)) {
		return walReclaimStalled
	}
	return ""
}
