package durable

import (
	"fmt"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// MinUnsavedLimit is the shortest unsaved limit: twice the shortest timer.
const MinUnsavedLimit = 10 * time.Minute

// The states of UnsavedStatus.
const (
	UnsavedSaved    = "saved"     // nothing is unsaved now
	UnsavedWithin   = "within"    // unsaved for no longer than the limit, or there is no limit
	UnsavedOver     = "over"      // unsaved for longer than the limit
	UnsavedNotKnown = "not_known" // no moment is known at which nothing was unsaved
)

// UnsavedStatus is how long writes have been unsaved: the time since the last
// moment known at which nothing was. That is no earlier than the oldest unsaved
// write, so the age is never too small.
type UnsavedStatus struct {
	// State: saved, within or over the limit, or not_known: the volume was opened
	// with unsaved writes and their age is not known.
	State string `json:"state"`
	// Seconds since that moment; with not_known since the volume was opened, and
	// then the writes can be older.
	Seconds int64 `json:"seconds"`
	// LimitSeconds: the limit; 0: none (the timer is off), and no alarm.
	LimitSeconds int64 `json:"limitSeconds"`
	// Alarm: over, or not_known for longer than the limit.
	Alarm bool `json:"alarm"`
	// Reason, with the alarm: the last failed save since the last good one.
	Reason string `json:"reason,omitempty"`
	// Copy: the id of the local copy that this is about.
	Copy string `json:"copy,omitempty"`
}

// timerForLimit leaves a save that fails once the time for a second try.
func timerForLimit(limit time.Duration) time.Duration {
	return limit - min(limit/2, firstFailedSendWait)
}

// unsavedLimit is the limit of a volume whose timer is T.
func (p *DurableProvider) unsavedLimit(timer time.Duration) time.Duration {
	if p.cfg.ChunkUnsavedLimit > 0 {
		return p.cfg.ChunkUnsavedLimit
	}
	return timer + min(timer, firstFailedSendWait)
}

// NamedUnsavedLimit is the limit of a named volume from what its process is
// given: the limit, or the interval if it is set.
func NamedUnsavedLimit(limit, interval time.Duration, set bool) time.Duration {
	p := &DurableProvider{cfg: ProviderConfig{ChunkUnsavedLimit: limit, ChunkCaptureInterval: interval, ChunkCaptureIntervalSet: set}}
	timer, _ := p.cutTimerFor(true)
	return p.unsavedLimit(timer)
}

func unsavedStatus(layer storage.ChunkLayer, limit time.Duration, failed *storage.ChunkCutFailure) *UnsavedStatus {
	u, ok := layer.(storage.ChunkUnsaved)
	if !ok {
		return nil
	}
	since, opened, saved := u.Unsaved()
	s := &UnsavedStatus{State: UnsavedSaved, LimitSeconds: int64(limit / time.Second)}
	if saved {
		return s
	}
	s.State = UnsavedWithin
	if since.IsZero() {
		s.State, since = UnsavedNotKnown, opened
	}
	age := time.Since(since)
	s.Seconds = int64(age / time.Second)
	if limit > 0 && age > limit {
		s.Alarm = true
		if s.State == UnsavedWithin {
			s.State = UnsavedOver
		}
		s.Reason = "no save has failed since the last good one"
		if failed != nil {
			s.Reason = fmt.Sprintf("the last save failed at %s: %s: %s", time.Unix(0, failed.Ns).UTC().Format(time.RFC3339), failed.Code, failed.Cause)
		}
	}
	return s
}
