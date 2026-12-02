package storage

import (
	"testing"
	"time"
)

func TestWALHoldWindowRetryGetsOwnStallWindow(t *testing.T) {
	now := time.Now()
	oldProgress := now.Add(-20 * time.Second)
	w := newWALHoldWindow(now, now, 25*time.Second)
	w.observeProgress(oldProgress)
	if got := w.expired(now); got != "" {
		t.Fatalf("retry immediately stalled from global sample: %s", got)
	}
	if got := w.expired(now.Add(5*time.Second - time.Nanosecond)); got != "" {
		t.Fatalf("premature stall: %s", got)
	}
	if got := w.expired(now.Add(5 * time.Second)); got != walReclaimStalled {
		t.Fatalf("stall boundary: %s", got)
	}
	// A later command cannot inherit an earlier command's elapsed window.
	later := newWALHoldWindow(now.Add(3*time.Second), now.Add(3*time.Second), 25*time.Second)
	later.observeProgress(now)
	if got := later.expired(now.Add(5 * time.Second)); got != "" {
		t.Fatalf("shared window stalled newer command: %s", got)
	}
}

func TestWALHoldWindowProgressDoesNotRenewCap(t *testing.T) {
	now := time.Now()
	w := newWALHoldWindow(now, now, 25*time.Second)
	for sec := 4; sec <= 24; sec += 4 {
		at := now.Add(time.Duration(sec) * time.Second)
		if got := w.expired(at); got != "" {
			t.Fatalf("live reclaim stalled at %ds: %s", sec, got)
		}
		w.observeProgress(at)
	}
	if got := w.expired(now.Add(25*time.Second - time.Nanosecond)); got != "" {
		t.Fatalf("early cap: %s", got)
	}
	if got := w.expired(now.Add(25 * time.Second)); got != walHoldCap {
		t.Fatalf("progress extended cap: %s", got)
	}
}

func TestWALHoldWindowStartsCapAtCommandArrival(t *testing.T) {
	now := time.Now()
	w := newWALHoldWindow(now, now.Add(23*time.Second), 25*time.Second)
	if got := w.expired(now.Add(25 * time.Second)); got != walHoldCap {
		t.Fatalf("queue time escaped cap: %s", got)
	}
}

func TestWALHoldWindowOlderObservationCannotMoveWindowBack(t *testing.T) {
	now := time.Now()
	w := newWALHoldWindow(now, now, 25*time.Second)
	w.observeProgress(now.Add(4 * time.Second))
	w.observeProgress(now.Add(time.Second))
	if got := w.expired(now.Add(8 * time.Second)); got != "" {
		t.Fatalf("older observation shortened window: %s", got)
	}
	if got := w.expired(now.Add(9 * time.Second)); got != walReclaimStalled {
		t.Fatalf("no-progress window: %s", got)
	}
}
