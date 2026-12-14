package main_test

import (
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"testing"
	"time"
)

func TestRecoveryPrimaryWaitUsesProgressNotTotalTime(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	for i := 1; i <= 6; i++ {
		now := start.Add(time.Duration(i) * 20 * time.Second)
		s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, Completed: uint64(i) * 4 << 20, FenceBytes: uint64(i) * 4 << 20, CounterProgressAt: now}
		if got, err := w.observe(now, s, false, true); got != "waiting" || err != nil {
			t.Fatalf("progress %d: %s %v", i, got, err)
		}
	}
	if got, err := w.observe(start.Add(121*time.Second), volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, Completed: 24 << 20}, true, true); got != "primary" || err != nil {
		t.Fatalf("%s %v", got, err)
	}
}

func TestRecoveryPrimaryWaitRejectsRepeatedSamplesAndStall(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, Completed: 4 << 20, FenceBytes: 4 << 20, CounterProgressAt: start}
	w.observe(start, s, false, true)
	if _, err := w.observe(start.Add(30*time.Second), s, false, true); err == nil {
		t.Fatal("identical counter renewed")
	}
	w = newRecoveryPrimaryWait(start)
	s.Stalled = true
	if _, err := w.observe(start, s, true, true); err == nil {
		t.Fatal("stalled sample passed as primary")
	}
}

func TestRecoveryPrimaryWaitAuthorityPauseAndCeilingUnknown(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	s := volume.RecoveryProgressStatus{ProcessID: "p1", AwaitingAuthority: true}
	if got, err := w.observe(start.Add(time.Minute), s, false, true); got != "waiting" || err != nil {
		t.Fatalf("pause: %s %v", got, err)
	}
	s.AwaitingAuthority = false
	if got, err := w.observe(start.Add(2*time.Minute), s, false, true); got != "waiting" || err != nil {
		t.Fatalf("grant: %s %v", got, err)
	}
	if got, err := w.observe(start.Add(15*time.Minute), s, true, true); got != "unknown" || err != nil {
		t.Fatalf("ceiling became pass: %s %v", got, err)
	}
}

func TestRecoveryPrimaryWaitLateProgressCannotHideSilence(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, pause := range []bool{false, true} {
		w := newRecoveryPrimaryWait(start)
		first := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, Completed: 1, FenceBytes: 1, CounterProgressAt: start}
		w.observe(start, first, false, true)
		late := first
		late.Completed = 2
		late.FenceBytes = 2
		late.CounterProgressAt = start.Add(31 * time.Second)
		if pause {
			late = first
			late.AwaitingAuthority = true
			late.AuthorityWaitSince = start.Add(31 * time.Second)
		}
		if _, err := w.observe(start.Add(31*time.Second), late, true, true); err == nil {
			t.Fatalf("late pause=%t hid silence", pause)
		}
	}
}
func TestRecoveryPrimaryWaitUnavailableSamplePreservesPause(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	s := volume.RecoveryProgressStatus{ProcessID: "p1", AwaitingAuthority: true, AuthorityWaitSince: start}
	w.observe(start, s, false, true)
	if state, err := w.observe(start.Add(29*time.Second), volume.RecoveryProgressStatus{}, false, false); state != "waiting" || err != nil {
		t.Fatalf("missing: %s %v", state, err)
	}
	if !w.awaiting || w.process != "p1" {
		t.Fatal("missing sample changed known state")
	}
	if state, err := w.observe(start.Add(30*time.Second), volume.RecoveryProgressStatus{}, true, false); state != "unknown" || err != nil {
		t.Fatalf("missing observation passed: %s %v", state, err)
	}
}

func TestRecoveryPrimaryWaitPhaseChangeIsNotProgress(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryReplay, ReplayRecords: 7, Completed: 7, CounterProgressAt: start}
	w.observe(start, s, false, true)
	s.Phase = storage.RecoveryFence
	s.Completed = 1
	s.CounterProgressAt = start.Add(29 * time.Second)
	if _, err := w.observe(start.Add(30*time.Second), s, true, true); err == nil {
		t.Fatal("phase-only change hid no-progress window")
	}
}

func TestRecoveryPrimaryWaitDoesNotCountPreReplayWork(t *testing.T) {
	start := time.Unix(1000, 0)
	w := newRecoveryPrimaryWait(start)
	w.observe(start, volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryCreate}, false, true)
	s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryReplay, ReplayRecords: 1, CounterProgressAt: start.Add(40 * time.Second)}
	if got, err := w.observe(start.Add(40*time.Second), s, false, true); got != "waiting" || err != nil {
		t.Fatalf("pre-replay time counted: %s %v", got, err)
	}
	s.Phase = storage.RecoveryFence
	s.LastProgress = start.Add(69 * time.Second)
	if _, err := w.observe(start.Add(70*time.Second), s, true, true); err == nil {
		t.Fatal("phase-only timestamp hid counter silence")
	}
}

func TestRecoveryPrimaryWaitExitNeedsTimelyWitness(t *testing.T) {
	for _, phase := range []storage.RecoveryPhase{storage.RecoveryReplay, storage.RecoveryFence} {
		for _, adopted := range []bool{false, true} {
			t.Run(fmt.Sprintf("phase%d/primary%t", phase, adopted), func(t *testing.T) {
				start := time.Unix(1000, 0)
				w := newRecoveryPrimaryWait(start)
				s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: phase, ReplayRecords: 1, CounterProgressAt: start}
				if got, err := w.observe(start, s, false, true); got != "waiting" || err != nil {
					t.Fatalf("setup: %s %v", got, err)
				}
				s.Phase = storage.RecoveryAttach
				s.LastProgress = start.Add(31 * time.Second)
				if got, err := w.observe(start.Add(31*time.Second), s, adopted, true); got != "unknown" || err != nil {
					t.Fatalf("unproved exit became %s %v", got, err)
				}
			})
		}
	}
	// A witnessed timely exit ends only the replay/fence window; a later
	// PRIMARY may follow other bounded work without inventing more counters.
	t.Run("timely-exit", func(t *testing.T) {
		start := time.Unix(1000, 0)
		w := newRecoveryPrimaryWait(start)
		s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, FenceBytes: 1, CounterProgressAt: start}
		w.observe(start, s, false, true)
		s.Phase = storage.RecoveryAttach
		if got, err := w.observe(start.Add(29*time.Second), s, false, true); got != "waiting" || err != nil {
			t.Fatalf("timely exit: %s %v", got, err)
		}
		if got, err := w.observe(start.Add(time.Minute), s, true, true); got != "primary" || err != nil {
			t.Fatalf("witnessed exit: %s %v", got, err)
		}
	})
}

func TestRecoveryPrimaryWaitMissingCounterTimeIsUnknown(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, adopted := range []bool{false, true} {
		w := newRecoveryPrimaryWait(start)
		s := volume.RecoveryProgressStatus{ProcessID: "p1", Phase: storage.RecoveryFence, FenceBytes: 1}
		if got, err := w.observe(start.Add(31*time.Second), s, adopted, true); got != "unknown" || err != nil {
			t.Fatalf("adopted=%t: missing timestamp became %s %v", adopted, got, err)
		}
	}
}
