package main_test

import (
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"time"
)

// The ceiling bounds the experiment, not product recovery. Reaching it is
// UNKNOWN even if a PRIMARY line arrives in the same observation.
type recoveryPrimaryWait struct {
	began, last               time.Time
	lastAvailable             time.Time
	process                   string
	phase                     storage.RecoveryPhase
	completed                 uint64
	awaiting                  bool
	fenceBytes, replayRecords uint64
	windowStarted             bool
	workActive                bool
}

func newRecoveryPrimaryWait(now time.Time) *recoveryPrimaryWait {
	return &recoveryPrimaryWait{began: now, last: now, lastAvailable: now}
}
func (w *recoveryPrimaryWait) observe(now time.Time, s volume.RecoveryProgressStatus, adopted bool, available bool) (string, error) {
	if now.Sub(w.began) >= 15*time.Minute {
		return "unknown", nil
	}
	if !available {
		if now.Sub(w.lastAvailable) >= 30*time.Second {
			return "unknown", nil
		}
		return "waiting", nil
	}
	w.lastAvailable = now
	if s.Stalled {
		return "", fmt.Errorf("recovery_stalled at phase %d completed %d", s.Phase, s.Completed)
	}
	if s.ProcessID != "" {
		if w.process != "" && w.process != s.ProcessID {
			return "", fmt.Errorf("holder incarnation changed: %s -> %s", w.process, s.ProcessID)
		}
		w.process = s.ProcessID
	}
	if s.FenceBytes > w.fenceBytes || s.ReplayRecords > w.replayRecords {
		completedAt := s.CounterProgressAt
		if completedAt.IsZero() {
			return "unknown", nil
		}
		if w.windowStarted && !w.awaiting && completedAt.Sub(w.last) >= 30*time.Second {
			return "", fmt.Errorf("completed recovery gap reached30s before late work")
		}
		w.fenceBytes, w.replayRecords, w.last = s.FenceBytes, s.ReplayRecords, completedAt
		w.windowStarted = true
		w.workActive = true
	}
	if !w.windowStarted && (s.Phase == storage.RecoveryReplay || s.Phase == storage.RecoveryFence) {
		w.windowStarted = true
		w.workActive = true
		w.last = now
	}
	w.phase, w.completed = s.Phase, s.Completed

	if w.windowStarted && s.AwaitingAuthority && !w.awaiting && !s.AuthorityWaitSince.IsZero() && s.AuthorityWaitSince.Sub(w.last) >= 30*time.Second {
		return "", fmt.Errorf("silence reached30s before authority pause")
	}
	if s.AwaitingAuthority || w.awaiting {
		w.last = now
	}
	w.awaiting = s.AwaitingAuthority
	if !s.AwaitingAuthority && (s.Phase == storage.RecoveryReplay || s.Phase == storage.RecoveryFence) && now.Sub(w.last) >= 30*time.Second {
		return "", fmt.Errorf("no completed recovery work for30s (phase %d completed %d)", w.phase, w.completed)
	}
	// Phase-only completion is not a counter. Once replay/fence was seen,
	// its exit must itself be observed inside the last completed-work window.
	// A late attach sample cannot prove when that exit occurred, even when
	// PRIMARY is already logged or a general LastProgress timestamp moved.
	if w.workActive && s.Phase != storage.RecoveryReplay && s.Phase != storage.RecoveryFence {
		if now.Sub(w.last) >= 30*time.Second {
			return "unknown", nil
		}
		w.workActive = false
	}
	if adopted && s.ProcessID != "" {
		return "primary", nil
	}
	return "waiting", nil
}
