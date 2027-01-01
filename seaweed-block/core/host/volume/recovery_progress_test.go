package volume

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestRecoveryProgress_CountingEntriesOutliveTheTotalWindow(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	for done := uint64(1); done <= 262144; done++ {
		clk.advance(time.Second)
		h.ReportRecoveryProgress(storage.RecoveryReplay, done)
		if got := h.UnhealthyReason(); got != "" {
			t.Fatalf("steady entry %d timed out: %s", done, got)
		}
	}
	clk.advance(30 * time.Second)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("no entries for the window: %q", got)
	}
}

// A volume that is made larger at its start is recovered already.
func TestRecoveryProgress_AGrowAfterTheRecoveryRenews(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportRecoveryProgress(storage.RecoveryReclaim, 1)
	for done := uint64(1); done <= 4; done++ {
		clk.advance(20 * time.Second)
		h.ReportRecoveryProgress(storage.RecoveryGrow, done)
	}
	if got := h.UnhealthyReason(); got != "" {
		t.Fatalf("a grow that goes on reads as %q", got)
	}
}

func TestRecoveryProgress_RepeatedAttachPreparationDoesNotRenew(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportRecoveryProgress(storage.RecoveryReplay, 262144)
	h.ReportRecoveryProgress(storage.RecoveryAttach, 262144)
	for attempt := 0; attempt < 4; attempt++ {
		clk.advance(10 * time.Second)
		h.ReportRecoveryProgress(storage.RecoveryScan, 999999)
		h.ReportRecoveryProgress(storage.RecoveryAttach, 0)
		h.ReportRecoveryProgress(storage.RecoveryAttach, 262144)
	}
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("retried preparation kept failed attach alive: %q", got)
	}
	// Late progress must not undo a timeout's already reported outcome.
	h.ReportRecoveryProgress(storage.RecoveryAttach, 262145)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("late progress cleared timeout: %q", got)
	}
}

func TestRecoveryProgress_LateEntryCannotHideAnUnobservedStall(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	clk.advance(31 * time.Second)
	h.ReportRecoveryProgress(storage.RecoveryScan, 1)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("late entry hid stall: %q", got)
	}
}
