package volume

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A recovery followed by the chunk layer's full wait for master authority
// (30 s of answered contact, then attach) reports no recovery_stalled: the
// window pauses for the wait and restarts when it ends.
func TestRecoveryStalled_FullAuthorityWaitDoesNotStall(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	for slice := uint64(1); slice <= 16; slice++ { // a 64 MiB fence on a slow disk
		clk.advance(time.Second)
		h.ReportRecoveryProgress(storage.RecoveryFence, slice*4<<20)
	}
	clk.advance(20 * time.Second) // publication before the wait: inside the window
	h.ReportAuthorityWait(true)
	if got := NewStatusServer(h.view).statusProjection().RecoveryWait; got != RecoveryAwaitingAuthority {
		t.Fatalf("/status RecoveryWait=%q during the wait; want %s", got, RecoveryAwaitingAuthority)
	}
	clk.advance(45 * time.Second) // the master's wait, longer than the window
	if got := h.UnhealthyReason(); got != "" {
		t.Fatalf("stalled during the authority wait: %q", got)
	}
	h.ReportRecoveryProgress(storage.RecoveryAttach, 1)
	h.ReportAuthorityWait(false)
	if got := NewStatusServer(h.view).statusProjection().RecoveryWait; got != "" {
		t.Fatalf("/status RecoveryWait=%q after the wait", got)
	}
	clk.advance(29 * time.Second)
	if got := h.UnhealthyReason(); got != "" {
		t.Fatalf("stalled inside the window restarted by the wait's end: %q", got)
	}
	if r := h.unhealthyReason(readyAt(1), true); r != "" {
		t.Fatalf("adoption after the wait: %q", r)
	}
	clk.advance(time.Hour)
	if r := h.unhealthyReason(readyAt(1), false); r != "" {
		t.Fatalf("adopted once, then not ready: %q", r)
	}
}

// A silent step beyond the window is still caught: fence slices renew the
// window, the silence after them does not, and a later authority wait does
// not hide a stall already latched.
func TestRecoveryStalled_SilentStepBeyondTheWindowIsCaught(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	for slice := uint64(1); slice <= 4; slice++ {
		clk.advance(time.Second)
		h.ReportRecoveryProgress(storage.RecoveryFence, slice*4<<20)
	}
	clk.advance(31 * time.Second)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("a silent fence slice past the window: %q", got)
	}
	h.ReportAuthorityWait(true)
	clk.advance(time.Minute)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("the authority wait hid a latched stall: %q", got)
	}
}

// Create comes first in the fixed order: its slices renew the window, and
// a later phase after it is still new progress.
func TestRecoveryStalled_CreateSlicesRenewTheWindow(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	for slice := uint64(1); slice <= 40; slice++ { // 160 MiB prezero at 4 MiB/s
		clk.advance(time.Second)
		h.ReportRecoveryProgress(storage.RecoveryCreate, slice*4<<20)
		if got := h.UnhealthyReason(); got != "" {
			t.Fatalf("create slice %d: %q", slice, got)
		}
	}
	clk.advance(25 * time.Second)
	h.ReportRecoveryProgress(storage.RecoveryOpenMap, 1)
	clk.advance(25 * time.Second)
	if got := h.UnhealthyReason(); got != "" {
		t.Fatalf("open after create: %q", got)
	}
}

// Waits are counted: a superseded recovery's wait that ends after a newer
// wait started does not resume the window, and an unmatched end is ignored.
func TestRecoveryStalled_StaleWaitEndDoesNotResume(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportAuthorityWait(true)  // recovery 1's wait
	h.ReportAuthorityWait(true)  // recovery 2's wait
	h.ReportAuthorityWait(false) // recovery 1's wait ends late
	clk.advance(time.Minute)
	if got := h.UnhealthyReason(); got != "" || !h.AwaitingAuthority() {
		t.Fatalf("a stale wait end resumed the window: reason %q awaiting %t", got, h.AwaitingAuthority())
	}
	h.ReportAuthorityWait(false) // recovery 2's wait ends
	h.ReportAuthorityWait(false) // unmatched
	if h.AwaitingAuthority() {
		t.Fatal("still paused after every wait ended")
	}
	clk.advance(31 * time.Second)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("window after the waits: %q", got)
	}
}

// Late synced progress after a genuine stall does not clear it.
func TestRecoveryStalled_LateSyncedSliceKeepsTheStall(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportRecoveryProgress(storage.RecoveryFence, 4<<20)
	clk.advance(31 * time.Second)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("held sync past the window: %q", got)
	}
	h.ReportRecoveryProgress(storage.RecoveryFence, 8<<20) // the held sync returns
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("a late slice cleared a reported stall: %q", got)
	}
}

// Silence that already filled the window when the authority wait starts is
// a stall, though nothing sampled the health in between: the pause does not
// hide it, and the wait's end does not erase it.
func TestRecoveryStalled_SilenceBeforeTheWaitIsLatchedAtItsStart(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	clk.advance(31 * time.Second) // no progress and no health sample
	h.ReportAuthorityWait(true)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("31 s of silence before the wait, read during it: %q", got)
	}
	h.ReportAuthorityWait(false)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("after the wait ended: %q", got)
	}
}

// After the grant ends the pause, a held attach that completes no work is a
// stall once the window passes.
func TestRecoveryStalled_HeldAttachAfterTheGrantStalls(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportRecoveryProgress(storage.RecoveryFence, 4<<20)
	h.ReportAuthorityWait(true)
	clk.advance(time.Minute)     // the master's wait
	h.ReportAuthorityWait(false) // the grant: the attach starts and is held
	clk.advance(29 * time.Second)
	if got := h.UnhealthyReason(); got != "" {
		t.Fatalf("inside the window after the grant: %q", got)
	}
	clk.advance(2 * time.Second)
	if got := h.UnhealthyReason(); got != UnhealthyRecoveryStalled {
		t.Fatalf("a held attach past the window: %q", got)
	}
}
