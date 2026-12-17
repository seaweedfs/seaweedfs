package main

import "testing"

// A start that finds the volume's lock held must neither serve nor give up:
// it exits with a named, retryable reason (the 75 class, which the shipped
// units restart), so it comes back when the holder ends. lock_held_by_clear
// names an operator clear in progress; lock_held any other holder.
func TestPendingRestartHoldLockHeldReasonsAreNamedAndRetryable(t *testing.T) {
	for _, reason := range []string{"lock_held_by_clear", "lock_held"} {
		code, ok := holderExitReasons[reason]
		if !ok {
			t.Fatalf("no exit reason %q", reason)
		}
		if code != 75 {
			t.Fatalf("reason %q exits %d; want 75 (retryable; 78 would stop the unit for good)", reason, code)
		}
	}
}
