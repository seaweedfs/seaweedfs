package main

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A store open refused for a WAL fault exits with a named reason: 78 (the
// shipped units do not restart it) for a fault marker or a same-boot dirty
// mark; 75 (restarted) for a held lock, naming an operator clear when it holds
// it.
func TestWALFaultOpenRefusalsExitWithNamedReasons(t *testing.T) {
	for _, tc := range []struct {
		err    error
		code   int
		reason string
	}{
		{fmt.Errorf("open: %w", storage.ErrFaultMarked), 78, "wal_fault"},
		{fmt.Errorf("open: %w", storage.ErrWALUnclean), 78, "wal_unclean"},
		{fmt.Errorf("open: %w: %w", storage.ErrWALStoreLocked, storage.ErrLockedByClear), 75, "lock_held_by_clear"},
		{fmt.Errorf("open: %w", storage.ErrWALStoreLocked), 75, "lock_held"},
	} {
		code, reason := durableOpenFatalExit(tc.err)
		if code != tc.code || reason != tc.reason {
			t.Errorf("%v: exit %d %q; want %d %q", tc.err, code, reason, tc.code, tc.reason)
		}
		if got, ok := holderExitReasons[tc.reason]; !ok || got != tc.code {
			t.Errorf("reason %q registered as %d (%v); want %d", tc.reason, got, ok, tc.code)
		}
	}
}
