package main

import (
	"context"
	"errors"
	"testing"
)

// A marker that cannot be written stops the process through the typed exit
// latch (78 wal_fault, with a last-exit record), never by a direct Exit.
func TestWALFaultFailStopLatchesTheTypedExit(t *testing.T) {
	e := newProcessExit(context.Background())
	e.walFaultFailStop(errors.New("marker write failed"))
	select {
	case out := <-e.decision:
		if out.code != exitWorkspaceSuperseded || out.reason != "wal_fault" || out.detail == "" {
			t.Fatalf("latched %d %q %q; want 78 wal_fault with its cure", out.code, out.reason, out.detail)
		}
	default:
		t.Fatal("FailStop latched no exit")
	}
}
