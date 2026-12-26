package main

import (
	"context"
	"testing"
)

// exitOpeningStopped is a startup outcome that ended on this process's
// opening write refused or unanswered (durable.ErrOpeningStopped).
type exitOpeningStopped struct{ exitStartupOutcome }

func (exitOpeningStopped) ChunkStartupOpeningStopped(string, uint64) bool { return true }

// An opening stop exits with its own reason (75 opening_stopped: a restart
// opens by its own write), not the generic assignment_timeout; an ended
// startup without it keeps assignment_timeout.
func TestAnOpeningStopExitsWithItsOwnReason(t *testing.T) {
	h, _ := exitAuthorityHost(t)
	e := newProcessExit(context.Background())
	if !chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitOpeningStopped{exitStartupOutcome{expired: true}}) {
		t.Fatal("the opening stop did not end the process")
	}
	if out := <-e.decision; out.code != 75 || out.reason != "opening_stopped" {
		t.Fatalf("opening stop exit = %+v, want 75 opening_stopped", out)
	}
	h2, _ := exitAuthorityHost(t)
	e2 := newProcessExit(context.Background())
	chooseChunkStartupExit(e2, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h2, &exitStartupOutcome{expired: true})
	if out := <-e2.decision; out.code != 75 || out.reason != "assignment_timeout" {
		t.Fatalf("control: an ended startup without an opening stop exits %+v, want 75 assignment_timeout", out)
	}
}
