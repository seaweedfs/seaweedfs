package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// exitNamedRefused is a startup outcome that ended on a named volume's final
// opening refusal (durable.ErrNamedOpeningRefused).
type exitNamedRefused struct{ exitStartupOutcome }

func (exitNamedRefused) ChunkStartupNamedRefused(string, uint64) bool { return true }

// A named volume's final opening refusal (a unit started again with an old
// version after a pause, the replaced disk, ...) exits with a code every
// shipped unit does not restart; its cure is in the logged cause, by case.
func TestANamedFinalOpeningRefusalIsNotRestarted(t *testing.T) {
	h, _ := exitAuthorityHost(t)
	e := newProcessExit(context.Background())
	if !chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitNamedRefused{exitStartupOutcome{expired: true}}) {
		t.Fatal("the refusal did not end the process")
	}
	out := <-e.decision
	if out.reason != "opening_refused" || !strings.Contains(out.detail, "refused for good") || strings.Contains(out.detail, "recovery") {
		t.Fatalf("named final refusal exit = %+v, want opening_refused, the cure left to the logged cause", out)
	}
	units, _ := filepath.Glob("../../deploy/systemd/sw-blockvolume*.service")
	if len(units) == 0 {
		t.Fatal("no shipped units found")
	}
	for _, u := range units {
		raw, err := os.ReadFile(u)
		if err != nil {
			t.Fatal(err)
		}
		prevented := false
		for _, line := range strings.Split(string(raw), "\n") {
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "RestartPreventExitStatus="); ok {
				for _, c := range strings.Fields(v) {
					prevented = prevented || c == strconv.Itoa(out.code)
				}
			}
		}
		if !prevented {
			t.Fatalf("%s restarts exit %d (opening_refused): 100 paused volumes would restart ten times each", filepath.Base(u), out.code)
		}
	}
}
