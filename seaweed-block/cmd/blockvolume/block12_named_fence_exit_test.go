package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A gap of the code against the module, closed. A NAMED volume's
// process whose layer latched its fence (its own record write was refused:
// the record names another holder) EXITS: the same watcher as a lease
// holder's, one condition. The exit is the restartable 75 binding_lost:
// the unit starts it again by name and its opening decides.
func TestANamedProcessExitsWhenItsFenceLatches(t *testing.T) {
	f := flags{namedVolume: "n1", volumeID: "n1", durableImpl: "walstore-chunk"}
	e := newProcessExit(context.Background())
	stub := &runtimeFenceStub{updates: make(chan struct{}, 1)}
	done := startRuntimeFenceWatch(t, e, f, stub)
	select {
	case out := <-e.decision:
		t.Fatalf("an exit was chosen while not fenced: %+v", out)
	case <-done:
		t.Fatal("the watcher of a named volume returned at once: a fenced named process would never exit")
	case <-time.After(100 * time.Millisecond):
	}
	stub.fenced.Store(true)
	stub.updates <- struct{}{}
	select {
	case out := <-e.decision:
		if out.code != exitWorkspaceRetry || out.reason != "binding_lost" || !out.facts.HeadFenced ||
			!strings.Contains(out.detail, "started again by name") {
			t.Fatalf("exit %+v; want 75 %s (head fenced) whose detail says it is started again by name", out, "binding_lost")
		}
		if code, ok := holderExitReasons[out.reason]; !ok || code != exitWorkspaceRetry {
			t.Fatalf("the exit reason %q maps to %d (known %v); want 75", out.reason, code, ok)
		}
	case <-time.After(runtimeFenceWait):
		t.Fatal("no exit chosen after the named process's fence latched")
	}
	select {
	case <-done:
	case <-time.After(runtimeFenceWait):
		t.Fatal("the watcher chose the exit but did not return")
	}
}
