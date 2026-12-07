package main

import (
	"bytes"
	"context"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
)

// The adapter emits its post-event log while holding the projection mutex.
// Holding that writer exercises the real mutex without adding a product hook.
type exitProjectionHold struct {
	entered, release chan struct{}
	once             sync.Once
}

func (g *exitProjectionHold) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(" post-event=")) {
		g.once.Do(func() { close(g.entered) })
		<-g.release
	}
	return len(p), nil
}

func TestHolderExitArbitrationDoesNotReadHeldProjection(t *testing.T) {
	mode := os.Getenv("HOLDER_EXIT_PROJECTION_CHILD")
	if mode == "" {
		for _, mode := range []string{"retry", "startup", "ACK"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHolderExitArbitrationDoesNotReadHeldProjection$")
				cmd.Env = append(os.Environ(), "HOLDER_EXIT_PROJECTION_CHILD="+mode)
				out, err := cmd.CombinedOutput()
				if ctx.Err() != nil || err != nil {
					t.Fatalf("child must release and join itself: %v parent=%v %s", err, ctx.Err(), out)
				}
			})
		}
		return
	}
	h, err := volume.New(volume.Config{MasterAddr: "127.0.0.1:1", ServerID: "s", VolumeID: "v", ReplicaID: "r", DataAddr: "127.0.0.1:0", CtrlAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	gate := &exitProjectionHold{entered: make(chan struct{}), release: make(chan struct{})}
	old := log.Writer()
	log.SetOutput(gate)
	defer log.SetOutput(old)
	var release sync.Once
	defer release.Do(func() { close(gate.release) })
	applied := make(chan struct{})
	go func() { defer close(applied); h.Adapter().OnAssignment(adapter.AssignmentInfo{}) }()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("adapter did not hold projection")
	}
	e := newProcessExit(context.Background())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		switch mode {
		case "retry":
			e.choose(workspaceRetryOutcome("lease_expired", h, false))
		case "startup":
			chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitStartupOutcome{expired: true})
		case "ACK":
			done := make(chan error, 1)
			done <- nil
			finishWorkspaceLease(e, flags{}, h, done)
		}
	}()
	timely := false
	select {
	case <-e.done:
		timely = true
	case <-time.After(250 * time.Millisecond):
	}
	// Release and join even the deliberately failing control; the parent bounds
	// all host teardown if a future regression stops either join from returning.
	release.Do(func() { close(gate.release) })
	<-applied
	<-finished
	log.SetOutput(io.Discard)
	if !timely {
		t.Fatal("optional projection read delayed exit arbitration")
	}
	out := <-e.decision
	wantCode, wantReason := 75, "lease_expired"
	if mode == "startup" {
		wantReason = "assignment_timeout"
	}
	if mode == "ACK" {
		wantCode, wantReason = 0, "revoked"
	}
	if out.code != wantCode || out.reason != wantReason {
		t.Fatalf("decision=%+v want=%d/%s", out, wantCode, wantReason)
	}
}
