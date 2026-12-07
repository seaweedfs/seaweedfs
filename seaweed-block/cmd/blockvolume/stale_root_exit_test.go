package main

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// exitStartupCure is an ended startup that latched an operator cure.
type exitStartupCure struct {
	exitStartupOutcome
	cure string
}

func (s *exitStartupCure) ChunkStartupCure(string, uint64) string { return s.cure }

// decisionWithin is the process exit's decision, or false when none is
// chosen within d: a missing decision fails the test instead of hanging it.
func decisionWithin(e *processExit, d time.Duration) (workspaceExit, bool) {
	select {
	case out := <-e.decision:
		return out, true
	case <-time.After(d):
		return workspaceExit{}, false
	}
}

// The bounded receive's own control: an exit whose arbitration context has
// ended chooses nothing for a startup outcome, and decisionWithin reports
// that at once instead of blocking.
func TestDecisionWithinReportsAnEndedArbitration(t *testing.T) {
	h, _ := exitAuthorityHost(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := newProcessExit(ctx)
	chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitStartupCure{exitStartupOutcome{expired: true}, layout.StaleLocalRootCure})
	if out, ok := decisionWithin(e, 100*time.Millisecond); ok {
		t.Fatalf("an ended arbitration chose %+v", out)
	}
}

// A startup that ended on a stale local root (the layout refusal, or the
// chunk refusal without a foreign claim) is permanent: a restart finds the
// same root. It exits 78 reason=superseded with the cure, never the
// restartable 75. A missing local root is permanent too (the process cannot
// tell an unmounted directory from lost data, and the lost case needs a
// forced move): 78 reason=missing_local_root with its cure.
func TestAStaleOrMissingLocalRootExits78WithItsCure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cure   string
		code   int
		reason string
	}{
		{"layout stale root", layout.StaleLocalRootCure, 78, "superseded"},
		{"chunk stale root", durable.ChunkStaleLocalRootCure, 78, "superseded"},
		{"missing root", layout.MissingLocalRootCure, 78, "missing_local_root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := exitAuthorityHost(t)
			e := newProcessExit(context.Background())
			if !chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitStartupCure{exitStartupOutcome{expired: true}, tc.cure}) {
				t.Fatal("the ended startup did not end the process")
			}
			out, ok := decisionWithin(e, 3*time.Second)
			if !ok {
				t.Fatal("no exit decision")
			}
			if out.code != tc.code || out.reason != tc.reason || out.detail != tc.cure {
				t.Fatalf("exit = %+v, want %d %s with the cure", out, tc.code, tc.reason)
			}
		})
	}
}

// A master's final refusal still names the exit when the same startup also
// ended on a stale local root: MOVED stays 78 moved, FINAL stays 79 revoked.
func TestAMasterFinalExitWinsOverAStaleLocalRoot(t *testing.T) {
	for _, tc := range []struct {
		kind   control.WorkspaceLeaseRefusal_Kind
		final  string
		code   int
		reason string
	}{
		{control.WorkspaceLeaseRefusal_MOVED, "moved", 78, "moved"},
		{control.WorkspaceLeaseRefusal_FINAL, "revoked", 79, "revoked"},
	} {
		t.Run(tc.final, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			refusal, err := status.New(codes.FailedPrecondition, "final refusal").WithDetails(&control.WorkspaceLeaseRefusal{Kind: tc.kind})
			if err != nil {
				t.Fatal(err)
			}
			h, _ := exitAuthorityHost(t, func(s *exitAssignmentStream) { s.streamRefuse = refusal.Err() })
			for {
				if _, final := h.MasterWaitState(); final == tc.final {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("the master's %s refusal never reached the host", tc.final)
				case <-time.After(time.Millisecond):
				}
			}
			// The poll deadline above is not the arbitration context: a live
			// one, so a late poll cannot suppress the decision.
			e := newProcessExit(context.Background())
			if !chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitStartupCure{exitStartupOutcome{expired: true}, layout.StaleLocalRootCure}) {
				t.Fatal("no startup decision")
			}
			out, ok := decisionWithin(e, 3*time.Second)
			if !ok {
				t.Fatal("no exit decision")
			}
			if out.code != tc.code || out.reason != tc.reason {
				t.Fatalf("final %s with a stale local root chose %+v; want %d %s", tc.final, out, tc.code, tc.reason)
			}
		})
	}
}
