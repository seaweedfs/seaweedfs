package master

import (
	"context"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// A delete step is logged once, by the write that took it. The reservation
// store persists a rerun's unchanged reservation too: a repeated Mark, a
// repeated Commit and a Mark after the Commit change nothing and log nothing.
func TestDeleteStepsAreLoggedOncePerTransition(t *testing.T) {
	logs := &lockedBuffer{}
	_, conn, ctx := reviewBindingHostBeforeStart(t, func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}, nil
	}, func(h *Host) { h.log = log.New(logs, "", 0) })
	lc := control.NewLifecycleServiceClient(conn)
	req := &control.MarkVolumeDeletingRequest{VolumeId: "gone", Token: "d1"}
	mark := func() error { _, err := lc.MarkVolumeDeleting(ctx, req); return err }
	commit := func() error { _, err := lc.CommitVolumeDeleting(ctx, req); return err }
	for i, call := range []func() error{mark, mark, commit, commit, mark} {
		if err := call(); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}
	requireDeleteSteps(t, logs.String(), "gone", "d1", 0,
		deleteStepRecorded+" state=admitted", deleteStepCommitted+" state=committed")
}

// The documented limit: the step lines are diagnostics written only after a
// confirmed durable write, and the reservation store is the record. A write
// whose outcome is unknown (the directory sync after the rename fails) logs
// no line; the store keeps its protective change in memory, so the retry
// that then succeeds reads the reservation unchanged and logs none either.
// The store still holds the committed reservation. Mark and Commit both.
func TestAnUnconfirmedDeleteStepWriteAndItsRetryLogNoLineTheStoreIsTheRecord(t *testing.T) {
	logs := &lockedBuffer{}
	h, conn, ctx := reviewBindingHostBeforeStart(t, func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}, nil
	}, func(h *Host) { h.log = log.New(logs, "", 0) })
	lc := control.NewLifecycleServiceClient(conn)
	req := &control.MarkVolumeDeletingRequest{VolumeId: "gone", Token: "d1"}
	unknown := func() error { return errors.New("injected directory sync failure") }
	for _, call := range []struct {
		name string
		rpc  func() error
	}{
		{"mark", func() error { _, err := lc.MarkVolumeDeleting(ctx, req); return err }},
		{"commit", func() error { _, err := lc.CommitVolumeDeleting(ctx, req); return err }},
	} {
		h.lifecycle.Deletions.SetDirSyncHookForTest(unknown)
		err := call.rpc()
		h.lifecycle.Deletions.SetDirSyncHookForTest(nil)
		if err == nil {
			t.Fatalf("%s with a failing directory sync: no error; want the unknown outcome", call.name)
		}
		if err := call.rpc(); err != nil {
			t.Fatalf("%s retry: %v", call.name, err)
		}
	}
	requireDeleteSteps(t, logs.String(), "gone", "d1", 0)
	if !h.lifecycle.Deletions.CommittedSnapshot("gone") {
		t.Fatal("the store does not hold the committed reservation: it is the record")
	}
}

// A step's time is its own write's: the admission of a workspace delete is
// dated when its write completed, before the commit that follows starts, not
// when the lines are written after the reservation returns. A commit whose
// write fails is no step: the recorded line alone is written.
func TestDeleteStepIsDatedAtItsWriteAndAFailedCommitLogsNone(t *testing.T) {
	logs := &lockedBuffer{}
	h, _, _, _, _ := neverCreatedVolumeLogged(t, false, log.New(logs, "", 0))
	writes := 0
	var commitWriteStarted time.Time
	h.lifecycle.Deletions.SetPersistHookForTest(func() error {
		writes++
		if writes == 2 { // the commit's write, held, then failed
			commitWriteStarted = time.Now()
			time.Sleep(50 * time.Millisecond)
			return errors.New("injected commit write failure")
		}
		return nil
	})
	err := h.VolumeDeleteAuthority("v", "held").Reserve(context.Background())
	h.lifecycle.Deletions.SetPersistHookForTest(nil)
	if err == nil || writes != 2 {
		t.Fatalf("reserve with a failing commit write: writes=%d err=%v; want the commit's write to fail", writes, err)
	}
	var lines []string
	for _, l := range strings.Split(logs.String(), "\n") {
		if _, rest, ok := strings.Cut(l, "blockmaster: delete step="); ok {
			lines = append(lines, rest)
		}
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], deleteStepRecorded+" ") {
		t.Fatalf("delete step lines %q; want the recorded line alone", lines)
	}
	_, stamp, _ := strings.Cut(lines[0], " at=")
	at, perr := time.Parse(time.RFC3339Nano, stamp)
	if perr != nil {
		t.Fatalf("at: %v", perr)
	}
	if !at.Before(commitWriteStarted) {
		t.Fatalf("recorded at %s, not before the commit's write started at %s", at.UTC().Format(time.RFC3339Nano), commitWriteStarted.UTC().Format(time.RFC3339Nano))
	}
}
