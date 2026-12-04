package main

import (
	"context"
	"errors"
	"testing"
)

type snapshotStopProbe struct {
	err     error
	stopped *bool
}

func (s snapshotStopProbe) StopSnapshotOperations(ctx context.Context) error {
	*s.stopped = true
	return s.err
}

func TestSnapshotOperationShutdownJoinsBeforeStorageClose(t *testing.T) {
	stopped, closed := false, false
	err := closeProviderAfterSnapshotOperations(snapshotStopProbe{stopped: &stopped}, func() error {
		if !stopped {
			t.Error("storage closed before its snapshot borrower stopped")
		}
		closed = true
		return nil
	})
	if err != nil || !closed {
		t.Fatalf("shutdown: closed=%v err=%v", closed, err)
	}
	stopped, closed = false, false
	refusal := errors.New("snapshot worker did not join")
	err = closeProviderAfterSnapshotOperations(snapshotStopProbe{stopped: &stopped, err: refusal}, func() error { closed = true; return nil })
	if !errors.Is(err, refusal) || closed {
		t.Fatalf("unjoined borrower allowed storage close: closed=%v err=%v", closed, err)
	}
}
