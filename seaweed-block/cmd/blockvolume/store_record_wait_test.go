package main

import (
	"context"
	"errors"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The store record read waits inside the process while blockmaster gives no
// reply (Unavailable, DeadlineExceeded, a timed-out read), logging once, and
// returns the first answer; any other result returns at once (a credentials
// refusal, an older master, an answered error), and so does a shutdown.
func TestReadReplicaStoreWaitsOnlyWhileTheMasterGivesNoReply(t *testing.T) {
	prev := replicaStoreRetryEvery
	replicaStoreRetryEvery = time.Millisecond
	t.Cleanup(func() { replicaStoreRetryEvery = prev })
	want := &control.GetReplicaStoreResponse{Listed: true}
	script := func(errs ...error) (func(context.Context) (*control.GetReplicaStoreResponse, error), *int) {
		calls := 0
		return func(context.Context) (*control.GetReplicaStoreResponse, error) {
			calls++
			if calls <= len(errs) {
				return nil, errs[calls-1]
			}
			return want, nil
		}, &calls
	}
	logs := 0
	logf := func(string, ...any) { logs++ }

	read, calls := script(status.Error(codes.Unavailable, "connection refused"), status.Error(codes.DeadlineExceeded, "deadline"), context.DeadlineExceeded)
	if rec, err := readReplicaStore(context.Background(), read, logf); err != nil || rec != want || *calls != 4 || logs != 2 {
		t.Fatalf("no reply three times, then an answer: rec %v err %v calls %d logs %d (want the answer after 4 reads, 2 log lines)", rec, err, *calls, logs)
	}
	for _, e := range []error{status.Error(codes.Unauthenticated, "bad cert"), status.Error(codes.Unimplemented, "older"), status.Error(codes.Internal, "boom"), errors.New("plain")} {
		read, calls := script(e)
		if _, err := readReplicaStore(context.Background(), read, logf); !errors.Is(err, e) || *calls != 1 {
			t.Fatalf("%v: waited (%d reads) instead of returning it", e, *calls)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	never := func(context.Context) (*control.GetReplicaStoreResponse, error) {
		cancel()
		return nil, status.Error(codes.Unavailable, "down")
	}
	done := make(chan error, 1)
	go func() { _, err := readReplicaStore(ctx, never, logf); done <- err }()
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("a shutdown during the wait: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a shutdown did not end the wait")
	}
}
