package chunkstore

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A filer that was away for
// half a minute answers the client's calls within seconds of its return, and
// while it is away every call fails at once instead of waiting for it.
func TestFilerClientReachesAReturnedFilerWithinSeconds(t *testing.T) {
	t.Parallel()
	const away, within = 32 * time.Second, 3500 * time.Millisecond
	ln := waits.Listen(t)
	// The port stays held: until the filer serves, each connection is closed at once.
	gate := &startingListener{Listener: ln, serving: make(chan struct{})}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, &configFiler{})
	go func() { _ = srv.Serve(gate) }()
	defer srv.Stop()
	c, err := DialSWFS(SWFSConfig{FilerGRPC: ln.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		began := time.Now()
		_, err := c.fc.GetFilerConfiguration(ctx, &filerpb.GetFilerConfigurationRequest{})
		if err != nil && (status.Code(err) != codes.Unavailable || time.Since(began) > 4*time.Second) {
			t.Fatalf("a call to the absent filer took %s and ended with %v; want Unavailable at once", time.Since(began), err)
		}
		return err
	}
	ctx, cancel := waits.Deadline(t, context.Background(), away+90*time.Second)
	defer cancel()
	gone := time.Now()
	if err := waits.Poll(ctx, "the filer to have been away for half a minute", 200*time.Millisecond, func(ctx context.Context) (bool, error) {
		if call(ctx) == nil {
			t.Fatal("the absent filer answered")
		}
		return time.Since(gone) > away, nil
	}); err != nil {
		t.Fatal(err)
	}
	close(gate.serving)
	back := time.Now()
	if err := waits.Poll(ctx, "a call to succeed after the filer's return", 50*time.Millisecond, func(ctx context.Context) (bool, error) {
		err := call(ctx)
		return err == nil, err
	}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(back); took > within {
		t.Fatalf("the first call succeeded %s after the filer's return, want at most %s", took.Round(time.Millisecond), within)
	}
}
