package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func newStoppableFilerServer() *FilerServer {
	fs := &FilerServer{}
	fs.subscriptionsStopped, fs.stopSubscriptions = context.WithCancel(context.Background())
	return fs
}

func TestStopSubscriptionsEndsOpenSubscriptions(t *testing.T) {
	fs := newStoppableFilerServer()
	ctx, cancel := fs.subscriptionContext(context.Background())
	defer cancel()

	select {
	case <-ctx.Done():
		t.Fatal("subscription ended before StopSubscriptions")
	default:
	}
	fs.StopSubscriptions()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("subscription still open after StopSubscriptions")
	}
}

func TestSubscriptionStartedAfterStopEndsAtOnce(t *testing.T) {
	fs := newStoppableFilerServer()
	fs.StopSubscriptions()
	ctx, cancel := fs.subscriptionContext(context.Background())
	defer cancel()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("a subscription started during shutdown stayed open")
	}
}

func TestSubscriptionStillEndsWithItsStream(t *testing.T) {
	fs := newStoppableFilerServer()
	stream, closeStream := context.WithCancel(context.WithValue(context.Background(), struct{}{}, "peer"))
	ctx, cancel := fs.subscriptionContext(stream)
	defer cancel()
	if ctx.Value(struct{}{}) != "peer" {
		t.Error("subscription context lost the stream's values")
	}
	closeStream()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("subscription outlived its stream")
	}
}

func TestSubscriptionContextWithoutStopSignal(t *testing.T) {
	fs := &FilerServer{}
	fs.StopSubscriptions()
	ctx, cancel := fs.subscriptionContext(context.Background())
	select {
	case <-ctx.Done():
		t.Fatal("subscription ended although nothing stopped it")
	default:
	}
	cancel()
	<-ctx.Done()
}

// A follower reads a clean end as "done" and stops for good (util.RetryUntil
// returns on nil), so a subscription that StopSubscriptions ended must not
// end cleanly.
func TestStoppedSubscriptionEndsUnavailable(t *testing.T) {
	fs := newStoppableFilerServer()
	fs.StopSubscriptions()
	err := fs.endOfSubscription(context.Background(), nil)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("stopped subscription ended with %v, want Unavailable", err)
	}
}

func TestSubscriptionEndsCleanlyWithoutStop(t *testing.T) {
	fs := newStoppableFilerServer()
	if err := fs.endOfSubscription(context.Background(), nil); err != nil {
		t.Fatalf("subscription without shutdown ended with %v, want nil", err)
	}
	if err := (&FilerServer{}).endOfSubscription(context.Background(), nil); err != nil {
		t.Fatalf("server without stop signal ended with %v, want nil", err)
	}
}

func TestSubscriptionErrorPassesThroughStop(t *testing.T) {
	fs := newStoppableFilerServer()
	fs.StopSubscriptions()
	want := errors.New("reading from persisted logs")
	if err := fs.endOfSubscription(context.Background(), want); !errors.Is(err, want) {
		t.Fatalf("got %v, want the handler's own error", err)
	}
}

func TestClosedStreamEndsCleanlyDuringStop(t *testing.T) {
	fs := newStoppableFilerServer()
	fs.StopSubscriptions()
	stream, closeStream := context.WithCancel(context.Background())
	closeStream()
	if err := fs.endOfSubscription(stream, nil); err != nil {
		t.Fatalf("stream the client closed ended with %v, want nil", err)
	}
}

// A read pass surfaces StopSubscriptions as a wrapped context.Canceled; on the
// wire that must still read as Unavailable so followers retry.
func TestCanceledReadEndsUnavailableDuringStop(t *testing.T) {
	fs := newStoppableFilerServer()
	fs.StopSubscriptions()
	canceled := fmt.Errorf("reading from persisted logs: %w", context.Canceled)
	if err := fs.endOfSubscription(context.Background(), canceled); status.Code(err) != codes.Unavailable {
		t.Fatalf("stopped read ended with %v, want Unavailable", err)
	}
}

func TestCanceledReadPassesThroughWithoutStop(t *testing.T) {
	fs := newStoppableFilerServer()
	canceled := fmt.Errorf("reading from persisted logs: %w", context.Canceled)
	if err := fs.endOfSubscription(context.Background(), canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the handler's own error", err)
	}
}

// Neither read loop checks ctx per entry; the entry callback does.
func TestEachLogEntryFnEndsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var filtered int64
	fn := eachLogEntryFn(ctx, &filer_pb.SubscribeMetadataRequest{}, nil, nil, &filtered)
	done, err := fn(&filer_pb.LogEntry{})
	if !done || err != nil {
		t.Fatalf("cancelled subscription returned done=%v err=%v, want a clean end", done, err)
	}
}

// A mount keeps its write stream open for as long as it runs, so the filer has
// to end it, or GracefulStop waits out its timeout on it. What the filer took
// from the stream is stored and answered first.
func TestStopSubscriptionsEndsWriteStreams(t *testing.T) {
	fs, store := newTxnTestServer(t, nil)
	fs.subscriptionsStopped, fs.stopSubscriptions = context.WithCancel(context.Background())
	storing, stored := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(stored) })
	t.Cleanup(release)
	store.afterOp = func(_ string, p util.FullPath) {
		if p == "/d/slow" {
			close(storing)
			<-stored
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fs)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	open := func() grpc.BidiStreamingClient[filer_pb.StreamMutateEntryRequest, filer_pb.StreamMutateEntryResponse] {
		stream, err := filer_pb.NewSeaweedFilerClient(conn).StreamMutateEntry(ctx)
		require.NoError(t, err)
		return stream
	}
	idle, writing := open(), open()
	require.NoError(t, writing.Send(&filer_pb.StreamMutateEntryRequest{RequestId: 7, Request: &filer_pb.StreamMutateEntryRequest_CreateRequest{
		CreateRequest: &filer_pb.CreateEntryRequest{Directory: "/d", Entry: &filer_pb.Entry{Name: "slow", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}},
	}}))
	select {
	case <-storing:
	case <-ctx.Done():
		t.Fatal("the create did not reach the store")
	}

	fs.StopSubscriptions()
	_, err = idle.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err), "stream without a request: %v", err)
	stopped := make(chan struct{})
	go func() { server.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("the server stopped before it answered the request")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	answer, err := writing.Recv()
	require.NoError(t, err)
	require.Equal(t, uint64(7), answer.RequestId)
	require.Empty(t, answer.Error)
	_, err = writing.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err), "stream with a request: %v", err)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop still waits for the write streams")
	}
}
