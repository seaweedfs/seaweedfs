package mount

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// readOnlyCreateFiler refuses every create as a write to a read-only path.
type readOnlyCreateFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	creates atomic.Int32
}

func (f *readOnlyCreateFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.creates.Add(1)
	return &filer_pb.CreateEntryResponse{
		Error:     "read only: /buckets/b/ (e.g. bucket over quota)",
		ErrorCode: filer_pb.FilerError_READ_ONLY,
	}, nil
}

// The first filer's verdict is the answer even when the next filer is down. The
// walk must not trade it for that filer's transport error and retry.
func TestWithFilerClientKeepsTheFirstFilersVerdict(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := pb.NewGrpcServer()
	filer := &readOnlyCreateFiler{}
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	// A port nothing listens on: dialing it fails as Unavailable.
	down, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	downPort := down.Addr().(*net.TCPAddr).Port
	_ = down.Close()

	wfs := &WFS{
		option: &Option{
			FilerAddresses: []pb.ServerAddress{
				pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port),
				pb.NewServerAddressWithGrpcPort("127.0.0.1:2", downPort),
			},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	start := time.Now()
	err = wfs.withFilerClient(context.Background(), false, time.Second, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, createErr := filer_pb.CreateEntryWithResponse(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: "/buckets/b",
			Entry:     &filer_pb.Entry{Name: "f"},
		})
		return createErr
	})
	if !errors.Is(err, filer_pb.ErrReadOnly) {
		t.Fatalf("withFilerClient error = %v, want the first filer's ErrReadOnly", err)
	}
	if n := filer.creates.Load(); n != 1 {
		t.Fatalf("creates = %d, want 1: a verdict must not be retried", n)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("withFilerClient took %v for a verdict", elapsed)
	}
}

// A consumer that stopped following is done with every filer, so the walk must
// not open the call again on the next address.
func TestWithFilerClientStopsTheWalkOnStopFollowing(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := pb.NewGrpcServer()
	filer_pb.RegisterSeaweedFilerServer(server, &readOnlyCreateFiler{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	port := listener.Addr().(*net.TCPAddr).Port

	wfs := &WFS{
		option: &Option{
			FilerAddresses: []pb.ServerAddress{
				pb.NewServerAddressWithGrpcPort("127.0.0.1:1", port),
				pb.NewServerAddressWithGrpcPort("127.0.0.1:2", port),
			},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	var calls atomic.Int32
	err = wfs.withFilerClient(context.Background(), true, 0, func(context.Context, filer_pb.SeaweedFilerClient) error {
		calls.Add(1)
		return fmt.Errorf("meta cache closed: %w", pb.ErrStopFollowing)
	})
	if !errors.Is(err, pb.ErrStopFollowing) {
		t.Fatalf("withFilerClient error = %v, want ErrStopFollowing", err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("the call ran on %d filers, want 1", n)
	}
}

// A stopped follow stays final when its cause reads as a transport failure.
func TestIsRetryableFilerCallStopFollowing(t *testing.T) {
	for _, cause := range []string{"transport is closing", "connection refused"} {
		err := fmt.Errorf("%w: %w", pb.ErrStopFollowing, errors.New(cause))
		if isRetryableFilerCall(err) {
			t.Fatalf("isRetryableFilerCall(%v) = true, want false", err)
		}
	}
}

// missingEntryFiler answers every lookup the way a filer does for a path it
// does not have.
type missingEntryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	lookups atomic.Int32
}

func (f *missingEntryFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookups.Add(1)
	return nil, filer_pb.ErrNotFound
}

// A live filer's "not found" is the answer while the other filers are down,
// from whichever filer the walk starts at, and the walk stays on that filer.
func TestWithFilerClientKeepsTheLiveFilersNotFound(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := pb.NewGrpcServer()
	filer := &missingEntryFiler{}
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	down, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	downPort := down.Addr().(*net.TCPAddr).Port
	_ = down.Close()

	wfs := &WFS{
		option: &Option{
			FilerAddresses: []pb.ServerAddress{
				pb.NewServerAddressWithGrpcPort("127.0.0.1:1", downPort),
				pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port),
				pb.NewServerAddressWithGrpcPort("127.0.0.1:3", downPort),
			},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	for _, startAt := range []int32{0, 1, 2} {
		atomic.StoreInt32(&wfs.option.filerIndex, startAt)
		before := filer.lookups.Load()
		start := time.Now()
		err = wfs.withFilerClient(context.Background(), false, time.Second, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/etc/seaweedfs", Name: "filer.conf"})
			return lookupErr
		})
		if err != filer_pb.ErrNotFound {
			t.Fatalf("start at %d: withFilerClient error = %v, want ErrNotFound", startAt, err)
		}
		if n := filer.lookups.Load() - before; n != 1 {
			t.Fatalf("start at %d: lookups = %d, want 1", startAt, n)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("start at %d: withFilerClient took %v for a missing entry", startAt, elapsed)
		}
		if i := atomic.LoadInt32(&wfs.option.filerIndex); i != 1 {
			t.Fatalf("start at %d: filerIndex = %d, want the live filer 1", startAt, i)
		}
	}
}

// refusingUpdateFiler answers every update with the status refusal.
type refusingUpdateFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	refusal error
	updates atomic.Int32
}

func (f *refusingUpdateFiler) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.updates.Add(1)
	return nil, f.refusal
}

// An update that is refused because the entry has changed, or is gone, has its
// answer from the live filer, whichever filer the walk starts at. A filer that
// is down must not turn it into a retry, nor must the path in the message.
func TestWithFilerClientKeepsTheLiveFilersRefusalOfAnUpdate(t *testing.T) {
	for _, code := range []codes.Code{codes.FailedPrecondition, codes.NotFound} {
		t.Run(code.String(), func(t *testing.T) {
			filer := &refusingUpdateFiler{refusal: status.Error(code, "refused: /transport/f")}
			live, down := listenFiler(t, filer), pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1)
			wfs := &WFS{option: &Option{
				FilerAddresses: []pb.ServerAddress{down, live, down},
				GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			}}
			for startAt := range int32(3) {
				atomic.StoreInt32(&wfs.option.filerIndex, startAt)
				before := filer.updates.Load()
				err := wfs.withFilerClient(context.Background(), false, time.Second, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					_, updateErr := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/transport", Entry: &filer_pb.Entry{Name: "f"}})
					return updateErr
				})
				if status.Code(err) != code {
					t.Fatalf("start at %d: withFilerClient error = %v, want %v", startAt, err, code)
				}
				if n := filer.updates.Load() - before; n != 1 {
					t.Fatalf("start at %d: updates = %d, want 1", startAt, n)
				}
				if i := atomic.LoadInt32(&wfs.option.filerIndex); i != 1 {
					t.Fatalf("start at %d: filerIndex = %d, want the live filer 1", startAt, i)
				}
			}
		})
	}
}
