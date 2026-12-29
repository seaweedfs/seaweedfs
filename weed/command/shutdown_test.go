package command

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
)

type blockingIamCache struct {
	s3_pb.UnimplementedSeaweedS3IamCacheServer
	entered chan struct{}
	release chan struct{}
	// cancelled, if set, is what the handler still does once its context ended
	cancelled func()
}

func (b *blockingIamCache) PutIdentity(ctx context.Context, _ *iam_pb.PutIdentityRequest) (*iam_pb.PutIdentityResponse, error) {
	close(b.entered)
	// Stop only cancels handler contexts; it cannot interrupt a handler that ignores them.
	select {
	case <-b.release:
		return &iam_pb.PutIdentityResponse{}, nil
	case <-ctx.Done():
		if b.cancelled != nil {
			b.cancelled()
		}
		return nil, ctx.Err()
	}
}

func startBlockingGrpc(t *testing.T, cancelled func()) (grpcS *grpc.Server, release func(), rpcErr chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	handler := &blockingIamCache{entered: make(chan struct{}), release: make(chan struct{}), cancelled: cancelled}
	grpcS = grpc.NewServer()
	s3_pb.RegisterSeaweedS3IamCacheServer(grpcS, handler)
	go grpcS.Serve(listener)
	t.Cleanup(grpcS.Stop)
	release = sync.OnceFunc(func() { close(handler.release) })
	t.Cleanup(release)

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	rpcErr = make(chan error, 1)
	go func() {
		_, err := s3_pb.NewSeaweedS3IamCacheClient(conn).PutIdentity(context.Background(), &iam_pb.PutIdentityRequest{})
		rpcErr <- err
	}()
	<-handler.entered
	return grpcS, release, rpcErr
}

func TestGracefulStopGrpcWaitsForInFlightRPC(t *testing.T) {
	grpcS, release, rpcErr := startBlockingGrpc(t, nil)

	stopped := make(chan struct{})
	go func() { gracefulStopGrpc(grpcS, 5*time.Second); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("gRPC stopped while an RPC was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if err := <-rpcErr; err != nil {
		t.Errorf("in-flight RPC failed: %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("gRPC graceful stop did not return after the RPC completed")
	}
}

func TestGracefulStopGrpcForcesStopAfterTimeout(t *testing.T) {
	grpcS, _, rpcErr := startBlockingGrpc(t, nil)

	stopped := make(chan struct{})
	go func() { gracefulStopGrpc(grpcS, 50*time.Millisecond); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("gRPC graceful stop did not honour its timeout")
	}
	if err := <-rpcErr; err == nil {
		t.Error("in-flight RPC succeeded although the server was force-stopped")
	}
}

// A request that the forced stop cancels can be past the point where it looks
// at its context. The caller closes what it uses next, so it has to be waited for.
func TestGracefulStopGrpcWaitsForACancelledRPCToEnd(t *testing.T) {
	var ended atomic.Bool
	grpcS, _, _ := startBlockingGrpc(t, func() {
		time.Sleep(200 * time.Millisecond)
		ended.Store(true)
	})
	gracefulStopGrpc(grpcS, time.Second)
	if !ended.Load() {
		t.Error("gRPC stopped while a cancelled RPC was still at work")
	}
}

func TestGracefulStopGrpcLeavesAnRPCThatIgnoresItsCancel(t *testing.T) {
	stuck := make(chan struct{})
	grpcS, _, _ := startBlockingGrpc(t, func() { <-stuck })
	t.Cleanup(func() { close(stuck) }) // before the server's own cleanup, which waits for the RPC

	stopped := make(chan struct{})
	// the wait after the cancel is no longer than the timeout
	go func() { gracefulStopGrpc(grpcS, 50*time.Millisecond); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second): // headroom for a loaded runner
		t.Fatal("an RPC that ignores its cancelled context held up the stop")
	}
}
