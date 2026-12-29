package s3api

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// dlmLockFiler serves locks from a DistributedLockManager, as a filer does.
type dlmLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dlm *lock_manager.DistributedLockManager
}

func (s *dlmLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	resp := &filer_pb.LockResponse{}
	var err error
	resp.LockOwner, resp.RenewToken, resp.Generation, _, err = s.dlm.LockWaiting(ctx, req.Name,
		time.Duration(req.SecondsToLock)*time.Second, req.RenewToken, req.Owner, time.Duration(req.WaitMs)*time.Millisecond)
	if err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

func (s *dlmLockFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	resp := &filer_pb.UnlockResponse{}
	if _, err := s.dlm.Unlock(req.Name, req.RenewToken); err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

// Concurrent writes to one object each hold its lock briefly; every waiter
// takes it at the previous holder's release rather than a second later.
func TestObjectWriteLockHandsOffAtRelease(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
	dlm := lock_manager.NewDistributedLockManager(filer)
	dlm.LockRing.SetSnapshot([]pb.ServerAddress{filer}, 0)
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &dlmLockFiler{dlm: dlm})
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	pb.InvalidateGrpcConnection(listener.Addr().String())

	lc := newObjectWriteLockClient(&S3ApiServerOption{
		Filers:         []pb.ServerAddress{filer},
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	})
	const writers = 16
	var wg sync.WaitGroup
	started := time.Now()
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lock := lc.NewShortLivedLock("s3.object.write:/buckets/b/k", "s3api-1", objectWriteLockTTL)
			if lock == nil {
				t.Error("lock not acquired")
				return
			}
			time.Sleep(5 * time.Millisecond)
			if err := lock.StopShortLivedLock(); err != nil {
				t.Errorf("release: %v", err)
			}
		}()
	}
	wg.Wait()
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("%d writers took %s, want under 1s", writers, elapsed)
	}
}
