package command

import (
	"context"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
)

// cancelledRequestsWait bounds how long a forced stop waits for the requests it
// cancelled: one that ignores its context must not hold up the shutdown.
const cancelledRequestsWait = 5 * time.Second

// gracefulStopGrpc waits up to timeout for the running requests to end, then
// cancels them. It returns once they have ended, or cancelledRequestsWait
// (timeout, if shorter) after the cancel.
func gracefulStopGrpc(grpcS *grpc.Server, timeout time.Duration) {
	glog.V(0).Infof("Gracefully stopping gRPC server")
	pb.StopHealthWatches(grpcS)
	stopped := make(chan struct{})
	go func() {
		grpcS.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		glog.V(0).Infof("gRPC server stopped gracefully")
		return
	case <-time.After(timeout):
	}
	glog.V(0).Infof("gRPC server graceful stop timed out after %s, forcing stop", timeout)
	// Stop does not wait for the requests it cancels, GracefulStop does. What
	// they use is closed next: a change that a filer stores after it closed its
	// metadata log gets no event.
	go grpcS.Stop()
	wait := min(timeout, cancelledRequestsWait)
	select {
	case <-stopped:
	case <-time.After(wait):
		glog.Warningf("gRPC requests still running %s after they were cancelled", wait)
	}
}

// newGracefulShutdown joins shutdown callers while gRPC and HTTP drain concurrently.
func newGracefulShutdown(timeout time.Duration, stopGrpc, closeServer func(), httpServers ...*http.Server) func() {
	return sync.OnceFunc(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		var drained sync.WaitGroup
		drained.Add(1)
		go func() {
			defer drained.Done()
			stopGrpc()
		}()
		for _, server := range httpServers {
			drained.Add(1)
			go func() {
				defer drained.Done()
				if err := server.Shutdown(shutdownCtx); err != nil {
					glog.Warningf("HTTP shutdown: %v", err)
				}
			}()
		}
		drained.Wait()
		closeServer()
	})
}
