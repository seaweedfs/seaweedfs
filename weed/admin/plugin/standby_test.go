package plugin

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type helloStream struct {
	grpc.ServerStream
}

func (helloStream) Context() context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}})
}

func (helloStream) Send(*plugin_pb.AdminToWorkerMessage) error { return nil }
func (helloStream) Recv() (*plugin_pb.WorkerToAdminMessage, error) {
	return &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_Hello{Hello: &plugin_pb.WorkerHello{WorkerId: "worker-a"}}}, nil
}

func TestStandbyTurnsWorkersAway(t *testing.T) {
	r, err := New(Options{Scheduling: func() (bool, string) { return false, "admin server b" }})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Shutdown()
	err = r.WorkerStream(helloStream{})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "admin server b") {
		t.Fatalf("got %v", err)
	}
	if len(r.ListWorkers()) != 0 {
		t.Fatal("the worker was registered")
	}
}

// A server that no longer schedules finishes the job it started, and leaves the
// rest of the batch to the server that took over.
func TestRunEndsOnStandby(t *testing.T) {
	const jobType = "s3_lifecycle"
	var standby atomic.Bool
	p, err := New(Options{Scheduling: func() (bool, string) { return !standby.Load(), "" }})
	require.NoError(t, err)
	defer p.Shutdown()
	p.clusterContextProvider = func(context.Context) (*plugin_pb.ClusterContext, error) {
		return &plugin_pb.ClusterContext{}, nil
	}
	worker := newOverlapWorker(p, jobType, "a", "b", "c")
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		p.runJobTypeIteration(jobType, overlapPolicy)
	}()
	await(t, "the first job", worker.started)
	standby.Store(true)
	time.Sleep(2 * standbyPollInterval)
	close(worker.finish)
	await(t, "the end of the run", ended)

	worker.mu.Lock()
	defer worker.mu.Unlock()
	require.Len(t, worker.runsByKey, 1)
}

// A worker cancels its jobs when it is disconnected, so it stays until they end.
func TestWorkersWithAJobStayOnStandby(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	worker := newOverlapWorker(p, "s3_lifecycle")
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_, err := p.ExecuteJob(t.Context(), &plugin_pb.JobSpec{JobId: "1", JobType: "s3_lifecycle"}, &plugin_pb.ClusterContext{}, 1)
		assert.NoError(t, err)
	}()
	await(t, "the job", worker.started)
	p.DisconnectWorkers()
	select {
	case <-worker.session.done:
		t.Fatal("the worker was disconnected with its job")
	default:
	}
	close(worker.finish)
	await(t, "the end of the job", ended)
	p.DisconnectWorkers()
	await(t, "the end of the stream", worker.session.done)
}
