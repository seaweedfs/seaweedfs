package plugin

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

const limitTestJobType = "vacuum"

// heldJobs counts the jobs fake workers run and keeps each running until finish is closed.
type heldJobs struct {
	running, peak atomic.Int32
	finish        chan struct{}
}

// serveHeldJobs connects a worker that proposes detected jobs and runs what it is given.
func (h *heldJobs) serveHeldJobs(p *Plugin, workerID string, detected int) {
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: workerID, Capabilities: []*plugin_pb.JobTypeCapability{{
		JobType: limitTestJobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 4,
	}}})
	session := &streamSession{workerID: workerID, outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 64), done: make(chan struct{})}
	p.putSession(session)
	run := func(requestID, jobID string) {
		running := h.running.Add(1)
		for peak := h.peak.Load(); running > peak && !h.peak.CompareAndSwap(peak, running); peak = h.peak.Load() {
		}
		select {
		case <-h.finish:
		case <-p.shutdownCh:
		}
		h.running.Add(-1)
		p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
			JobCompleted: &plugin_pb.JobCompleted{RequestId: requestID, JobId: jobID, JobType: limitTestJobType, Success: true},
		}})
	}
	go func() {
		for {
			select {
			case <-p.shutdownCh:
				return
			case request := <-session.outgoing:
				if request.GetRunDetectionRequest() != nil {
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionProposals{
						DetectionProposals: &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: limitTestJobType, Proposals: limitTestProposals("detected", detected)},
					}})
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{
						DetectionComplete: &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: limitTestJobType, Success: true, TotalProposals: int32(detected)},
					}})
				} else if execute := request.GetExecuteJobRequest(); execute != nil {
					go run(request.RequestId, execute.Job.JobId)
				}
			}
		}
	}()
}

func limitTestProposals(name string, count int) []*plugin_pb.JobProposal {
	proposals := make([]*plugin_pb.JobProposal, 0, count)
	for i := range count {
		id := fmt.Sprintf("%s-%d", name, i)
		proposals = append(proposals, &plugin_pb.JobProposal{ProposalId: id, JobType: limitTestJobType, DedupeKey: id})
	}
	return proposals
}

func newLimitTestPlugin(t *testing.T, limit, perWorker int32) (*Plugin, schedulerPolicy) {
	p, err := New(Options{ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
		return &plugin_pb.ClusterContext{}, nil
	}})
	require.NoError(t, err)
	t.Cleanup(p.Shutdown)
	require.NoError(t, p.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{JobType: limitTestJobType, AdminRuntime: &plugin_pb.AdminRuntimeConfig{
		Enabled: true, GlobalExecutionConcurrency: limit, PerWorkerExecutionConcurrency: perWorker,
	}}))
	policy, enabled, err := p.loadSchedulerPolicy(limitTestJobType)
	require.NoError(t, err)
	require.True(t, enabled)
	policy.ExecutorReserveBackoff = time.Millisecond
	// Only the dispatches a test starts: the scheduler of the plugin has nothing due.
	p.bringDetectionForward(limitTestJobType, time.Hour)
	return p, policy
}

// When two dispatches for the same job type overlap, they share the limit instead of
// doubling it. A dispatch that does not overlap another one can still use the full limit.
func TestGlobalConcurrencyIsSharedByOverlappingDispatches(t *testing.T) {
	const jobsPerDispatch = 6
	for _, tc := range []struct {
		name                      string
		limit, perWorker, workers int32
		iteration, proposals      bool
	}{
		{name: "one at a time", limit: 1, perWorker: 1, workers: 3, iteration: true, proposals: true},
		{name: "one job per worker", limit: 2, perWorker: 1, workers: 6, iteration: true, proposals: true},
		{name: "several jobs per worker", limit: 4, perWorker: 4, workers: 3, iteration: true, proposals: true},
		{name: "iteration alone", limit: 4, perWorker: 2, workers: 3, iteration: true},
		{name: "proposals alone", limit: 4, perWorker: 2, workers: 3, proposals: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, policy := newLimitTestPlugin(t, tc.limit, tc.perWorker)
			jobs := &heldJobs{finish: make(chan struct{})}
			for i := range tc.workers {
				jobs.serveHeldJobs(p, fmt.Sprintf("worker-%d", i), jobsPerDispatch)
			}

			ended, want := make(chan struct{}, 2), 0
			if tc.iteration {
				want += jobsPerDispatch
				go func() {
					p.runJobTypeIteration(limitTestJobType, policy)
					ended <- struct{}{}
				}()
				require.Eventually(t, func() bool { return jobs.running.Load() == tc.limit }, 10*time.Second, time.Millisecond)
			}
			if tc.proposals {
				want += jobsPerDispatch
				go func() {
					p.DispatchProposals(context.Background(), limitTestJobType, limitTestProposals("proposed", jobsPerDispatch), &plugin_pb.ClusterContext{})
					ended <- struct{}{}
				}()
				require.Eventually(t, func() bool { return len(p.ListTrackedJobs(limitTestJobType, "", 0)) == want }, 10*time.Second, time.Millisecond)
				require.Eventually(t, func() bool { return jobs.running.Load() >= tc.limit }, 10*time.Second, time.Millisecond)
			}
			require.Never(t, func() bool { return jobs.running.Load() > tc.limit }, 100*time.Millisecond, 5*time.Millisecond)

			close(jobs.finish)
			for range want / jobsPerDispatch {
				select {
				case <-ended:
				case <-time.After(30 * time.Second):
					t.Fatal("a dispatch did not end")
				}
			}
			require.Equal(t, tc.limit, jobs.peak.Load())
			require.Eventually(t, func() bool {
				return len(p.ListTrackedJobs(limitTestJobType, string(StateSucceeded), 0)) == want
			}, 10*time.Second, time.Millisecond)
		})
	}
}
