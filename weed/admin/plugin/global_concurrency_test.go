package plugin

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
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
// It lists its running jobs in heartbeats and ignores cancel requests.
func (h *heldJobs) serveHeldJobs(p *Plugin, workerID string, detected int) {
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: workerID, Capabilities: []*plugin_pb.JobTypeCapability{{
		JobType: limitTestJobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 4,
	}}})
	session := &streamSession{workerID: workerID, outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 64), done: make(chan struct{})}
	p.putSession(session)
	var mu sync.Mutex
	listed := make(map[string]*plugin_pb.RunningWork)
	list := func(jobID string, work *plugin_pb.RunningWork) {
		mu.Lock()
		defer mu.Unlock()
		if listed[jobID] = work; work == nil {
			delete(listed, jobID)
		}
		p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_Heartbeat{
			Heartbeat: &plugin_pb.WorkerHeartbeat{WorkerId: workerID, RunningWork: slices.Collect(maps.Values(listed))},
		}})
	}
	run := func(requestID, jobID string) {
		list(jobID, &plugin_pb.RunningWork{WorkId: jobID, Kind: plugin_pb.WorkKind_WORK_KIND_EXECUTION, JobType: limitTestJobType})
		defer list(jobID, nil)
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

// The time that a dispatch waits for the limit must not count toward OrphanRehomeGrace, the
// time that it waits for the preferred worker of a job. Otherwise it cancels the job as soon
// as the limit has room.
func TestGlobalConcurrencyWaitDoesNotUseUpTheOrphanGrace(t *testing.T) {
	p, policy := newLimitTestPlugin(t, 1, 1)
	policy.LocalQueuePin, policy.OrphanRehomeGrace = 5, 200*time.Millisecond
	const jobType = "erasure_coding"
	registerECWorkers(t, p, map[string]string{"preferred": "10.0.0.1:9334", "free": "10.0.0.2:9334"})
	p.registry.UpdateHeartbeat("preferred", &plugin_pb.WorkerHeartbeat{
		WorkerId: "preferred", ExecutionSlotsUsed: 1, ExecutionSlotsTotal: 1,
		RunningWork: []*plugin_pb.RunningWork{{WorkId: "other", Kind: plugin_pb.WorkKind_WORK_KIND_EXECUTION, JobType: "vacuum"}},
	})
	_, release, err := p.reserveExecutorByID(jobType, policy, "free", "running")
	require.NoError(t, err)

	ended := make(chan time.Time, 1)
	go func() {
		p.dispatchScheduledProposals(context.Background(), jobType, []*plugin_pb.JobProposal{{
			ProposalId: "p", JobType: jobType, DedupeKey: "k", Parameters: replicaJob("j", "10.0.0.1:8080").Parameters,
		}}, &plugin_pb.ClusterContext{}, policy)
		ended <- time.Now()
	}()
	time.Sleep(2 * policy.OrphanRehomeGrace)
	require.Empty(t, ended, "the dispatch waits while the limit is reached")
	released := time.Now()
	release()
	select {
	case at := <-ended:
		require.GreaterOrEqual(t, at.Sub(released), policy.OrphanRehomeGrace)
	case <-time.After(10 * time.Second):
		t.Fatal("the dispatch did not end")
	}
}

// A canceled job that has not stopped yet counts toward the limit, so that the next job does
// not start on another worker.
func TestGlobalConcurrencyCountsACanceledJobUntilItStops(t *testing.T) {
	p, policy := newLimitTestPlugin(t, 1, 1)
	policy.ExecutionTimeout, policy.RetryLimit = 50*time.Millisecond, 0
	jobs := &heldJobs{finish: make(chan struct{})}
	jobs.serveHeldJobs(p, "worker-a", 0)
	jobs.serveHeldJobs(p, "worker-b", 0)

	ended := make(chan struct{})
	go func() {
		p.dispatchScheduledProposals(context.Background(), limitTestJobType, limitTestProposals("job", 2), &plugin_pb.ClusterContext{}, policy)
		close(ended)
	}()
	require.Eventually(t, func() bool { return len(p.ListTrackedJobs(limitTestJobType, string(StateCanceled), 0)) == 1 }, 10*time.Second, time.Millisecond)
	require.Never(t, func() bool { return jobs.peak.Load() > 1 }, 100*time.Millisecond, 5*time.Millisecond)

	close(jobs.finish)
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the dispatch did not go on after the canceled job stopped")
	}
	require.Len(t, p.ListTrackedJobs(limitTestJobType, string(StateSucceeded), 0), 1)
	require.EqualValues(t, 1, jobs.peak.Load())
}
