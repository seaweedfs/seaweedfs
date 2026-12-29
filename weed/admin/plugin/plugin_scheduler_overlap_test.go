package plugin

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

// overlapWorker detects the same work every time and runs one job at a time, each until
// finish is closed.
type overlapWorker struct {
	plugin    *Plugin
	session   *streamSession
	keys      []string
	detected  chan struct{}
	started   chan struct{}
	finish    chan struct{}
	mu        sync.Mutex
	runsByKey map[string]int
}

func newOverlapWorker(p *Plugin, jobType string, keys ...string) *overlapWorker {
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{
		WorkerId: "worker-a",
		Capabilities: []*plugin_pb.JobTypeCapability{{
			JobType: jobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 1,
		}},
	})
	w := &overlapWorker{
		plugin:    p,
		session:   &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 16), done: make(chan struct{})},
		keys:      keys,
		detected:  make(chan struct{}, 16),
		started:   make(chan struct{}, 16),
		finish:    make(chan struct{}),
		runsByKey: make(map[string]int),
	}
	p.putSession(w.session)
	go w.serve(jobType)
	return w
}

func (w *overlapWorker) serve(jobType string) {
	for {
		select {
		case <-w.plugin.shutdownCh:
			return
		case request := <-w.session.outgoing:
			if request.GetRunDetectionRequest() != nil {
				proposals := make([]*plugin_pb.JobProposal, 0, len(w.keys))
				for _, key := range w.keys {
					proposals = append(proposals, &plugin_pb.JobProposal{ProposalId: key, JobType: jobType, DedupeKey: key})
				}
				w.plugin.handleWorkerMessage(w.session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionProposals{
					DetectionProposals: &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: jobType, Proposals: proposals},
				}})
				w.plugin.handleWorkerMessage(w.session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{
					DetectionComplete: &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: jobType, Success: true, TotalProposals: int32(len(proposals))},
				}})
				w.detected <- struct{}{}
			} else if execute := request.GetExecuteJobRequest(); execute != nil {
				w.mu.Lock()
				w.runsByKey[execute.Job.DedupeKey]++
				w.mu.Unlock()
				w.started <- struct{}{}
				go func() {
					<-w.finish
					w.plugin.handleWorkerMessage(w.session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
						JobCompleted: &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: execute.Job.JobId, JobType: jobType, Success: true},
					}})
				}()
			}
		}
	}
}

func await(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// While one dispatch still has jobs in its queue, runJobTypeIteration must not cancel them
// and propose their work again. The dispatch may end before it gets to all of them, so the
// next detection comes soon, however long the interval is.
func TestJobsInAQueueAreNotRepeated(t *testing.T) {
	const jobType = "s3_lifecycle"
	for _, tc := range []struct {
		name  string
		jobs  int
		stage string
	}{
		{"few jobs waiting", 3, "deduped_active_jobs"},
		{"a backlog waiting", 10, "skipped_waiting_backlog"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Options{})
			require.NoError(t, err)
			defer p.Shutdown()
			p.clusterContextProvider = func(context.Context) (*plugin_pb.ClusterContext, error) {
				return &plugin_pb.ClusterContext{}, nil
			}
			once := make(map[string]int)
			var keys []string
			for i := 0; i < tc.jobs; i++ {
				keys = append(keys, fmt.Sprintf("work-%d", i))
				once[keys[i]] = 1
			}
			worker := newOverlapWorker(p, jobType, keys...)

			type counts struct{ success, errors, canceled int }
			first := make(chan counts, 1)
			go func() { // what the Run button does
				report, runErr := p.RunDetectionWithReport(context.Background(), jobType, &plugin_pb.ClusterContext{}, 10)
				if runErr != nil {
					first <- counts{errors: -1}
					return
				}
				proposals, _ := p.FilterProposalsWithActiveJobs(jobType, report.Proposals)
				success, errors, canceled := p.DispatchProposals(context.Background(), jobType, proposals, &plugin_pb.ClusterContext{})
				first <- counts{success, errors, canceled}
			}()
			await(t, "the first detection", worker.detected)
			await(t, "the first job", worker.started)
			p.bringDetectionForward(jobType, 24*time.Hour)

			iteration := make(chan struct{})
			go func() {
				defer close(iteration)
				p.runJobTypeIteration(jobType, overlapPolicy)
			}()
			require.Eventually(t, func() bool {
				return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", tc.stage) != nil
			}, 10*time.Second, time.Millisecond, "the iteration did not leave the jobs in the queue")
			close(worker.finish)

			require.Equal(t, counts{success: tc.jobs}, <-first)
			await(t, "the iteration", iteration)
			// a dispatch returns before the completion of its last job is recorded
			require.Eventually(t, func() bool {
				return len(p.ListTrackedJobs(jobType, StateSucceeded, 0)) == tc.jobs
			}, 10*time.Second, time.Millisecond, "not every job is shown as succeeded")
			worker.mu.Lock()
			defer worker.mu.Unlock()
			require.Equal(t, once, worker.runsByKey)
			require.Len(t, p.ListTrackedJobs(jobType, "", 0), tc.jobs)
			require.LessOrEqual(t, untilNextDetection(p, jobType), capacityGiveUpRedetectDelay)
		})
	}
}

var overlapPolicy = schedulerPolicy{
	DetectionTimeout: 10 * time.Second, ExecutionTimeout: 10 * time.Second, JobTypeMaxRuntime: time.Minute, MaxResults: 10,
	ExecutionConcurrency: 1, PerWorkerConcurrency: 1, ExecutorReserveBackoff: time.Millisecond,
}

func untilNextDetection(p *Plugin, jobType string) time.Duration {
	p.schedulerMu.Lock()
	defer p.schedulerMu.Unlock()
	return time.Until(p.nextDetectionAt[jobType])
}

// Waiting jobs that nothing will run any more are canceled, also while their dispatch still
// waits for another job, so that their work can be proposed again.
func TestWaitingJobsThatNothingWillRunAreCanceled(t *testing.T) {
	const jobType = "vacuum"
	for _, tc := range []struct {
		name string
		// leave leaves a job for "work-1" waiting, and returns what ends its dispatch
		leave func(t *testing.T, p *Plugin, worker *overlapWorker) func()
	}{
		{"left by an earlier admin", func(t *testing.T, p *Plugin, worker *overlapWorker) func() {
			p.jobsMu.Lock()
			p.jobs["left-over"] = &TrackedJob{JobID: "left-over", JobType: jobType, DedupeKey: "work-1", State: "job_state_pending"}
			p.jobsMu.Unlock()
			return func() {}
		}},
		{"run window over, a started job still runs", func(t *testing.T, p *Plugin, worker *overlapWorker) func() {
			ctx, endWindow := context.WithCancel(context.Background())
			done := runTwoJobs(t, p, ctx, jobType)
			await(t, "the first job", worker.started)
			endWindow()
			return func() { <-done }
		}},
		{"failed before it started, another job still runs", func(t *testing.T, p *Plugin, worker *overlapWorker) func() {
			// a second worker takes work-1, but its stream is gone
			p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "worker-b", Capabilities: []*plugin_pb.JobTypeCapability{{
				JobType: jobType, CanExecute: true, MaxExecutionConcurrency: 1,
			}}})
			done := runTwoJobs(t, p, context.Background(), jobType)
			await(t, "the first job", worker.started)
			require.Eventually(t, func() bool {
				return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", "failed") != nil
			}, 10*time.Second, time.Millisecond)
			return func() { <-done }
		}},
		{"admin lock refused, another job still runs", func(t *testing.T, p *Plugin, worker *overlapWorker) func() {
			p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "worker-a", Capabilities: []*plugin_pb.JobTypeCapability{{
				JobType: jobType, CanExecute: true, MaxExecutionConcurrency: 2,
			}}})
			p.lockManager = &grantOnce{}
			done := runTwoJobs(t, p, context.Background(), jobType)
			await(t, "the first job", worker.started)
			require.Eventually(t, func() bool {
				return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", "failed") != nil
			}, 10*time.Second, time.Millisecond)
			return func() { <-done }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Options{})
			require.NoError(t, err)
			defer p.Shutdown()
			worker := newOverlapWorker(p, jobType)
			endDispatch := tc.leave(t, p, worker)
			p.bringDetectionForward(jobType, 24*time.Hour)

			waiting := p.ListTrackedJobs(jobType, "job_state_pending", 0)
			require.Len(t, waiting, 1)
			require.Equal(t, 1, p.clearWaitingJobQueue(jobType))
			job, ok := p.GetTrackedJob(waiting[0].JobID)
			require.True(t, ok)
			require.Equal(t, StateCanceled, job.State)
			require.Greater(t, untilNextDetection(p, jobType), capacityGiveUpRedetectDelay)

			close(worker.finish)
			endDispatch()
			require.Empty(t, p.dispatchingJobs)
		})
	}
}

// grantOnce is a lock manager that grants the admin lock to its first caller only.
type grantOnce struct{ granted atomic.Bool }

func (l *grantOnce) Acquire(string) (func(), error) {
	if !l.granted.CompareAndSwap(false, true) {
		return nil, errors.New("lock refused")
	}
	return func() {}, nil
}

// runTwoJobs dispatches two jobs, both at once if the workers have room.
func runTwoJobs(t *testing.T, p *Plugin, ctx context.Context, jobType string) <-chan struct{} {
	require.NoError(t, p.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{JobType: jobType, AdminRuntime: &plugin_pb.AdminRuntimeConfig{
		Enabled: true, DetectionIntervalMinutes: 60, MaxJobsPerDetection: 10, GlobalExecutionConcurrency: 2, PerWorkerExecutionConcurrency: 2,
	}}))
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.DispatchProposals(ctx, jobType, []*plugin_pb.JobProposal{
			{ProposalId: "0", JobType: jobType, DedupeKey: "work-0"}, {ProposalId: "1", JobType: jobType, DedupeKey: "work-1"},
		}, &plugin_pb.ClusterContext{})
	}()
	return done
}

// A job that a full worker sent back, or that failed and is retried, says "failed" while
// its dispatch still runs it, so its work must not be proposed again until that ends.
func TestJobsThatRunAgainAreNotRepeated(t *testing.T) {
	const jobType = "vacuum"
	for _, tc := range []struct{ name, message string }{
		{"sent back by a full worker", "executor is at capacity"},
		{"failed and is retried", "disk error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Options{})
			require.NoError(t, err)
			defer p.Shutdown()
			p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "worker-a", Capabilities: []*plugin_pb.JobTypeCapability{{
				JobType: jobType, CanExecute: true, MaxExecutionConcurrency: 1,
			}}})
			session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 1), done: make(chan struct{})}
			p.putSession(session)

			proposals := []*plugin_pb.JobProposal{{ProposalId: "work", JobType: jobType, DedupeKey: "work"}}
			policy := overlapPolicy
			policy.RetryLimit, policy.RetryBackoff, policy.ExecutorReserveBackoff = 1, time.Hour, time.Hour
			ctx, endWindow := context.WithCancel(context.Background())
			defer endWindow()
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.dispatchScheduledProposals(ctx, jobType, proposals, &plugin_pb.ClusterContext{}, policy)
			}()

			var request *plugin_pb.AdminToWorkerMessage
			select {
			case request = <-session.outgoing:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for the job")
			}
			p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
				JobCompleted: &plugin_pb.JobCompleted{
					RequestId: request.RequestId, JobId: request.GetExecuteJobRequest().Job.JobId, JobType: jobType, ErrorMessage: tc.message,
				},
			}})
			require.Len(t, p.ListTrackedJobs(jobType, StateFailed, 0), 1)

			p.bringDetectionForward(jobType, 24*time.Hour)
			require.Zero(t, p.clearWaitingJobQueue(jobType))
			require.LessOrEqual(t, untilNextDetection(p, jobType), capacityGiveUpRedetectDelay)
			left, _ := p.FilterProposalsWithActiveJobs(jobType, proposals)
			require.Empty(t, left, "the work was proposed again")

			endWindow()
			await(t, "the dispatch", done)
			left, _ = p.FilterProposalsWithActiveJobs(jobType, proposals)
			require.Len(t, left, 1)
		})
	}
}

// A dispatch that gives up a queued job will not run it, so its work can be proposed again
// while another job of the dispatch still runs.
func TestWorkOfAGivenUpJobIsProposedAgain(t *testing.T) {
	const jobType = "erasure_coding"
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	registerECWorkers(t, p, map[string]string{"worker-a": "10.0.0.1:9334", "worker-b": "10.0.0.2:9334"})
	p.registry.UpdateHeartbeat("worker-a", &plugin_pb.WorkerHeartbeat{WorkerId: "worker-a", ExecutionSlotsTotal: 2})
	p.registry.UpdateHeartbeat("worker-b", &plugin_pb.WorkerHeartbeat{
		WorkerId: "worker-b", ExecutionSlotsUsed: 1, ExecutionSlotsTotal: 1,
		RunningWork: []*plugin_pb.RunningWork{{WorkId: "vac-1", Kind: plugin_pb.WorkKind_WORK_KIND_EXECUTION, JobType: "vacuum"}},
	})
	session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 4), done: make(chan struct{})}
	p.putSession(session)

	proposals := []*plugin_pb.JobProposal{
		{ProposalId: "runs", JobType: jobType, DedupeKey: "runs", Parameters: replicaJob("runs", "10.0.0.1:8080").Parameters},
		{ProposalId: "given-up", JobType: jobType, DedupeKey: "given-up", Parameters: replicaJob("given-up", "10.0.0.2:8080").Parameters},
	}
	policy := overlapPolicy
	policy.ExecutionConcurrency, policy.PerWorkerConcurrency = 2, 2
	policy.LocalQueuePin, policy.OrphanRehomeGrace, policy.ExecutionTimeout = 5, 20*time.Millisecond, time.Hour
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.dispatchScheduledProposals(context.Background(), jobType, proposals, &plugin_pb.ClusterContext{}, policy)
	}()
	require.Eventually(t, func() bool {
		return len(p.ListTrackedJobs(jobType, StateCanceled, 0)) == 1
	}, 10*time.Second, time.Millisecond, "the job was not given up")

	left, _ := p.FilterProposalsWithActiveJobs(jobType, proposals)
	require.Len(t, left, 1)
	require.Equal(t, "given-up", left[0].DedupeKey)

	request := <-session.outgoing
	p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
		JobCompleted: &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: request.GetExecuteJobRequest().Job.JobId, JobType: jobType, Success: true},
	}})
	await(t, "the dispatch", done)
}

// The record of a job that is retried keeps its work from being proposed again, so it is
// not pruned, however many newer jobs there are.
func TestJobsThatRunAgainAreNotPruned(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	p.setDispatching("retried", context.Background())

	p.jobsMu.Lock()
	defer p.jobsMu.Unlock()
	for i := 0; i < maxTrackedJobsTotal; i++ {
		id := fmt.Sprintf("waiting-%d", i)
		p.jobs[id] = &TrackedJob{JobID: id, State: "job_state_pending"}
	}
	p.jobs["retried"] = &TrackedJob{JobID: "retried", State: StateFailed}
	p.jobs["finished"] = &TrackedJob{JobID: "finished", State: StateFailed, UpdatedAt: timeToPtr(time.Now())}
	p.pruneTrackedJobsLocked()
	require.NotNil(t, p.jobs["retried"])
	require.Nil(t, p.jobs["finished"])
}
