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
	// fail, if set, returns the error that ends a job at once; "" lets it run
	fail      func(job *plugin_pb.JobSpec, attempt int32) string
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
				failure := ""
				if w.fail != nil {
					failure = w.fail(execute.Job, execute.Attempt)
				}
				if failure == "" {
					w.started <- struct{}{}
				}
				go func() {
					if failure == "" {
						<-w.finish
					}
					w.plugin.handleWorkerMessage(w.session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
						JobCompleted: &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: execute.Job.JobId, JobType: jobType, Success: failure == "", ErrorMessage: failure},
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

// A scheduled run that starts while a manual run still has jobs in its queue leaves them
// to the manual run, so that each piece of work runs once. The manual run may not get to
// all of them, so the next detection comes soon, however long the interval is.
func TestScheduledRunDoesNotRepeatTheJobsOfAManualRun(t *testing.T) {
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
			manual := make(chan counts, 1)
			go func() { // what the Run button does
				report, runErr := p.RunDetectionWithReport(context.Background(), jobType, &plugin_pb.ClusterContext{}, 10)
				if runErr != nil {
					manual <- counts{errors: -1}
					return
				}
				proposals, _ := p.FilterProposalsWithActiveJobs(jobType, report.Proposals)
				success, errors, canceled := p.DispatchProposals(context.Background(), jobType, proposals, &plugin_pb.ClusterContext{})
				manual <- counts{success, errors, canceled}
			}()
			await(t, "the manual detection", worker.detected)
			await(t, "the first job of the manual run", worker.started)
			p.bringDetectionForward(jobType, 24*time.Hour)

			scheduled := make(chan struct{})
			go func() {
				defer close(scheduled)
				p.runJobTypeIteration(jobType, overlapPolicy)
			}()
			require.Eventually(t, func() bool {
				return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", tc.stage) != nil
			}, 10*time.Second, time.Millisecond, "the scheduled run did not leave the jobs to the manual run")
			close(worker.finish)

			require.Equal(t, counts{success: tc.jobs}, <-manual)
			await(t, "the scheduled run", scheduled)
			// a dispatch returns before the completion of its last job is recorded
			require.Eventually(t, func() bool {
				return len(p.ListTrackedJobs(jobType, StateSucceeded, 0)) == tc.jobs
			}, 10*time.Second, time.Millisecond, "not every job is shown as succeeded")
			worker.mu.Lock()
			defer worker.mu.Unlock()
			require.Equal(t, once, worker.runsByKey)
			require.Len(t, p.ListTrackedJobs(jobType, "", 0), tc.jobs)
			require.Empty(t, p.dispatchingJobs)
			require.LessOrEqual(t, untilNextDetection(p, jobType), capacityGiveUpRedetectDelay)
		})
	}
}

var overlapPolicy = schedulerPolicy{
	DetectionTimeout: 10 * time.Second, ExecutionTimeout: 10 * time.Second, JobTypeMaxRuntime: time.Minute, MaxResults: 10,
	ExecutionConcurrency: 1, PerWorkerConcurrency: 1, ExecutorReserveBackoff: time.Millisecond,
}

// Two runs whose detections end together both find the work free. The one that queues it
// first runs it, and the other runs only what is left.
func TestTwoRunsTakeTheSameWorkOnce(t *testing.T) {
	const jobType = "s3_lifecycle"
	start := func(t *testing.T) (*Plugin, *overlapWorker) {
		p, err := New(Options{})
		require.NoError(t, err)
		t.Cleanup(p.Shutdown)
		return p, newOverlapWorker(p, jobType)
	}
	work := func(keys ...string) (proposals []*plugin_pb.JobProposal) {
		for _, key := range keys {
			proposals = append(proposals, &plugin_pb.JobProposal{ProposalId: key, JobType: jobType, DedupeKey: key})
		}
		return proposals
	}
	dispatch := func(p *Plugin, proposals []*plugin_pb.JobProposal) <-chan int {
		succeeded := make(chan int, 1)
		go func() {
			success, _, _ := p.DispatchProposals(context.Background(), jobType, proposals, &plugin_pb.ClusterContext{})
			succeeded <- success
		}()
		return succeeded
	}

	t.Run("one after the other", func(t *testing.T) {
		p, worker := start(t)
		first, _ := p.FilterProposalsWithActiveJobs(jobType, work("a", "b", "c"))
		second, _ := p.FilterProposalsWithActiveJobs(jobType, work("a", "b", "c", "d"))
		require.Len(t, second, 4, "nothing is queued yet")
		firstDone := dispatch(p, first)
		await(t, "the first job", worker.started)
		secondDone := dispatch(p, second)
		require.Eventually(t, func() bool {
			return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", "deduped_active_jobs") != nil
		}, 10*time.Second, time.Millisecond, "the second run did not leave the work to the first one")
		close(worker.finish)
		require.Equal(t, 3, <-firstDone)
		require.Equal(t, 1, <-secondDone)
		worker.mu.Lock()
		require.Equal(t, map[string]int{"a": 1, "b": 1, "c": 1, "d": 1}, worker.runsByKey)
		worker.mu.Unlock()
		require.Eventually(t, func() bool {
			left, _ := p.FilterProposalsWithActiveJobs(jobType, work("a", "b", "c", "d"))
			return len(left) == 4
		}, 10*time.Second, time.Millisecond, "finished work can be proposed again")
	})

	t.Run("at the same moment", func(t *testing.T) {
		for round := 0; round < 100; round++ {
			p, worker := start(t)
			var runs [2]<-chan int
			for i := range runs {
				runs[i] = dispatch(p, work("a", "b", "c", "d", "e"))
			}
			await(t, "the first job", worker.started)
			require.Eventually(t, func() bool {
				return findActivity(p.ListActivities(jobType, 0), "admin_scheduler", "deduped_active_jobs") != nil
			}, 10*time.Second, time.Millisecond)
			close(worker.finish)
			require.Equal(t, 5, <-runs[0]+<-runs[1])
			worker.mu.Lock()
			require.Equal(t, map[string]int{"a": 1, "b": 1, "c": 1, "d": 1, "e": 1}, worker.runsByKey)
			worker.mu.Unlock()
		}
	})

	// ec_balance moves several shards of one volume in one run
	t.Run("jobs of one run can share a key", func(t *testing.T) {
		p, worker := start(t)
		close(worker.finish)
		require.Equal(t, 2, <-dispatch(p, work("a", "a")))
	})
}

func untilNextDetection(p *Plugin, jobType string) time.Duration {
	p.schedulerMu.Lock()
	defer p.schedulerMu.Unlock()
	return time.Until(p.nextDetectionAt[jobType])
}

// Waiting jobs that nothing will run are still cleared, so that their work is proposed
// again, and the schedule stays as it is.
func TestScheduledRunClearsWaitingJobsNothingWillRun(t *testing.T) {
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

// runTwoJobs dispatches two jobs, both at once if the workers have room, as a manual run does.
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

// A run can hold a job whose record says "failed": one it will retry, one that a full worker
// refused, or one that expired while it waited. Its work is not proposed again meanwhile.
func TestWorkIsNotProposedAgainWhileARunHoldsItsJob(t *testing.T) {
	const jobType = "vacuum"
	proposals := []*plugin_pb.JobProposal{
		{ProposalId: "0", JobType: jobType, DedupeKey: "work-0"}, {ProposalId: "1", JobType: jobType, DedupeKey: "work-1"},
	}
	for _, tc := range []struct {
		name string
		jobs int
		fail func(full *atomic.Bool) func(*plugin_pb.JobSpec, int32) string
	}{
		{"to be retried", 1, func(*atomic.Bool) func(*plugin_pb.JobSpec, int32) string {
			return func(_ *plugin_pb.JobSpec, attempt int32) string {
				if attempt == 1 {
					return "volume server not reachable"
				}
				return ""
			}
		}},
		{"refused by a full worker", 1, func(full *atomic.Bool) func(*plugin_pb.JobSpec, int32) string {
			return func(*plugin_pb.JobSpec, int32) string {
				if full.Load() {
					return errExecutorAtCapacity.Error()
				}
				return ""
			}
		}},
		{"expired while it waited", 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Options{})
			require.NoError(t, err)
			defer p.Shutdown()
			require.NoError(t, p.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{JobType: jobType, AdminRuntime: &plugin_pb.AdminRuntimeConfig{
				Enabled: true, DetectionIntervalMinutes: 60, MaxJobsPerDetection: 10, GlobalExecutionConcurrency: 1, PerWorkerExecutionConcurrency: 1,
				RetryLimit: 1, RetryBackoffSeconds: 1,
			}}))
			var full atomic.Bool
			full.Store(true)
			worker := newOverlapWorker(p, jobType)
			if tc.fail != nil {
				worker.fail = tc.fail(&full)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.DispatchProposals(context.Background(), jobType, proposals[:tc.jobs], &plugin_pb.ClusterContext{})
			}()
			if tc.fail == nil {
				await(t, "the first job", worker.started)
				waiting := p.ListTrackedJobs(jobType, "job_state_pending", 0)
				require.Len(t, waiting, 1)
				_, expired, err := p.ExpireJob(waiting[0].JobID, "")
				require.NoError(t, err)
				require.True(t, expired)
			}
			require.Eventually(t, func() bool {
				return len(p.ListTrackedJobs(jobType, StateFailed, 0)) == 1
			}, 10*time.Second, time.Millisecond)

			left, skipped := p.filterProposalsWithActiveJobs(jobType, proposals[:tc.jobs])
			require.Empty(t, left)
			require.Equal(t, tc.jobs, skipped)
			// the run may not get to it, so the next detection comes soon
			p.bringDetectionForward(jobType, 24*time.Hour)
			require.Zero(t, p.clearWaitingJobQueue(jobType))
			require.LessOrEqual(t, untilNextDetection(p, jobType), capacityGiveUpRedetectDelay)

			full.Store(false)
			close(worker.finish)
			await(t, "the run", done)
			require.Eventually(t, func() bool {
				return len(p.ListTrackedJobs(jobType, StateSucceeded, 0)) == tc.jobs
			}, 10*time.Second, time.Millisecond)
			left, _ = p.filterProposalsWithActiveJobs(jobType, proposals[:tc.jobs])
			require.Len(t, left, tc.jobs)
		})
	}
}

// The work of a job that a run gave up is proposed again, also while the run still waits for
// another job.
func TestWorkOfAGivenUpJobIsProposedAgain(t *testing.T) {
	const jobType = "vacuum"
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	worker := newOverlapWorker(p, jobType)
	proposals := []*plugin_pb.JobProposal{
		{ProposalId: "0", JobType: jobType, DedupeKey: "work-0"}, {ProposalId: "1", JobType: jobType, DedupeKey: "work-1"},
	}
	policy := overlapPolicy
	policy.ExecutionConcurrency = 2
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.dispatchScheduledProposals(context.Background(), jobType, proposals, &plugin_pb.ClusterContext{}, policy)
	}()
	await(t, "a job", worker.started)
	p.registry.Remove("worker-a")
	var givenUp []TrackedJob
	require.Eventually(t, func() bool {
		givenUp = p.ListTrackedJobs(jobType, StateCanceled, 0)
		return len(givenUp) == 1
	}, 10*time.Second, time.Millisecond)

	left, _ := p.filterProposalsWithActiveJobs(jobType, proposals)
	require.Len(t, left, 1)
	require.Equal(t, givenUp[0].DedupeKey, left[0].DedupeKey)
	close(worker.finish)
	await(t, "the run", done)
}

// The job table drops old finished jobs when it is full, but not the "failed" record of a job
// that a run still holds: without it the work would be proposed again.
func TestFullJobTableKeepsTheJobsARunHolds(t *testing.T) {
	const jobType = "vacuum"
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	run, endRun := context.WithCancel(context.Background())
	defer endRun()
	p.reserveJobs(run, jobType, []*plugin_pb.JobSpec{{JobId: "held", JobType: jobType}})
	addJob := func(id, state string) {
		p.jobs[id] = &TrackedJob{JobID: id, JobType: jobType, DedupeKey: "work-" + id, State: state}
	}
	prune := func() {
		p.jobsMu.Lock()
		defer p.jobsMu.Unlock()
		p.pruneTrackedJobsLocked()
	}
	p.jobsMu.Lock()
	addJob("held", StateFailed)
	addJob("ended", StateFailed)
	for i := 0; i < maxTrackedJobsTotal; i++ {
		addJob(fmt.Sprintf("waiting-%d", i), "job_state_pending")
	}
	p.jobsMu.Unlock()
	proposals := []*plugin_pb.JobProposal{{ProposalId: "0", JobType: jobType, DedupeKey: "work-held"}}

	prune()
	failed := p.ListTrackedJobs(jobType, StateFailed, 0)
	require.Len(t, failed, 1)
	require.Equal(t, "held", failed[0].JobID)
	left, _ := p.filterProposalsWithActiveJobs(jobType, proposals)
	require.Empty(t, left)

	endRun()
	prune()
	require.Empty(t, p.ListTrackedJobs(jobType, StateFailed, 0))
	left, _ = p.filterProposalsWithActiveJobs(jobType, proposals)
	require.Len(t, left, 1)
}
