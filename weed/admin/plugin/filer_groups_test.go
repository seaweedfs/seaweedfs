package plugin

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

func contextOfFilerGroups(names ...string) *plugin_pb.ClusterContext {
	clusterContext := &plugin_pb.ClusterContext{MasterGrpcAddresses: []string{"m:9333"}, FilerAddresses: []string{names[0] + "-filer"}, FilerGroup: names[0]}
	for _, name := range names {
		clusterContext.FilerGroups = append(clusterContext.FilerGroups, &plugin_pb.FilerGroupNodes{
			FilerGroup: name, FilerAddresses: []string{name + "-filer"}, S3GrpcAddresses: []string{name + "-s3"},
		})
	}
	return clusterContext
}

// answerDetections answers the requests of a worker until the test ends and
// tells which filer groups were asked for.
func answerDetections(t *testing.T, p *Plugin, session *streamSession, answer func(*plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal)) <-chan string {
	asked := make(chan string, 100)
	go func() {
		for {
			select {
			case <-t.Context().Done():
				return
			case message := <-session.outgoing:
				request := message.GetRunDetectionRequest()
				if request == nil {
					continue
				}
				asked <- request.ClusterContext.FilerGroup
				complete, proposals := answer(request)
				if len(proposals) > 0 {
					p.handleDetectionProposals(session.workerID, &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: request.JobType, Proposals: proposals})
				}
				complete.RequestId, complete.JobType = request.RequestId, request.JobType
				p.handleDetectionComplete(session.workerID, complete)
			}
		}
	}()
	return asked
}

func TestDetectionAsksForEveryFilerGroup(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	session := newDetectorSession(p, "worker-a", "iceberg_maintenance")
	answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
		group := request.ClusterContext.FilerGroup
		if group == "g2" {
			return &plugin_pb.DetectionComplete{ErrorMessage: "filer is down"}, nil
		}
		if len(request.ClusterContext.FilerGroups) != 0 || request.ClusterContext.FilerAddresses[0] != group+"-filer" || request.ClusterContext.S3GrpcAddresses[0] != group+"-s3" {
			return &plugin_pb.DetectionComplete{ErrorMessage: fmt.Sprintf("context of another group: %v", request.ClusterContext)}, nil
		}
		return &plugin_pb.DetectionComplete{Success: true, TotalProposals: 1}, []*plugin_pb.JobProposal{{ProposalId: "p", DedupeKey: "bucket/table", JobType: request.JobType}}
	})

	report, err := p.RunDetectionWithReport(t.Context(), "iceberg_maintenance", contextOfFilerGroups("", "g1", "g2", "g3"), 10)
	require.NoError(t, err, "one group that fails must not hide the others")
	require.Contains(t, report.Complete.ErrorMessage, `filer group "g2"`)
	require.EqualValues(t, 3, report.Complete.TotalProposals)

	keys := map[string]string{}
	for _, proposal := range report.Proposals {
		keys[proposal.DedupeKey] = proposal.Labels[FilerGroupLabel]
	}
	require.Equal(t, map[string]string{"bucket/table": "", "g1|bucket/table": "g1", "g3|bucket/table": "g3"}, keys)
	require.Len(t, p.filterScheduledProposals(report.Proposals), 3, "tables of the same name in other groups are other tables")
}

func TestDetectionOfVolumesAsksOnce(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	session := newDetectorSession(p, "worker-a", "vacuum")
	asked := answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
		return &plugin_pb.DetectionComplete{Success: len(request.ClusterContext.FilerGroups) == 3}, nil
	})
	_, err = p.RunDetectionWithReport(t.Context(), "vacuum", contextOfFilerGroups("", "g1", "g2"), 10)
	require.NoError(t, err)
	require.Len(t, asked, 1)
}

// Groups that a detection had not enough time for come first in the next one.
func TestDetectionResumesWithTheGroupItMissed(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	session := newDetectorSession(p, "worker-a", "s3_lifecycle")
	ctx, cancel := context.WithCancel(t.Context())
	gaveUp := make(chan struct{})
	asked := answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
		if request.ClusterContext.FilerGroup == "g2" {
			cancel()
			<-gaveUp
		}
		return &plugin_pb.DetectionComplete{Success: true}, nil
	})
	groups := contextOfFilerGroups("g1", "g2", "g3", "g4")
	report, err := p.RunDetectionWithReport(ctx, "s3_lifecycle", groups, 10)
	close(gaveUp)
	require.NoError(t, err)
	require.Contains(t, report.Complete.ErrorMessage, "not scanned")
	require.Equal(t, "g1", <-asked)
	require.Equal(t, "g2", <-asked)

	_, err = p.RunDetectionWithReport(t.Context(), "s3_lifecycle", groups, 10)
	require.NoError(t, err)
	require.Equal(t, "g2", <-asked)
	require.Equal(t, "g3", <-asked)
	require.Equal(t, "g4", <-asked)
	require.Equal(t, "g1", <-asked)
}

func TestDetectionInterruptedInOneFilerGroup(t *testing.T) {
	for _, tc := range []struct{ interrupted, next string }{
		{"g1", "g2"}, // it had all the time there is
		{"g3", "g3"}, // the last one
	} {
		p, err := New(Options{})
		require.NoError(t, err)
		defer p.Shutdown()
		session := newDetectorSession(p, "worker-a", "s3_lifecycle")
		ctx, cancel := context.WithCancel(t.Context())
		gaveUp := make(chan struct{})
		answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
			if request.ClusterContext.FilerGroup == tc.interrupted {
				cancel()
				<-gaveUp
			}
			return &plugin_pb.DetectionComplete{Success: true}, nil
		})
		groups := contextOfFilerGroups("g1", "g2", "g3")
		_, _ = p.RunDetectionWithReport(ctx, "s3_lifecycle", groups, 10)
		close(gaveUp)
		require.Equal(t, tc.next, p.filerGroupsInTurn("s3_lifecycle", groups)[0], "after an interrupted %s", tc.interrupted)
		require.Empty(t, p.getDetectorLease("s3_lifecycle"), "the detector may still be busy with %s", tc.interrupted)
	}
}

func TestSkippedOnlyIfEveryFilerGroupIs(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	session := newDetectorSession(p, "worker-a", "filer_ttl")
	reasons := map[string]string{"g1": "too soon", "g2": "too soon"}
	answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
		return &plugin_pb.DetectionComplete{Success: true, SkippedReason: reasons[request.ClusterContext.FilerGroup]}, nil
	})
	report, err := p.RunDetectionWithReport(t.Context(), "filer_ttl", contextOfFilerGroups("g1", "g2"), 10)
	require.NoError(t, err)
	require.Equal(t, "too soon", report.Complete.SkippedReason)
	report, err = p.RunDetectionWithReport(t.Context(), "filer_ttl", contextOfFilerGroups("g1", "g2", "g3"), 10)
	require.NoError(t, err)
	require.Empty(t, report.Complete.SkippedReason)
}

func TestJobGetsTheContextOfItsFilerGroup(t *testing.T) {
	all := contextOfFilerGroups("", "g1")
	narrowed, err := clusterContextForJob(all, &plugin_pb.JobSpec{JobType: "s3_lifecycle", Labels: map[string]string{FilerGroupLabel: "g1"}})
	require.NoError(t, err)
	require.Equal(t, "g1", narrowed.FilerGroup)
	require.Equal(t, []string{"g1-filer"}, narrowed.FilerAddresses)
	require.Equal(t, all.MasterGrpcAddresses, narrowed.MasterGrpcAddresses)

	narrowed, err = clusterContextForJob(all, &plugin_pb.JobSpec{JobType: "s3_lifecycle"})
	require.NoError(t, err)
	require.Equal(t, []string{"-filer"}, narrowed.FilerAddresses)

	_, err = clusterContextForJob(all, &plugin_pb.JobSpec{JobType: "s3_lifecycle", Labels: map[string]string{FilerGroupLabel: "gone"}})
	require.Error(t, err, "a job must not run in another group than its own")

	same, err := clusterContextForJob(all, &plugin_pb.JobSpec{JobType: "admin_script"})
	require.NoError(t, err)
	require.Same(t, all, same)
}

// The cluster rate is divided by the jobs that run at once.
func TestRateIsSharedByTheJobsOfFilerGroups(t *testing.T) {
	r := pluginWithExecutors(t, s3LifecycleJobType, 4)
	runtime := &plugin_pb.AdminRuntimeConfig{MaxJobsPerDetection: 1}
	require.Equal(t, 1, r.concurrentJobs(s3LifecycleJobType, runtime, 1))
	require.Equal(t, 3, r.concurrentJobs(s3LifecycleJobType, runtime, 3))
	require.Equal(t, 4, r.concurrentJobs(s3LifecycleJobType, runtime, 300))
	runtime.GlobalExecutionConcurrency = 2
	require.Equal(t, 2, r.concurrentJobs(s3LifecycleJobType, runtime, 300), "a configured limit stands")

	config := adminConfig(s3LifecycleClusterDeletesPerSecondKey, 100)
	out := r.decorateClusterContextForJob(&plugin_pb.ClusterContext{}, s3LifecycleJobType, config, 10, 2)
	require.Equal(t, "12.5", out.Metadata[s3LifecycleMetadataDeletesPerSecond], "4 workers run 2 jobs each")
}

func TestObservationsOfFilerGroupsStayApart(t *testing.T) {
	store := NewObservationStore()
	id := []string{"bucket", "ns", "table"}
	for _, group := range []string{"g1", "g2"} {
		store.Record("worker-"+group, &plugin_pb.WorkerObservations{FilerGroup: group, Observations: []*plugin_pb.ObjectObservation{{ObjectId: id, Format: "LANCE"}}})
	}
	for _, group := range []string{"g1", "g2"} {
		observed, found := store.GetFormat(group, id, "LANCE")
		require.True(t, found)
		require.Equal(t, "worker-"+group, observed.WorkerID)
	}
	_, found := store.Get("", id)
	require.False(t, found)
}

func TestScheduledRunDispatchesToEveryFilerGroup(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	p.clusterContextProvider = func(context.Context) (*plugin_pb.ClusterContext, error) {
		return contextOfFilerGroups("g1", "g2"), nil
	}
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "worker-a", Capabilities: []*plugin_pb.JobTypeCapability{
		{JobType: "s3_lifecycle", CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 1},
	}})
	session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 8), done: make(chan struct{})}
	p.putSession(session)

	ran := make(chan string, 10)
	go func() {
		for {
			select {
			case <-t.Context().Done():
				return
			case message := <-session.outgoing:
				if request := message.GetRunDetectionRequest(); request != nil {
					p.handleDetectionProposals("worker-a", &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: request.JobType, Proposals: []*plugin_pb.JobProposal{{ProposalId: "daily", DedupeKey: "daily", JobType: request.JobType}}})
					p.handleDetectionComplete("worker-a", &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: request.JobType, Success: true, TotalProposals: 1})
				}
				if request := message.GetExecuteJobRequest(); request != nil {
					ran <- request.ClusterContext.FilerGroup + " " + request.ClusterContext.FilerAddresses[0]
					p.handleJobCompleted(&plugin_pb.JobCompleted{JobId: request.Job.JobId, JobType: request.Job.JobType, RequestId: request.RequestId, Success: true}, nil)
				}
			}
		}
	}()
	p.runJobTypeIteration("s3_lifecycle", schedulerPolicy{
		DetectionTimeout: time.Minute, JobTypeMaxRuntime: time.Hour, ExecutionTimeout: time.Minute, MaxResults: 1,
		ExecutionConcurrency: 1, PerWorkerConcurrency: 1, PerFilerGroupConcurrency: true, ExecutorReserveBackoff: time.Millisecond,
	})
	require.ElementsMatch(t, []string{"g1 g1-filer", "g2 g2-filer"}, []string{<-ran, <-ran})
}

func TestOneFilerGroupDoesNotStandInForAnother(t *testing.T) {
	job := func(filerGroup string) *plugin_pb.JobSpec {
		return &plugin_pb.JobSpec{JobType: "iceberg_maintenance", Labels: map[string]string{FilerGroupLabel: filerGroup}}
	}
	onlyDefault := &plugin_pb.ClusterContext{FilerAddresses: []string{"filer"}}
	_, err := clusterContextForJob(onlyDefault, job("g1"))
	require.ErrorContains(t, err, `filer group "g1" has no filer`)
	_, err = clusterContextForJob(onlyDefault, job(""))
	require.NoError(t, err)

	// an admin server for one group does not label its jobs
	onlyG1 := &plugin_pb.ClusterContext{FilerAddresses: []string{"g1-filer"}, FilerGroup: "g1"}
	for _, filerGroup := range []string{"", "g1"} {
		_, err = clusterContextForJob(onlyG1, job(filerGroup))
		require.NoError(t, err)
	}
}

// A detector that is stuck in one group does not hold up the next one.
func TestUnlabelledJobGoesToTheGroupThatWasAskedFor(t *testing.T) {
	asked := &plugin_pb.ClusterContext{FilerGroup: "g1", FilerGroups: []*plugin_pb.FilerGroupNodes{{FilerGroup: "g1", FilerAddresses: []string{"f1"}}}}
	narrowed, err := clusterContextForJob(asked, &plugin_pb.JobSpec{JobType: "s3_lifecycle"})
	require.NoError(t, err)
	require.Equal(t, "g1", narrowed.FilerGroup)
	require.Equal(t, []string{"f1"}, narrowed.FilerAddresses)
	_, err = clusterContextForJob(asked, &plugin_pb.JobSpec{JobType: "s3_lifecycle", Labels: map[string]string{FilerGroupLabel: "g2"}})
	require.Error(t, err)
}

func TestDetectionTimeoutFreesTheDetector(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	require.NoError(t, p.store.SaveDescriptor("s3_lifecycle", &plugin_pb.JobTypeDescriptor{
		JobType:              "s3_lifecycle",
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{Enabled: true, DetectionTimeoutSeconds: 1},
	}))
	session := newDetectorSession(p, "worker-a", "s3_lifecycle")
	stuck := make(chan struct{})
	defer close(stuck)
	answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
		<-stuck
		return &plugin_pb.DetectionComplete{Success: true}, nil
	})
	start := time.Now()
	_, err = p.RunDetectionWithReport(t.Context(), "s3_lifecycle", contextOfFilerGroups("g1"), 10)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second, "the timeout of the descriptor applies")
	p.detectorLeaseMu.Lock()
	defer p.detectorLeaseMu.Unlock()
	require.Empty(t, p.detectorLeases["s3_lifecycle"])
}

// The last heartbeat of a stuck detector may be older than what it is stuck in.
func TestNextFilerGroupGoesToAnIdleDetector(t *testing.T) {
	p, err := New(Options{})
	require.NoError(t, err)
	defer p.Shutdown()
	require.NoError(t, p.store.SaveDescriptor("s3_lifecycle", &plugin_pb.JobTypeDescriptor{
		JobType:              "s3_lifecycle",
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{Enabled: true, DetectionTimeoutSeconds: 1},
	}))
	stuck := make(chan struct{})
	defer close(stuck)
	asked := map[string]<-chan string{}
	for _, workerID := range []string{"worker-a", "worker-b"} {
		session := newDetectorSession(p, workerID, "s3_lifecycle")
		p.registry.UpdateHeartbeat(workerID, &plugin_pb.WorkerHeartbeat{WorkerId: workerID, DetectionSlotsTotal: 1})
		asked[workerID] = answerDetections(t, p, session, func(request *plugin_pb.RunDetectionRequest) (*plugin_pb.DetectionComplete, []*plugin_pb.JobProposal) {
			if request.ClusterContext.FilerGroup == "g1" {
				<-stuck
			}
			return &plugin_pb.DetectionComplete{Success: true}, nil
		})
	}
	p.setDetectorLease("s3_lifecycle", "worker-a") // a tie picks it again
	report, err := p.RunDetectionWithReport(t.Context(), "s3_lifecycle", contextOfFilerGroups("g1", "g2", "g3"), 10)
	require.NoError(t, err)
	require.Contains(t, report.Complete.ErrorMessage, `filer group "g1"`)
	require.NotContains(t, report.Complete.ErrorMessage, `filer group "g2"`)
	require.Len(t, asked["worker-a"], 1)
	require.Len(t, asked["worker-b"], 2)

	p.registry.UpdateHeartbeat("worker-a", &plugin_pb.WorkerHeartbeat{WorkerId: "worker-a", DetectionSlotsTotal: 1})
	worker, _ := p.registry.Get("worker-a")
	require.Equal(t, 1, availableDetectionSlots(worker, worker.Capabilities["s3_lifecycle"]), "the worker says that it is idle again")
}
