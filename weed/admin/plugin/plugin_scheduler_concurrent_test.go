package plugin

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

const (
	longJobType  = "iceberg_maintenance"
	shortJobType = "mq_topic_table"
)

// concurrentLaneWorker serves two job types of one lane. The long one always has a job,
// which runs until it is told to finish. The short one never finds any work.
type concurrentLaneWorker struct {
	detections map[string]chan struct{}
	started    chan struct{}
	finish     chan struct{}
}

func newConcurrentLanePlugin(t *testing.T) (*Plugin, *concurrentLaneWorker) {
	t.Helper()
	p, err := New(Options{ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
		return &plugin_pb.ClusterContext{}, nil
	}})
	require.NoError(t, err)
	t.Cleanup(p.Shutdown)

	w := &concurrentLaneWorker{
		detections: map[string]chan struct{}{longJobType: make(chan struct{}, 100), shortJobType: make(chan struct{}, 100)},
		started:    make(chan struct{}, 100),
		finish:     make(chan struct{}, 100),
	}
	hello := &plugin_pb.WorkerHello{WorkerId: "worker-a"}
	for _, jobType := range []string{longJobType, shortJobType} {
		hello.Capabilities = append(hello.Capabilities, &plugin_pb.JobTypeCapability{
			JobType: jobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 1,
		})
		require.NoError(t, p.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
			JobType:      jobType,
			AdminRuntime: &plugin_pb.AdminRuntimeConfig{Enabled: true, DetectionIntervalMinutes: 60},
		}))
	}
	session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 16), done: make(chan struct{})}
	p.putSession(session)
	go w.serve(p, session)
	p.registry.UpsertFromHello(hello)
	setNextDetection(p, longJobType, time.Now().UTC())
	setNextDetection(p, shortJobType, time.Now().UTC())
	return p, w
}

func (w *concurrentLaneWorker) serve(p *Plugin, session *streamSession) {
	for {
		select {
		case <-p.shutdownCh:
			return
		case request := <-session.outgoing:
			if detect := request.GetRunDetectionRequest(); detect != nil {
				var proposals []*plugin_pb.JobProposal
				if detect.JobType == longJobType {
					proposals = append(proposals, &plugin_pb.JobProposal{ProposalId: "work", JobType: longJobType, DedupeKey: "work"})
				}
				p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionProposals{
					DetectionProposals: &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: detect.JobType, Proposals: proposals},
				}})
				p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{
					DetectionComplete: &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: detect.JobType, Success: true, TotalProposals: int32(len(proposals))},
				}})
				w.detections[detect.JobType] <- struct{}{}
			} else if execute := request.GetExecuteJobRequest(); execute != nil {
				w.started <- struct{}{}
				go func() {
					select {
					case <-w.finish:
					case <-p.shutdownCh:
						return
					}
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
						JobCompleted: &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: execute.Job.JobId, JobType: longJobType, Success: true},
					}})
				}()
			}
		}
	}
}

func setNextDetection(p *Plugin, jobType string, at time.Time) {
	p.schedulerMu.Lock()
	p.nextDetectionAt[jobType] = at
	p.schedulerMu.Unlock()
	p.wakeAllLanes()
}

func awaitSignal(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s within 5 seconds", what)
	}
}

// A job type that runs long must not hold back the detection of another job type in its
// lane, such as row ingestion during a long Iceberg maintenance.
func TestLongJobTypeDoesNotHoldBackItsLane(t *testing.T) {
	p, worker := newConcurrentLanePlugin(t)
	awaitSignal(t, "long job", worker.started)
	awaitSignal(t, "first detection of the short job type", worker.detections[shortJobType])

	for range 3 {
		setNextDetection(p, shortJobType, time.Now().UTC())
		awaitSignal(t, "detection of the short job type while the long job runs", worker.detections[shortJobType])
	}
}

// While a job type runs, it is not started again, the lane does not loop without a pause
// over its passed detection time, and it is not shown as sleeping. Once it ends, it is
// detected again if that time has passed.
func TestRunningJobTypeStartsAgainOnlyAfterItEnds(t *testing.T) {
	p, worker := newConcurrentLanePlugin(t)
	awaitSignal(t, "detection of the long job type", worker.detections[longJobType])
	awaitSignal(t, "long job", worker.started)

	setNextDetection(p, longJobType, time.Now().UTC().Add(-time.Second))
	time.Sleep(50 * time.Millisecond)
	ls := p.lanes[LaneIceberg]
	before := p.snapshotLaneLoopState(ls).lastIterationCompleted
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, before, p.snapshotLaneLoopState(ls).lastIterationCompleted, "the lane does not rest while the job type runs")
	require.Empty(t, worker.detections[longJobType], "the job type was started while it was running")
	require.Contains(t, []string{"executing", "busy"}, p.GetLaneSchedulerStatus(LaneIceberg).CurrentPhase)

	worker.finish <- struct{}{}
	awaitSignal(t, "detection of the long job type once its run ended", worker.detections[longJobType])
	awaitSignal(t, "second long job", worker.started)
}

// Without a worker the lane rests, also when a detection is due. The detection starts as
// soon as a worker connects, or a silent one is heard from again.
func TestLaneWithoutAWorkerRests(t *testing.T) {
	t.Run("until one connects", func(t *testing.T) {
		p, worker := newConcurrentLanePlugin(t)
		requireLaneRestsWithout(t, p, worker, func() { p.registry.Remove("worker-a") })

		session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 16), done: make(chan struct{})}
		go worker.serve(p, session)
		p.registerSession(session, &plugin_pb.WorkerHello{WorkerId: "worker-a", Capabilities: []*plugin_pb.JobTypeCapability{
			{JobType: shortJobType, CanDetect: true, MaxDetectionConcurrency: 1},
		}})
		awaitSignal(t, "detection of the due job type once a worker is there", worker.detections[shortJobType])
	})
	t.Run("until a silent one is heard from", func(t *testing.T) {
		p, worker := newConcurrentLanePlugin(t)
		requireLaneRestsWithout(t, p, worker, func() {
			p.registry.mu.Lock()
			p.registry.sessions["worker-a"].LastSeenAt = time.Now().Add(-time.Hour)
			p.registry.mu.Unlock()
		})

		session, ok := p.getSession("worker-a")
		require.True(t, ok)
		p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_Heartbeat{
			Heartbeat: &plugin_pb.WorkerHeartbeat{WorkerId: "worker-a"},
		}})
		awaitSignal(t, "detection of the due job type once the worker is heard from", worker.detections[shortJobType])
	})
}

// requireLaneRestsWithout takes the only worker away and leaves the lane asleep, with a
// detection of the short job type due.
func requireLaneRestsWithout(t *testing.T, p *Plugin, worker *concurrentLaneWorker, takeAway func()) {
	t.Helper()
	awaitSignal(t, "long job", worker.started)
	awaitSignal(t, "first detection of the short job type", worker.detections[shortJobType])
	worker.finish <- struct{}{}
	ls := p.lanes[LaneIceberg]
	require.Eventually(t, func() bool { return len(ls.runningJobTypes()) == 0 }, 5*time.Second, time.Millisecond)

	takeAway()
	due := time.Now().UTC().Add(-time.Second)
	setNextDetection(p, shortJobType, due)
	time.Sleep(50 * time.Millisecond)
	before := p.snapshotLaneLoopState(ls).lastIterationCompleted
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, before, p.snapshotLaneLoopState(ls).lastIterationCompleted, "the lane does not rest without a worker")
	require.Equal(t, due, p.earliestLaneDetectionAt(LaneIceberg, nil))
}

// The lane rests when the stored config or descriptor of a job type that is due cannot be
// read, and the job type runs again once it can.
func TestLaneRestsWhenAJobTypeCannotBeRead(t *testing.T) {
	for _, fileName := range []string{configPBFileName, descriptorPBFileName} {
		t.Run(fileName, func(t *testing.T) {
			p, err := New(Options{DataDir: t.TempDir(), ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
				return &plugin_pb.ClusterContext{}, nil
			}})
			require.NoError(t, err)
			t.Cleanup(p.Shutdown)
			require.NoError(t, p.store.SaveDescriptor(shortJobType, &plugin_pb.JobTypeDescriptor{JobType: shortJobType, DescriptorVersion: 1}))
			require.NoError(t, p.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
				JobType:      shortJobType,
				AdminRuntime: &plugin_pb.AdminRuntimeConfig{Enabled: true, DetectionIntervalMinutes: 60},
			}))
			path := filepath.Join(p.BaseDir(), jobTypesDirName, shortJobType, fileName)
			readable, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, []byte{0xff, 0xff, 0xff}, defaultFilePerm))

			worker := &concurrentLaneWorker{detections: map[string]chan struct{}{shortJobType: make(chan struct{}, 100)}}
			session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 16), done: make(chan struct{})}
			p.putSession(session)
			go worker.serve(p, session)
			p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "worker-a", Capabilities: []*plugin_pb.JobTypeCapability{
				{JobType: shortJobType, CanDetect: true, MaxDetectionConcurrency: 1},
			}})
			ls := p.lanes[LaneIceberg]

			setNextDetection(p, shortJobType, time.Now().UTC().Add(-time.Second))
			require.Eventually(t, func() bool {
				return time.Until(p.earliestLaneDetectionAt(LaneIceberg, nil)) > LaneIdleSleep(LaneIceberg)/2
			}, 2*time.Second, time.Millisecond, "the detection stays due, so the lane does not rest")
			require.Eventually(t, func() bool {
				before := p.snapshotLaneLoopState(ls).lastIterationCompleted
				time.Sleep(100 * time.Millisecond)
				return before.Equal(p.snapshotLaneLoopState(ls).lastIterationCompleted)
			}, 5*time.Second, time.Millisecond, "the lane does not rest")

			later := time.Now().UTC().Add(time.Hour)
			// does not wake the lane, whose pass could postpone the detection set below
			p.schedulerMu.Lock()
			p.nextDetectionAt[shortJobType] = later
			p.schedulerMu.Unlock()
			p.collectDueJobTypes(ls, []string{shortJobType})
			require.Equal(t, later, p.earliestLaneDetectionAt(LaneIceberg, nil), "a detection that is not due keeps its time")
			require.Empty(t, worker.detections[shortJobType])

			require.NoError(t, os.WriteFile(path, readable, defaultFilePerm))
			setNextDetection(p, shortJobType, time.Now().UTC())
			awaitSignal(t, "detection once the file can be read", worker.detections[shortJobType])
		})
	}
}
