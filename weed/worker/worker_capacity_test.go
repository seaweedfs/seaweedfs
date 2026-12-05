package worker

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/worker/types"
)

// HandleTask does not pre-check load the way requestTasks does, so a task can
// arrive at capacity. The manager loop must reject it and keep serving.
func TestSetTaskAtCapacityDoesNotBlockManagerLoop(t *testing.T) {
	w, err := NewWorker(&types.WorkerConfig{
		BaseWorkingDir: t.TempDir(),
		MaxConcurrent:  2,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	for _, id := range []string{"t1", "t2"} {
		if err := w.setTask(&types.TaskInput{ID: id}); err != nil {
			t.Fatalf("setTask(%s): %v", id, err)
		}
	}

	rejected := make(chan error, 1)
	go func() {
		rejected <- w.setTask(&types.TaskInput{ID: "t3"})
	}()
	select {
	case err := <-rejected:
		if err == nil {
			t.Fatalf("setTask at capacity = nil error, want capacity error")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("setTask at capacity blocked: manager loop deadlocked on the rejected task")
	}

	load := make(chan int, 1)
	go func() { load <- w.getTaskLoad() }()
	select {
	case got := <-load:
		if got != 2 {
			t.Errorf("load after rejection = %d, want 2", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("getTaskLoad blocked after rejection")
	}

	// Drain so Stop does not wait for tasks that never execute.
	w.removeTask(&types.TaskInput{ID: "t1"})
	w.removeTask(&types.TaskInput{ID: "t2"})
	if err := w.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

type completionRecorder struct {
	AdminClient
	completed chan string
}

func (c *completionRecorder) CompleteTask(taskID string, success bool, errorMsg string) error {
	if !success {
		c.completed <- taskID
	}
	return nil
}

func (c *completionRecorder) Disconnect() error { return nil }

func TestHandleTaskAtCapacityReportsRejectionToAdmin(t *testing.T) {
	w, err := NewWorker(&types.WorkerConfig{
		BaseWorkingDir: t.TempDir(),
		MaxConcurrent:  1,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	admin := &completionRecorder{completed: make(chan string, 1)}
	w.SetAdminClient(admin)

	if err := w.setTask(&types.TaskInput{ID: "t1"}); err != nil {
		t.Fatalf("setTask(t1): %v", err)
	}
	if err := w.HandleTask(&types.TaskInput{ID: "t2"}); err == nil {
		t.Fatalf("HandleTask at capacity = nil error, want capacity error")
	}
	select {
	case id := <-admin.completed:
		if id != "t2" {
			t.Errorf("failure reported for %q, want t2", id)
		}
	default:
		t.Fatalf("rejected task was not reported to the admin, which keeps it assigned")
	}

	w.removeTask(&types.TaskInput{ID: "t1"})
	if err := w.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
