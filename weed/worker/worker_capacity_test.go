package worker

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/worker/types"
)

// A task can arrive while the worker is at capacity: HandleTask (direct admin
// assignment) does not pre-check load the way requestTasks does. The manager
// loop must reject it and keep serving. The rejection used to fall through
// into the accept path: the loop sent the capacity error, inserted the task
// anyway, and blocked on a second send to the same unbuffered response channel
// that setTask no longer reads — setTask's rejection log calls getTaskLoad,
// which needs the loop. Both sides wait on each other and the whole worker
// freezes, with the rejected task stuck in currentTasks forever.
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