package durable

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A stop runs out of time, and the volume serves again while the drain of that stop still
// waits for an old write. The next stop shares a drain that it finds set. So as long as
// one is set, nobody new may have been let in behind it: else the stop returns while that
// write still runs, and what it is answered is not in the last cut.
func TestStopThatSharesADrainLeavesNoWriteRunning(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	b := precopyMemoryBackend(t)
	old, err := b.admit()
	if err != nil {
		t.Fatal(err)
	}
	over, end := context.WithCancel(ctx)
	end()
	if err := b.StopIO(over, "a stop that runs out of time"); !errors.Is(err, context.Canceled) {
		t.Fatalf("setup: the first stop: %v", err)
	}
	if err := waits.Poll(ctx, "the drain waiting for the old write", time.Millisecond, func(context.Context) (bool, error) {
		got := b.ioMu.TryRLock() // no longer once a writer waits
		if got {
			b.ioMu.RUnlock()
		}
		return !got, nil
	}); err != nil {
		t.Fatal(err)
	}
	b.SetOperational(true, "that detach was aborted")

	b.drainMu.Lock() // the drain can go no further than here
	old()
	type answer struct {
		release func()
		err     error
	}
	late := make(chan answer, 1)
	go func() {
		release, err := b.admit()
		late <- answer{release, err}
	}()
	running := func() int {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.admittedIO
	}
	if err := waits.Absent(ctx, "a new write let in while the old drain is set", 200*time.Millisecond, func() bool { return running() > 0 }); err != nil {
		t.Error(err)
	}

	// The second stop, in its own two steps: it shuts the gate, then it looks for a drain.
	b.SetOperational(false, "the second stop")
	shared := b.drain
	b.drainMu.Unlock()
	if shared == nil {
		t.Fatal("setup: the old drain is not set")
	}
	if err := waits.Closed(ctx, "the drain that both stops share", shared); err != nil {
		t.Fatal(err)
	}
	if n := running(); n != 0 {
		t.Errorf("the second stop returns with %d writes still running", n)
	}
	a, err := waits.Recv(ctx, "the new write's answer", late)
	if err != nil {
		t.Fatal(err)
	}
	if a.err == nil {
		a.release()
	}
	if !errors.Is(a.err, frontend.ErrNotReady) {
		t.Errorf("the new write gets %v, want %v", a.err, frontend.ErrNotReady)
	}
	if err := b.StopIO(ctx, "with a drain of its own"); err != nil {
		t.Error(err)
	}
}
