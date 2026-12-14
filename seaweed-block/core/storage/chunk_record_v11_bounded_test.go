package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"
)

// boundedChildEnv names the test a re-executed test binary runs as the
// bounded child.
const boundedChildEnv = "SWBLOCK_BOUNDED_CHILD"

// inBoundedChild reports whether this process is the bounded child for t.
func inBoundedChild(t *testing.T) bool { return os.Getenv(boundedChildEnv) == t.Name() }

// runBoundedChild runs the test named name in a child process of this test
// binary and waits at most bound for it. A child that deadlocks (a held
// lock, a stuck worker, a Close that never returns) is killed and reported
// as a failure at the bound, never left to the package timeout. It returns
// the child's error (nil when it passed).
func runBoundedChild(name string, bound time.Duration, extraEnv ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run", "^"+name+"$", "-test.count=1", "-test.v")
	cmd.Env = append(append(os.Environ(), boundedChildEnv+"="+name), extraEnv...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return fmt.Errorf("%s did not finish within %s (a deadlock or a stuck worker): %w\n%s", name, bound, ctx.Err(), out)
	}
	if err != nil {
		return fmt.Errorf("%s failed: %w\n%s", name, err, out)
	}
	return nil
}

// boundedChildBound is how long a deadlock-sensitive test body may run
// (setup, its own bounded waits and its cleanup, a store Close included).
const boundedChildBound = 60 * time.Second

// The control for the bounded runner: a child that leaves a worker stuck on
// a lock forever (and a cleanup that waits on the same lock) is reported as
// a failure at the bound, promptly, not at the package timeout.
func TestBoundedChildReportsAStuckWorkerPromptly(t *testing.T) {
	if inBoundedChild(t) {
		stuck := make(chan struct{})
		t.Cleanup(func() { <-stuck }) // the cleanup waits for a worker that never ends
		go func() { <-stuck }()
		go func() { // a live process (as a real store has), so the runtime sees no global deadlock
			for {
				time.Sleep(100 * time.Millisecond)
			}
		}()
		return
	}
	start := time.Now()
	err := runBoundedChild(t.Name(), 3*time.Second)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a stuck child was not reported as a deadline failure: %v", err)
	}
	if took := time.Since(start); took > 20*time.Second {
		t.Fatalf("the stuck child was reported after %s, not at its bound", took)
	}
}
