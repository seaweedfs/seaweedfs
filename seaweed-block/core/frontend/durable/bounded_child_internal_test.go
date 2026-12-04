package durable

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"
)

// The bounded-child runner (as core/storage's): a deadlock-sensitive test
// body runs in a child process of this test binary, and the parent fails it
// at a bound, so a stuck worker or a cleanup that never returns ends the
// child, never the package run; failStop ends the child at once.

const boundedChildEnv = "SWBLOCK_BOUNDED_CHILD"

// boundedChildBound is how long a projection-flight test body may run,
// setup, its bounded joins and cleanup included.
const boundedChildBound = 60 * time.Second

func inBoundedChild(t *testing.T) bool { return os.Getenv(boundedChildEnv) == t.Name() }

// runBoundedChild runs the test named name in a child of this test binary,
// waiting at most bound; it returns the child's error and output.
func runBoundedChild(name string, bound time.Duration, extraEnv ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run", "^"+name+"$", "-test.count=1", "-test.v")
	cmd.Env = append(append(os.Environ(), boundedChildEnv+"="+name), extraEnv...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return string(out), fmt.Errorf("%s did not finish within %s (a stuck worker): %w", name, bound, ctx.Err())
	}
	if err != nil {
		return string(out), fmt.Errorf("%s failed: %w", name, err)
	}
	return string(out), nil
}

// inChild runs the calling test's body in a bounded child: in the parent it
// runs the child and returns false (the body must not run); in the child it
// returns true.
func inChild(t *testing.T) bool {
	t.Helper()
	if inBoundedChild(t) {
		return true
	}
	if out, err := runBoundedChild(t.Name(), boundedChildBound); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return false
}

// failStop ends the bounded child at once (a worker that survived its
// bounded join must not reach later cleanup or later tests).
func failStop(t *testing.T, format string, args ...any) {
	t.Helper()
	fmt.Fprintf(os.Stderr, "FAIL-STOP %s: %s\n", t.Name(), fmt.Sprintf(format, args...))
	os.Exit(3)
}

// InBoundedChildForTest gives external-package handoff tests the same
// whole-lifetime bound, including setup, synchronous joins and cleanup.
func InBoundedChildForTest(t *testing.T) bool { return inChild(t) }

// RunBoundedChildForTest exercises failure controls through that same runner.
func RunBoundedChildForTest(name string, bound time.Duration, env ...string) (string, error) {
	return runBoundedChild(name, bound, env...)
}
