package weed_server

import (
	"runtime"
	"testing"
	"time"
)

// goroutineStacks returns the stacks of all goroutines. The goroutines that the
// tests of this package leave behind fill several megabytes, and runtime.Stack
// cuts off what does not fit.
func goroutineStacks() []byte {
	for size := 4 << 20; ; size *= 2 {
		buf := make([]byte, size)
		if n := runtime.Stack(buf, true); n < size {
			return buf[:n]
		}
	}
}

// waitForGoroutine returns once found accepts the stacks of all goroutines, and
// fails the test when that takes more than 10 seconds.
func waitForGoroutine(t *testing.T, found func(stacks []byte) bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !found(goroutineStacks()); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the goroutine to wait for never showed up")
		}
	}
}
