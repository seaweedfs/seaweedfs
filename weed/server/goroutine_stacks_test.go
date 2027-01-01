package weed_server

import (
	"runtime"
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

// waitForGoroutine returns once found accepts the stacks of all goroutines.
func waitForGoroutine(found func(stacks []byte) bool) {
	for !found(goroutineStacks()) {
		time.Sleep(time.Millisecond)
	}
}
