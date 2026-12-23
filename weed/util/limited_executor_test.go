package util

import (
	"testing"
	"time"
)

// With no slot to hand out, the first Execute would wait forever.
func TestLimitedConcurrentExecutorBelowOneRunsOneAtATime(t *testing.T) {
	for _, limit := range []int{0, -1} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			executor := NewLimitedConcurrentExecutor(limit)
			first, release := make(chan struct{}), make(chan struct{})
			executor.Execute(func() { close(first); <-release })
			<-first
			second := make(chan struct{})
			go executor.Execute(func() { close(second) })
			select {
			case <-second:
				t.Errorf("limit %d: two jobs ran at a time", limit)
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			<-second
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("limit %d: the jobs never ran", limit)
		}
	}
}
