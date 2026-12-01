package filer_client

import (
	"sync"
	"testing"
	"time"
)

// Calls through one accessor run concurrently, so each records the filer's health
// while others read it; run with -race.
func TestFilerHealthIsSafeForConcurrentCalls(t *testing.T) {
	fca := &FilerClientAccessor{}
	health := fca.getOrCreateFilerHealth("filer:8888")
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				switch i % 3 {
				case 0:
					health.recordFailure()
				case 1:
					health.recordSuccess()
				default:
					health.isHealthy()
				}
			}
		}()
	}
	wg.Wait()
	health.recordSuccess()
	health.recordFailure()
	if health.isHealthy() {
		t.Error("healthy right after a failure")
	}
	health.recordSuccess()
	if !health.isHealthy() {
		t.Error("unhealthy right after a success")
	}
}

// A filer that keeps failing stays backed off, however many times it has failed.
func TestFilerBackoffHoldsAfterManyFailures(t *testing.T) {
	fh := &filerHealth{}
	for i := 0; i < 70; i++ {
		fh.recordFailure()
		if left := time.Until(time.Unix(0, fh.backoffUntilNs.Load())); left < 500*time.Millisecond {
			t.Fatalf("backoff of %v after %d consecutive failures", left, i+1)
		}
	}
}
