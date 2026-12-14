package main

import (
	"bytes"
	"io"
	"sync"
	"testing"
	"time"
)

// One process's records to one path publish in the order they were issued:
// a decision write that outlives its budget is never overtaken by, and never
// lands after, the drain_timeout rewrite issued behind it. The fake ignores
// deadlines, so only exitRecords can refuse the expired rewrite.
func TestExitRecordsPublishInIssueOrder(t *testing.T) {
	issued := map[string]int{`"reason":"signal"`: 1, `"reason":"drain_timeout"`: 2, `"reason":"completed"`: 3}
	var mu sync.Mutex
	var published []int
	started, release := make(chan struct{}), make(chan struct{})
	firstReturned, thirdReturned := make(chan struct{}), make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	write := func(_ string, data []byte, _ time.Time) error {
		n := 0
		for reason, at := range issued {
			if bytes.Contains(data, []byte(reason)) {
				n = at
			}
		}
		if n == 1 {
			close(started)
			<-release // the rename passed its deadline check and is outstanding
		}
		mu.Lock()
		published = append(published, n)
		mu.Unlock()
		switch n {
		case 1:
			close(firstReturned)
		case 3:
			close(thirdReturned)
		}
		return nil
	}
	record := exitRecords(flags{durableRoot: t.TempDir(), volumeID: "volume-a"}, io.Discard, write)

	join := func(c <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s never happened", what)
		}
	}
	first := record(workspaceExit{code: 0, reason: "signal"})
	join(started, "the decision write's start")
	<-first // the decision's budget ended with its write outstanding
	// exitRecords takes each place in the order when the outcome is issued,
	// so the rewrite is queued behind the decision write from here on.
	second := record(workspaceExit{code: 1, reason: "drain_timeout", detail: drainTimeoutDetail})
	<-second
	close(release) // the decision's write completes after the rewrite's budget
	released = true
	join(firstReturned, "the decision write's return")
	// Issued after the rewrite, so queued behind it: once the third write has
	// published, the rewrite's write has settled one way or the other.
	third := record(workspaceExit{code: 0, reason: "completed"})
	join(thirdReturned, "the third write")
	<-third

	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(published); i++ {
		if published[i] < published[i-1] {
			t.Fatalf("a record landed after one issued later: publication order %v", published)
		}
	}
	for _, n := range published {
		if n == 2 {
			t.Fatalf("the rewrite reached the file after its budget ended: publication order %v", published)
		}
	}
	if len(published) != 2 {
		t.Fatalf("want the decision and the third write published, got %v", published)
	}
}
