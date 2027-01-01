package filer

import (
	"container/heap"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
)

func TestDeletionRetryQueue_AddAndRetrieve(t *testing.T) {
	queue := NewDeletionRetryQueue()

	// Add items
	queue.AddOrUpdate("file1", "is read only", 0)
	queue.AddOrUpdate("file2", "connection reset", 0)

	if queue.Size() != 2 {
		t.Errorf("Expected queue size 2, got %d", queue.Size())
	}

	// Items not ready yet (initial delay is 5 minutes)
	readyItems, _ := queue.GetReadyItems(10)
	if len(readyItems) != 0 {
		t.Errorf("Expected 0 ready items, got %d", len(readyItems))
	}

	// Size should remain unchanged
	if queue.Size() != 2 {
		t.Errorf("Expected queue size 2 after checking ready items, got %d", queue.Size())
	}
}

func TestDeletionRetryQueue_ExponentialBackoff(t *testing.T) {
	queue := NewDeletionRetryQueue()

	// Create an item
	item := &DeletionRetryItem{
		FileId:      "test-file",
		RetryCount:  0,
		NextRetryAt: time.Now(),
		LastError:   "test error",
	}

	// Requeue multiple times to test backoff
	delays := []time.Duration{}

	for i := 0; i < 5; i++ {
		beforeTime := time.Now()
		queue.RequeueForRetry(item, "error")

		// Calculate expected delay for this retry count
		expectedDelay := InitialRetryDelay * time.Duration(1<<uint(i))
		if expectedDelay > MaxRetryDelay {
			expectedDelay = MaxRetryDelay
		}

		// Verify NextRetryAt is approximately correct
		actualDelay := item.NextRetryAt.Sub(beforeTime)
		delays = append(delays, actualDelay)

		// Allow small timing variance
		timeDiff := actualDelay - expectedDelay
		if timeDiff < 0 {
			timeDiff = -timeDiff
		}
		if timeDiff > 100*time.Millisecond {
			t.Errorf("Retry %d: expected delay ~%v, got %v (diff: %v)", i+1, expectedDelay, actualDelay, timeDiff)
		}

		// Verify retry count incremented
		if item.RetryCount != i+1 {
			t.Errorf("Expected RetryCount %d, got %d", i+1, item.RetryCount)
		}

		// Reset the heap for the next isolated test iteration
		queue.lock.Lock()
		queue.heap = retryHeap{}
		queue.lock.Unlock()
	}

	t.Logf("Exponential backoff delays: %v", delays)
}

func TestDeletionRetryQueue_OverflowProtection(t *testing.T) {
	queue := NewDeletionRetryQueue()

	// Create an item with very high retry count
	item := &DeletionRetryItem{
		FileId:      "test-file",
		RetryCount:  60, // High count that would cause overflow without protection
		NextRetryAt: time.Now(),
		LastError:   "test error",
	}

	// Should not panic and should cap at MaxRetryDelay
	queue.RequeueForRetry(item, "error")

	delay := time.Until(item.NextRetryAt)
	if delay > MaxRetryDelay+time.Second {
		t.Errorf("Delay exceeded MaxRetryDelay: %v > %v", delay, MaxRetryDelay)
	}
}

func TestDeletionRetryQueue_MaxAttemptsReached(t *testing.T) {
	queue := NewDeletionRetryQueue()
	queue.AddOrUpdate("file1", "error", 0)

	makeReady := func() {
		queue.lock.Lock()
		defer queue.lock.Unlock()
		item, exists := queue.itemIndex["file1"]
		if !exists {
			t.Fatal("Item not found in queue")
		}
		item.NextRetryAt = time.Now().Add(-1 * time.Second)
		heap.Fix(&queue.heap, item.heapIndex)
	}

	queue.lock.Lock()
	queue.itemIndex["file1"].RetryCount = MaxRetryAttempts
	queue.lock.Unlock()
	makeReady()

	// The last backed-off retry, then one attempt from each dead letter queue.
	for _, wantDelay := range []time.Duration{DeadLetterRetryDelay, DeadLetterFinalRetryDelay, 0} {
		readyItems, expired := queue.GetReadyItems(10)
		if len(readyItems) != 1 || len(expired) != 0 {
			t.Fatalf("Expected 1 ready item, got %d ready and %d expired", len(readyItems), len(expired))
		}
		queue.RequeueForRetry(readyItems[0], "still offline")
		if delay := time.Until(readyItems[0].NextRetryAt); delay > wantDelay || delay < wantDelay-time.Minute {
			t.Fatalf("attempt %d: expected next retry in ~%v, got %v", readyItems[0].RetryCount, wantDelay, delay)
		}
		makeReady()
	}

	readyItems, expired := queue.GetReadyItems(10)
	if len(readyItems) != 0 || len(expired) != 1 {
		t.Errorf("Expected the item to be dropped after the dead letter queues, got %d ready and %d expired", len(readyItems), len(expired))
	}
	if queue.Size() != 0 {
		t.Errorf("Expected queue size 0 after max attempts exceeded, got %d", queue.Size())
	}
}

func TestCalculateBackoff(t *testing.T) {
	testCases := []struct {
		retryCount    int
		expectedDelay time.Duration
		description   string
	}{
		{1, InitialRetryDelay, "first retry"},
		{2, InitialRetryDelay * 2, "second retry"},
		{3, InitialRetryDelay * 4, "third retry"},
		{4, InitialRetryDelay * 8, "fourth retry"},
		{5, InitialRetryDelay * 16, "fifth retry"},
		{10, MaxRetryDelay, "capped at max delay"},
		{65, MaxRetryDelay, "overflow protection (shift > 63)"},
		{100, MaxRetryDelay, "very high retry count"},
	}

	for _, tc := range testCases {
		result := calculateBackoff(tc.retryCount)
		if result != tc.expectedDelay {
			t.Errorf("%s (retry %d): expected %v, got %v",
				tc.description, tc.retryCount, tc.expectedDelay, result)
		}
	}
}

func TestIsRetryableError(t *testing.T) {
	testCases := []struct {
		error       string
		retryable   bool
		description string
	}{
		{"volume 123 is read only", true, "read-only volume"},
		{"connection reset by peer", true, "connection reset"},
		{"timeout exceeded", true, "timeout"},
		{"deadline exceeded", true, "deadline exceeded"},
		{"context canceled", true, "context canceled"},
		{"lookup error: volume not found", true, "lookup error"},
		{"connection refused", true, "connection refused"},
		{"too many requests", true, "rate limiting"},
		{"service unavailable", true, "service unavailable"},
		{"i/o timeout", true, "I/O timeout"},
		{"broken pipe", true, "broken pipe"},
		{"replication locations [1] is less than volume 9 replication copy count [2]", true, "replica offline"},
		{"write /data/9.dat: no space left on device", true, "disk full"},
		{"No space left on device (os error 28)", true, "disk full (rust)"},
		{"rpc error: code = Unknown desc = volume server 10.0.0.2:8080 is in maintenance mode", true, "maintenance mode"},
		{backend.ErrDiskHangs.Error(), true, "disk that hangs"},
		{"volume 9 not found on 127.0.0.1:8080", true, "volume moved"},
		{"volume 9 not found", true, "volume moved (cookie check)"},
		{"ec shard 9 not found", true, "ec volume moved"},
		{"not found", false, "not found (not retryable)"},
		{"invalid file id", false, "invalid input (not retryable)"},
		{"", false, "empty error"},
	}

	for _, tc := range testCases {
		result := isRetryableError(tc.error)
		if result != tc.retryable {
			t.Errorf("%s: expected retryable=%v, got %v for error: %q",
				tc.description, tc.retryable, result, tc.error)
		}
	}
}

// One replica took the delete and the other is in maintenance mode: the delete
// must be retried, or the second replica keeps the needle live for good.
func TestClassifyDeletionOutcome_ReplicaInMaintenanceMode(t *testing.T) {
	fid := "3,01637037d6"
	results := map[string][]*volume_server_pb.DeleteResult{
		fid: {
			{FileId: fid, Status: http.StatusAccepted, Size: 1024},
			{FileId: fid, Status: http.StatusInternalServerError,
				Error: "rpc error: code = Unknown desc = volume server 10.0.0.2:8080 is in maintenance mode"},
		},
	}
	if got := classifyDeletionOutcome(fid, results, false); got.status != deletionOutcomeRetryable {
		t.Errorf("expected %s, got %s (%s)", deletionOutcomeRetryable, got.status, got.errorMsg)
	}
}

func TestDeletionRetryQueue_HeapOrdering(t *testing.T) {
	queue := NewDeletionRetryQueue()

	now := time.Now()

	// Add items with different retry times (out of order)
	items := []*DeletionRetryItem{
		{FileId: "file3", RetryCount: 1, NextRetryAt: now.Add(30 * time.Second), LastError: "error3"},
		{FileId: "file1", RetryCount: 1, NextRetryAt: now.Add(10 * time.Second), LastError: "error1"},
		{FileId: "file2", RetryCount: 1, NextRetryAt: now.Add(20 * time.Second), LastError: "error2"},
	}

	// Add items directly (simulating internal state)
	for _, item := range items {
		queue.lock.Lock()
		queue.itemIndex[item.FileId] = item
		queue.heap = append(queue.heap, item)
		queue.lock.Unlock()
	}

	// Use container/heap.Init to establish heap property
	queue.lock.Lock()
	heap.Init(&queue.heap)
	queue.lock.Unlock()

	// Verify heap maintains min-heap property (earliest time at top)
	queue.lock.Lock()
	if queue.heap[0].FileId != "file1" {
		t.Errorf("Expected file1 at heap top (earliest time), got %s", queue.heap[0].FileId)
	}
	queue.lock.Unlock()

	// Set all items to ready while preserving their relative order
	queue.lock.Lock()
	for _, item := range queue.itemIndex {
		// Shift all times back by 40 seconds to make them ready, but preserve order
		item.NextRetryAt = item.NextRetryAt.Add(-40 * time.Second)
	}
	heap.Init(&queue.heap) // Re-establish heap property after modification
	queue.lock.Unlock()

	// GetReadyItems should return in NextRetryAt order
	readyItems, _ := queue.GetReadyItems(10)
	expectedOrder := []string{"file1", "file2", "file3"}

	if len(readyItems) != 3 {
		t.Fatalf("Expected 3 ready items, got %d", len(readyItems))
	}

	for i, item := range readyItems {
		if item.FileId != expectedOrder[i] {
			t.Errorf("Item %d: expected %s, got %s", i, expectedOrder[i], item.FileId)
		}
	}
}

func TestDeletionRetryQueue_DuplicateFileIds(t *testing.T) {
	queue := NewDeletionRetryQueue()

	// Add same file ID twice with retryable error - simulates duplicate in batch
	queue.AddOrUpdate("file1", "timeout error", 0)

	// Verify only one item exists in queue
	if queue.Size() != 1 {
		t.Fatalf("Expected queue size 1 after first add, got %d", queue.Size())
	}

	// Get initial retry count
	queue.lock.Lock()
	item1, exists := queue.itemIndex["file1"]
	if !exists {
		queue.lock.Unlock()
		t.Fatal("Item not found in queue after first add")
	}
	initialRetryCount := item1.RetryCount
	queue.lock.Unlock()

	// Add same file ID again - should NOT increment retry count (just update error)
	queue.AddOrUpdate("file1", "timeout error again", 0)

	// Verify still only one item exists in queue (not duplicated)
	if queue.Size() != 1 {
		t.Errorf("Expected queue size 1 after duplicate add, got %d (duplicates detected)", queue.Size())
	}

	// Verify retry count did NOT increment (AddOrUpdate only updates error, not count)
	queue.lock.Lock()
	item2, exists := queue.itemIndex["file1"]
	queue.lock.Unlock()

	if !exists {
		t.Fatal("Item not found in queue after second add")
	}
	if item2.RetryCount != initialRetryCount {
		t.Errorf("Expected RetryCount to stay at %d after duplicate add (should not increment), got %d", initialRetryCount, item2.RetryCount)
	}
	if item2.LastError != "timeout error again" {
		t.Errorf("Expected LastError to be updated to 'timeout error again', got %q", item2.LastError)
	}
}

// AddOrUpdate must not overwrite the ledger epoch on an in-flight item: the
// worker that popped it reads that field without the queue lock, and its
// expiry/permanent-forget must only match the record the attempt started with.
func TestDeletionRetryQueue_InFlightKeepsEpoch(t *testing.T) {
	queue := NewDeletionRetryQueue()
	queue.AddOrUpdate("file1", "timeout", 7)

	queue.lock.Lock()
	item := queue.itemIndex["file1"]
	item.NextRetryAt = time.Now().Add(-time.Second)
	heap.Init(&queue.heap)
	queue.lock.Unlock()

	ready, _ := queue.GetReadyItems(1)
	if len(ready) != 1 {
		t.Fatalf("expected the item ready, got %d", len(ready))
	}

	queue.AddOrUpdate("file1", "newer error", 42)
	if got := ready[0].ledgerEpoch; got != 7 {
		t.Fatalf("in-flight epoch must stay 7, got %d", got)
	}
}
