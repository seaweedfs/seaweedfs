package empty_folder_cleanup

import (
	"container/heap"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// CleanupQueue manages a deduplicated queue of folders pending cleanup.
// It uses a min-heap ordered by event time (oldest at the top) and a map for O(1) deduplication.
// Processing is triggered when:
// - Queue size reaches maxSize, OR
// - Oldest item exceeds maxAge
type CleanupQueue struct {
	mu       sync.Mutex
	items    queueHeap             // Heap of *queueItem ordered by time (items[0] = oldest)
	itemsMap map[string]*queueItem // folder -> heap item for O(1) lookup
	nextSeq  uint64                // Sequence number of the next item added or moved
	maxSize  int                   // Max queue size before triggering cleanup
	maxAge   time.Duration         // Max age before triggering cleanup

	lengthGauge prometheus.Gauge // Queue length, nil while the queue is not exported
	oldestGauge prometheus.Gauge // Unix time of the oldest item, set together with lengthGauge
}

// queueItem represents an item in the cleanup queue
type queueItem struct {
	folder      string
	triggeredBy string
	queueTime   time.Time
	seq         uint64 // Order in which queueTime was set, for items of equal time
	index       int    // Position in the heap, kept by queueHeap
}

// queueHeap implements heap.Interface: oldest first, equal times in the order added
type queueHeap []*queueItem

func (h queueHeap) Len() int { return len(h) }

func (h queueHeap) Less(i, j int) bool {
	if !h[i].queueTime.Equal(h[j].queueTime) {
		return h[i].queueTime.Before(h[j].queueTime)
	}
	return h[i].seq < h[j].seq
}

func (h queueHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *queueHeap) Push(x any) {
	item := x.(*queueItem)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *queueHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // Do not keep the item reachable from the backing array
	*h = old[:n-1]
	return item
}

// NewCleanupQueue creates a new CleanupQueue with the specified limits
func NewCleanupQueue(maxSize int, maxAge time.Duration) *CleanupQueue {
	return &CleanupQueue{
		itemsMap: make(map[string]*queueItem),
		maxSize:  maxSize,
		maxAge:   maxAge,
	}
}

// exportTo makes the queue keep the given gauges at its length and its oldest event time.
// A queue reports nothing until then, so only the queue a filer runs writes the filer's gauges.
func (q *CleanupQueue) exportTo(length, oldest prometheus.Gauge) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.lengthGauge, q.oldestGauge = length, oldest
	q.reportLocked()
}

// reportLocked updates the gauges after a change to the queue (caller must hold lock)
func (q *CleanupQueue) reportLocked() {
	if q.lengthGauge == nil {
		return
	}
	q.lengthGauge.Set(float64(len(q.items)))
	oldest := 0.0
	if len(q.items) > 0 {
		oldest = float64(q.items[0].queueTime.UnixMilli()) / 1e3
	}
	q.oldestGauge.Set(oldest)
}

// Add adds a folder to the queue with the specified event time.
// The item is placed in time order (oldest at front, after items of the same time) to handle out-of-order events.
// If folder already exists with an older time, the time is updated and position adjusted.
// Returns true if the folder was newly added, false if it was updated.
func (q *CleanupQueue) Add(folder string, triggeredBy string, eventTime time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Check if folder already exists
	if existingItem, exists := q.itemsMap[folder]; exists {
		// Only update if new event is later
		if eventTime.After(existingItem.queueTime) {
			// Move to the position of the new time, after items already at that time
			existingItem.triggeredBy = triggeredBy
			existingItem.queueTime = eventTime
			existingItem.seq = q.nextSeq
			q.nextSeq++
			heap.Fix(&q.items, existingItem.index)
			q.reportLocked()
		}
		return false
	}

	// Insert new folder in sorted position
	item := &queueItem{
		folder:      folder,
		triggeredBy: triggeredBy,
		queueTime:   eventTime,
		seq:         q.nextSeq,
	}
	q.nextSeq++
	heap.Push(&q.items, item)
	q.itemsMap[folder] = item
	q.reportLocked()
	return true
}

// Remove removes a specific folder from the queue (e.g., when a file is created).
// Returns true if the folder was found and removed.
func (q *CleanupQueue) Remove(folder string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	item, exists := q.itemsMap[folder]
	if !exists {
		return false
	}

	heap.Remove(&q.items, item.index)
	delete(q.itemsMap, folder)
	q.reportLocked()
	return true
}

// ShouldProcess returns true if the queue should be processed.
// This is true when:
// - Queue size >= maxSize, OR
// - Oldest item age > maxAge
func (q *CleanupQueue) ShouldProcess() bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.shouldProcessLocked()
}

// shouldProcessLocked checks if processing is needed (caller must hold lock)
func (q *CleanupQueue) shouldProcessLocked() bool {
	if len(q.items) == 0 {
		return false
	}

	// Check if queue is full
	if len(q.items) >= q.maxSize {
		return true
	}

	// Check if oldest item exceeds max age
	return time.Since(q.items[0].queueTime) > q.maxAge
}

// Pop removes and returns the oldest folder from the queue.
// Returns the folder and true if an item was available, or empty string and false if queue is empty.
func (q *CleanupQueue) Pop() (string, string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return "", "", false
	}

	item := heap.Pop(&q.items).(*queueItem)
	delete(q.itemsMap, item.folder)
	q.reportLocked()

	return item.folder, item.triggeredBy, true
}

// PopOlderThan removes and returns the oldest folder only if it has been in the queue
// for longer than the specified duration. Returns empty string and false if no item qualifies.
func (q *CleanupQueue) PopOlderThan(minAge time.Duration) (string, string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return "", "", false
	}

	item := q.items[0]
	if time.Since(item.queueTime) <= minAge {
		return "", "", false
	}

	heap.Pop(&q.items)
	delete(q.itemsMap, item.folder)
	q.reportLocked()
	return item.folder, item.triggeredBy, true
}

// Peek returns the oldest folder without removing it.
// Returns the folder and queue time if available, or empty values if queue is empty.
func (q *CleanupQueue) Peek() (folder string, triggeredBy string, queueTime time.Time, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return "", "", time.Time{}, false
	}

	item := q.items[0]
	return item.folder, item.triggeredBy, item.queueTime, true
}

// Len returns the current queue size.
func (q *CleanupQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Contains checks if a folder is in the queue.
func (q *CleanupQueue) Contains(folder string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, exists := q.itemsMap[folder]
	return exists
}

// Clear removes all items from the queue.
func (q *CleanupQueue) Clear() {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.items = nil
	q.itemsMap = make(map[string]*queueItem)
	q.reportLocked()
}

// OldestAge returns the age of the oldest item in the queue, or 0 if empty.
func (q *CleanupQueue) OldestAge() time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return 0
	}

	return time.Since(q.items[0].queueTime)
}
