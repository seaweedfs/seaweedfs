package empty_folder_cleanup

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestCleanupQueue_ExportsLengthAndOldestTime(t *testing.T) {
	// Gauges of this test alone: the filer's gauges are process-wide, and a queue
	// of another test must not be able to move the values checked here.
	lengthGauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "length"})
	oldestGauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "oldest"})

	base := time.Unix(1700000000, 0)
	at := func(seconds int) time.Time { return base.Add(time.Duration(seconds) * time.Second) }

	// oldestSeconds is relative to base; -1 stands for an empty queue.
	expect := func(step string, length int, oldestSeconds int) {
		t.Helper()
		if got := testutil.ToFloat64(lengthGauge); got != float64(length) {
			t.Errorf("%s: queue length gauge = %v, want %d", step, got, length)
		}
		want := 0.0
		if oldestSeconds >= 0 {
			want = float64(at(oldestSeconds).Unix())
		}
		if got := testutil.ToFloat64(oldestGauge); got != want {
			t.Errorf("%s: oldest timestamp gauge = %v, want %v", step, got, want)
		}
	}

	q := NewCleanupQueue(100, 10*time.Minute)
	q.Add("/buckets/b1/folder2", "i2", at(2))
	expect("queue not exported yet", 0, -1)

	q.exportTo(lengthGauge, oldestGauge)
	expect("export of a queue in use", 1, 2)

	// A queue without gauges leaves them alone
	other := NewCleanupQueue(100, 10*time.Minute)
	other.Add("/buckets/b1/other", "o1", at(0))
	other.Clear()
	expect("change to another queue", 1, 2)

	q.Add("/buckets/b1/folder1", "i1", at(1))
	expect("out-of-order add", 2, 1)

	// A newer event for a queued folder moves it to the back
	q.Add("/buckets/b1/folder1", "i1-new", at(3))
	expect("re-add of the oldest", 2, 2)

	q.Remove("/buckets/b1/folder2")
	expect("remove", 1, 3)

	q.Add("/buckets/b1/folder3", "i3", at(4))
	expect("add of the newest", 2, 3)
	if _, _, ok := q.PopOlderThan(time.Minute); !ok {
		t.Fatal("expected PopOlderThan to return the oldest folder")
	}
	expect("pop older than", 1, 4)

	q.Pop()
	expect("pop of the last folder", 0, -1)

	q.Add("/buckets/b1/folder4", "i4", at(5))
	q.Add("/buckets/b1/folder5", "i5", at(6))
	expect("refill", 2, 5)
	q.Clear()
	expect("clear", 0, -1)
}

func TestCleanupQueue_Add(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	// Add first item
	if !q.Add("/buckets/b1/folder1", "item1", now) {
		t.Error("expected Add to return true for new item")
	}
	if q.Len() != 1 {
		t.Errorf("expected len 1, got %d", q.Len())
	}

	// Add second item with later time
	if !q.Add("/buckets/b1/folder2", "item2", now.Add(1*time.Second)) {
		t.Error("expected Add to return true for new item")
	}
	if q.Len() != 2 {
		t.Errorf("expected len 2, got %d", q.Len())
	}

	// Add duplicate with newer time - should update and reposition
	if q.Add("/buckets/b1/folder1", "item1-updated", now.Add(2*time.Second)) {
		t.Error("expected Add to return false for existing item")
	}
	if q.Len() != 2 {
		t.Errorf("expected len 2 after duplicate, got %d", q.Len())
	}

	// folder1 should now be at the back (newer time) - verify by popping
	folder1, triggered1, _ := q.Pop()
	folder2, triggered2, _ := q.Pop()
	if folder1 != "/buckets/b1/folder2" || folder2 != "/buckets/b1/folder1" {
		t.Errorf("expected folder1 to be moved to back, got %s, %s", folder1, folder2)
	}
	if triggered1 != "item2" || triggered2 != "item1-updated" {
		t.Errorf("triggeredBy mismatch: got %s, %s", triggered1, triggered2)
	}
}

func TestCleanupQueue_Add_OutOfOrder(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	baseTime := time.Now()

	// Add items out of order
	q.Add("/buckets/b1/folder3", "f3", baseTime.Add(3*time.Second))
	q.Add("/buckets/b1/folder1", "f1", baseTime.Add(1*time.Second))
	q.Add("/buckets/b1/folder2", "f2", baseTime.Add(2*time.Second))

	// Items should be in time order (oldest first) - verify by popping
	expected := []struct {
		folder string
		item   string
	}{
		{"/buckets/b1/folder1", "f1"},
		{"/buckets/b1/folder2", "f2"},
		{"/buckets/b1/folder3", "f3"},
	}
	for i, exp := range expected {
		folder, item, ok := q.Pop()
		if !ok || folder != exp.folder || item != exp.item {
			t.Errorf("at index %d: expected %s by %s, got %s by %s", i, exp.folder, exp.item, folder, item)
		}
	}
}

func TestCleanupQueue_Add_DuplicateWithOlderTime(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	baseTime := time.Now()

	// Add folder at t=5
	q.Add("/buckets/b1/folder1", "t5", baseTime.Add(5*time.Second))

	// Try to add same folder with older time - should NOT update
	q.Add("/buckets/b1/folder1", "t2", baseTime.Add(2*time.Second))

	// Time and triggeredBy should remain at t=5
	_, triggered, queueTime, _ := q.Peek()
	if queueTime != baseTime.Add(5*time.Second) || triggered != "t5" {
		t.Errorf("expected time to remain unchanged, got %v and %s", queueTime, triggered)
	}
}

func TestCleanupQueue_Remove(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	q.Add("/buckets/b1/folder1", "i1", now)
	q.Add("/buckets/b1/folder2", "i2", now.Add(1*time.Second))
	q.Add("/buckets/b1/folder3", "i3", now.Add(2*time.Second))

	// Remove middle item
	if !q.Remove("/buckets/b1/folder2") {
		t.Error("expected Remove to return true for existing item")
	}
	if q.Len() != 2 {
		t.Errorf("expected len 2, got %d", q.Len())
	}
	if q.Contains("/buckets/b1/folder2") {
		t.Error("removed item should not be in queue")
	}

	// Remove non-existent item
	if q.Remove("/buckets/b1/nonexistent") {
		t.Error("expected Remove to return false for non-existent item")
	}

	// Verify order is preserved by popping
	folder1, _, _ := q.Pop()
	folder3, _, _ := q.Pop()
	if folder1 != "/buckets/b1/folder1" || folder3 != "/buckets/b1/folder3" {
		t.Errorf("unexpected order: %s, %s", folder1, folder3)
	}
}

func TestCleanupQueue_Pop(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	// Pop from empty queue
	folder, item, ok := q.Pop()
	if ok {
		t.Error("expected Pop to return false for empty queue")
	}
	if folder != "" || item != "" {
		t.Errorf("expected empty results, got %s by %s", folder, item)
	}

	// Add items and pop in order
	q.Add("/buckets/b1/folder1", "i1", now)
	q.Add("/buckets/b1/folder2", "i2", now.Add(1*time.Second))
	q.Add("/buckets/b1/folder3", "i3", now.Add(2*time.Second))

	folder, _, ok = q.Pop()
	if !ok || folder != "/buckets/b1/folder1" {
		t.Errorf("expected folder1, got %s (ok=%v)", folder, ok)
	}

	folder, _, ok = q.Pop()
	if !ok || folder != "/buckets/b1/folder2" {
		t.Errorf("expected folder2, got %s (ok=%v)", folder, ok)
	}

	folder, _, ok = q.Pop()
	if !ok || folder != "/buckets/b1/folder3" {
		t.Errorf("expected folder3, got %s (ok=%v)", folder, ok)
	}

	// Queue should be empty now
	if q.Len() != 0 {
		t.Errorf("expected empty queue, got len %d", q.Len())
	}
}

func TestCleanupQueue_Peek(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	// Peek empty queue
	folder, item, _, ok := q.Peek()
	if ok {
		t.Error("expected Peek to return false for empty queue")
	}

	// Add item and peek
	q.Add("/buckets/b1/folder1", "i1", now)
	folder, item, queueTime, ok := q.Peek()
	if !ok || folder != "/buckets/b1/folder1" || item != "i1" {
		t.Errorf("expected folder1 by i1, got %s by %s (ok=%v)", folder, item, ok)
	}
	if queueTime != now {
		t.Errorf("expected queue time %v, got %v", now, queueTime)
	}

	// Peek should not remove item
	if q.Len() != 1 {
		t.Errorf("Peek should not remove item, len=%d", q.Len())
	}
}

func TestCleanupQueue_Contains(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	q.Add("/buckets/b1/folder1", "i1", now)

	if !q.Contains("/buckets/b1/folder1") {
		t.Error("expected Contains to return true")
	}
	if q.Contains("/buckets/b1/folder2") {
		t.Error("expected Contains to return false for non-existent")
	}
}

func TestCleanupQueue_ShouldProcess_MaxSize(t *testing.T) {
	q := NewCleanupQueue(3, 10*time.Minute)
	now := time.Now()

	// Empty queue
	if q.ShouldProcess() {
		t.Error("empty queue should not need processing")
	}

	// Add items below max
	q.Add("/buckets/b1/folder1", "i1", now)
	q.Add("/buckets/b1/folder2", "i2", now.Add(1*time.Second))
	if q.ShouldProcess() {
		t.Error("queue below max should not need processing")
	}

	// Add item to reach max
	q.Add("/buckets/b1/folder3", "i3", now.Add(2*time.Second))
	if !q.ShouldProcess() {
		t.Error("queue at max should need processing")
	}
}

func TestCleanupQueue_ShouldProcess_MaxAge(t *testing.T) {
	q := NewCleanupQueue(100, 100*time.Millisecond) // Short max age for testing

	// Add item with old event time
	oldTime := time.Now().Add(-1 * time.Second) // 1 second ago
	q.Add("/buckets/b1/folder1", "i1", oldTime)

	// Item is older than maxAge, should need processing
	if !q.ShouldProcess() {
		t.Error("old item should trigger processing")
	}

	// Clear and add fresh item
	q.Clear()
	q.Add("/buckets/b1/folder2", "i2", time.Now())

	// Fresh item should not trigger processing
	if q.ShouldProcess() {
		t.Error("fresh item should not trigger processing")
	}
}

func TestCleanupQueue_Clear(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	now := time.Now()

	q.Add("/buckets/b1/folder1", "i1", now)
	q.Add("/buckets/b1/folder2", "i2", now.Add(1*time.Second))
	q.Add("/buckets/b1/folder3", "i3", now.Add(2*time.Second))

	q.Clear()

	if q.Len() != 0 {
		t.Errorf("expected empty queue after Clear, got len %d", q.Len())
	}
	if q.Contains("/buckets/b1/folder1") {
		t.Error("queue should not contain items after Clear")
	}
}

func TestCleanupQueue_OldestAge(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)

	// Empty queue
	if q.OldestAge() != 0 {
		t.Error("empty queue should have zero oldest age")
	}

	// Add item with time in the past
	oldTime := time.Now().Add(-5 * time.Minute)
	q.Add("/buckets/b1/folder1", "i1", oldTime)

	// Age should be approximately 5 minutes
	age := q.OldestAge()
	if age < 4*time.Minute || age > 6*time.Minute {
		t.Errorf("expected ~5m age, got %v", age)
	}
}

func TestCleanupQueue_TimeOrder(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	baseTime := time.Now()

	// Add items in order
	items := []string{
		"/buckets/b1/a",
		"/buckets/b1/b",
		"/buckets/b1/c",
		"/buckets/b1/d",
		"/buckets/b1/e",
	}
	for i, item := range items {
		q.Add(item, "i", baseTime.Add(time.Duration(i)*time.Second))
	}

	// Pop should return in time order
	for i, expected := range items {
		got, _, ok := q.Pop()
		if !ok {
			t.Errorf("Pop %d: expected item, got empty", i)
		}
		if got != expected {
			t.Errorf("Pop %d: expected %s, got %s", i, expected, got)
		}
	}
}

func TestCleanupQueue_DuplicateWithNewerTime(t *testing.T) {
	q := NewCleanupQueue(100, 10*time.Minute)
	baseTime := time.Now()

	// Add items
	q.Add("/buckets/b1/folder1", "i1", baseTime)
	q.Add("/buckets/b1/folder2", "i2", baseTime.Add(1*time.Second))
	q.Add("/buckets/b1/folder3", "i3", baseTime.Add(2*time.Second))

	// Add duplicate with newer time - should update and reposition
	q.Add("/buckets/b1/folder1", "i1-new", baseTime.Add(3*time.Second))

	// folder1 should now be at the back (newest time) - verify by popping
	expected := []string{"/buckets/b1/folder2", "/buckets/b1/folder3", "/buckets/b1/folder1"}
	for i, exp := range expected {
		folder, _, ok := q.Pop()
		if !ok || folder != exp {
			t.Errorf("at index %d: expected %s, got %s", i, exp, folder)
		}
	}
}

func TestCleanupQueue_Concurrent(t *testing.T) {
	q := NewCleanupQueue(1000, 10*time.Minute)
	done := make(chan bool)
	now := time.Now()

	// Concurrent adds
	go func() {
		for i := 0; i < 100; i++ {
			q.Add("/buckets/b1/folder"+string(rune('A'+i%26)), "item", now.Add(time.Duration(i)*time.Millisecond))
		}
		done <- true
	}()

	// Concurrent removes
	go func() {
		for i := 0; i < 50; i++ {
			q.Remove("/buckets/b1/folder" + string(rune('A'+i%26)))
		}
		done <- true
	}()

	// Concurrent pops
	go func() {
		for i := 0; i < 30; i++ {
			q.Pop()
		}
		done <- true
	}()

	// Concurrent reads
	go func() {
		for i := 0; i < 100; i++ {
			q.Len()
			q.Contains("/buckets/b1/folderA")
			q.ShouldProcess()
		}
		done <- true
	}()

	// Wait for all goroutines
	for i := 0; i < 4; i++ {
		<-done
	}

	// Just verify no panic occurred and queue is in consistent state
	_ = q.Len()
}

// expectedItem is one folder the queue should hold; seq is the order in which its
// current time was set.
type expectedItem struct {
	folder      string
	triggeredBy string
	queueTime   time.Time
	seq         int
}

// fillOutOfOrder adds one folder per entry of slots (its time, in minutes), then moves
// some later, offers some an earlier or an equal time, and removes some. It returns
// the queue and what it should pop, in order.
func fillOutOfOrder(t *testing.T, now time.Time, slots []int) (*CleanupQueue, []*expectedItem) {
	t.Helper()
	slotTime := func(slot int) time.Time {
		return now.Add(time.Duration(slot-200)*time.Minute + 30*time.Second)
	}

	q := NewCleanupQueue(100, 10*time.Minute)
	items := make([]*expectedItem, 0, len(slots))
	seq := 0
	for i, slot := range slots {
		item := &expectedItem{folder: fmt.Sprintf("/buckets/b1/folder%d", i), triggeredBy: "first", queueTime: slotTime(slot), seq: seq}
		seq++
		if !q.Add(item.folder, item.triggeredBy, item.queueTime) {
			t.Fatalf("expected Add to return true for new folder %s", item.folder)
		}
		items = append(items, item)
	}

	for i, slot := range slots {
		item := items[i]
		isNew := false
		switch i % 4 {
		case 0:
			// A later time moves the folder behind those already at that time
			item.triggeredBy, item.queueTime, item.seq = "later", slotTime(slot+1+i%50), seq
			seq++
			isNew = q.Add(item.folder, item.triggeredBy, item.queueTime)
		case 1:
			// An earlier time is ignored
			isNew = q.Add(item.folder, "earlier", slotTime(slot-1-i%50))
		case 2:
			// The same time is ignored too: the folder keeps its place among the ties
			isNew = q.Add(item.folder, "same", slotTime(slot))
		}
		if isNew {
			t.Fatalf("expected Add to return false for existing folder %s", item.folder)
		}
	}

	var kept []*expectedItem
	for i, item := range items {
		if i%7 != 3 {
			kept = append(kept, item)
			continue
		}
		if !q.Remove(item.folder) || q.Contains(item.folder) {
			t.Fatalf("expected %s to be removed", item.folder)
		}
	}

	sort.Slice(kept, func(i, j int) bool {
		if !kept[i].queueTime.Equal(kept[j].queueTime) {
			return kept[i].queueTime.Before(kept[j].queueTime)
		}
		return kept[i].seq < kept[j].seq
	})
	if q.Len() != len(kept) {
		t.Fatalf("expected len %d, got %d", len(kept), q.Len())
	}
	return q, kept
}

func TestCleanupQueue_OutOfOrderWithTies(t *testing.T) {
	const folders, slots = 2000, 200

	// Ten folders share each time; ties must come out in the order they were added
	shuffled := make([]int, folders)
	descending := make([]int, folders)
	for i := 0; i < folders; i++ {
		shuffled[i] = i % slots
		descending[i] = slots - 1 - i*slots/folders
	}
	rand.New(rand.NewSource(1)).Shuffle(folders, func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})

	popRest := func(t *testing.T, q *CleanupQueue, want []*expectedItem) {
		t.Helper()
		for i, exp := range want {
			folder, triggeredBy, ok := q.Pop()
			if !ok || folder != exp.folder || triggeredBy != exp.triggeredBy {
				t.Fatalf("Pop %d: expected %s by %s, got %s by %s (ok=%v)", i, exp.folder, exp.triggeredBy, folder, triggeredBy, ok)
			}
		}
		if folder, _, ok := q.Pop(); ok {
			t.Fatalf("expected empty queue, popped %s", folder)
		}
	}

	for name, order := range map[string][]int{"shuffled": shuffled, "descending": descending} {
		t.Run(name+"/Pop", func(t *testing.T) {
			q, want := fillOutOfOrder(t, time.Now(), order)
			popRest(t, q, want)
		})

		t.Run(name+"/PopOlderThan", func(t *testing.T) {
			now := time.Now()
			q, want := fillOutOfOrder(t, now, order)

			// No time is within 30s of the limit, so the test cannot run across it
			minAge := 100 * time.Minute
			old := 0
			for old < len(want) && now.Sub(want[old].queueTime) > minAge {
				old++
			}
			if old == 0 || old == len(want) {
				t.Fatalf("expected the limit to split the queue, got %d of %d", old, len(want))
			}

			for i, exp := range want[:old] {
				folder, triggeredBy, ok := q.PopOlderThan(minAge)
				if !ok || folder != exp.folder || triggeredBy != exp.triggeredBy {
					t.Fatalf("PopOlderThan %d: expected %s by %s, got %s by %s (ok=%v)", i, exp.folder, exp.triggeredBy, folder, triggeredBy, ok)
				}
			}
			if folder, _, ok := q.PopOlderThan(minAge); ok {
				t.Fatalf("expected PopOlderThan to stop at %s, popped %s", want[old].folder, folder)
			}
			if folder, _, queueTime, ok := q.Peek(); !ok || folder != want[old].folder || !queueTime.Equal(want[old].queueTime) {
				t.Fatalf("expected %s to stay at the front, got %s (ok=%v)", want[old].folder, folder, ok)
			}
			popRest(t, q, want[old:])
		})
	}
}

// BenchmarkCleanupQueue_AddOutOfOrder adds events older than most of a queue that
// already holds 100,000 folders, as a subscription far behind the others does.
func BenchmarkCleanupQueue_AddOutOfOrder(b *testing.B) {
	const queued, oldest = 100000, 10000
	base := time.Now()
	folders := make([]string, queued)
	for i := range folders {
		folders[i] = fmt.Sprintf("/buckets/b1/folder%d", i)
	}
	fill := func() *CleanupQueue {
		q := NewCleanupQueue(DefaultQueueMaxSize, DefaultQueueMaxAge)
		for i, folder := range folders {
			q.Add(folder, "item", base.Add(time.Duration(i)*time.Millisecond))
		}
		return q
	}

	// A folder not queued yet, removed again so that the queue keeps its size
	b.Run("new", func(b *testing.B) {
		q := fill()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q.Add("/buckets/b1/late", "item", base.Add(time.Duration(i%oldest)*time.Millisecond))
			q.Remove("/buckets/b1/late")
		}
	})

	// A queued folder whose time moves later by too little to change its place
	b.Run("update", func(b *testing.B) {
		q := fill()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			n := i % oldest
			q.Add(folders[n], "item", base.Add(time.Duration(n)*time.Millisecond+time.Duration(i/oldest+1)*time.Nanosecond))
		}
	})
}
