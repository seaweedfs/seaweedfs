package buffered_queue

import (
	"sync"
	"testing"
	"time"
)

func TestEnqueueConcurrentCloseDrainsAcceptedItem(t *testing.T) {
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for trial := 0; trial < 1000; trial++ {
		q := NewBufferedQueue[int](2)
		start := make(chan struct{})
		var enqueueErr error
		var received []int
		var workers sync.WaitGroup
		workers.Add(3)
		go func() {
			defer workers.Done()
			<-start
			enqueueErr = q.Enqueue(42)
		}()
		go func() {
			defer workers.Done()
			<-start
			q.CloseInput()
		}()
		go func() {
			defer workers.Done()
			<-start
			for item, ok := q.Dequeue(); ok; item, ok = q.Dequeue() {
				received = append(received, item)
			}
		}()
		done := make(chan struct{})
		go func() { workers.Wait(); close(done) }()
		close(start)
		select {
		case <-done:
		case <-deadline.C:
			t.Fatalf("trial %d: enqueue, close, or drain did not finish", trial)
		}
		// Once the consumer observes closure, every successful enqueue must
		// already have been drained. No item may be accepted after it exits.
		if enqueueErr == nil {
			if len(received) != 1 || received[0] != 42 {
				t.Fatalf("trial %d: successful enqueue was not drained: %v", trial, received)
			}
		} else if len(received) != 0 {
			t.Fatalf("trial %d: rejected enqueue was consumed: %v", trial, received)
		}
		if size := q.Size(); size != 0 {
			t.Fatalf("trial %d: closed queue retained %d items after drain", trial, size)
		}
	}
}

func TestQueueCloseOrdering(t *testing.T) {
	t.Run("enqueue_before_close", func(t *testing.T) {
		q := NewBufferedQueue[int](2)
		if err := q.Enqueue(42); err != nil {
			t.Fatal(err)
		}
		q.CloseInput()
		if got, ok := q.Dequeue(); !ok || got != 42 {
			t.Fatalf("drain got %v,%v", got, ok)
		}
		if _, ok := q.Dequeue(); ok {
			t.Fatal("queue not drained")
		}
	})
	t.Run("close_before_enqueue", func(t *testing.T) {
		q := NewBufferedQueue[int](2)
		q.CloseInput()
		if err := q.Enqueue(42); err == nil {
			t.Fatal("closed queue accepted item")
		}
		if _, ok := q.Dequeue(); ok {
			t.Fatal("closed queue yielded item")
		}
	})
}
