package sub_coordinator

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestWaitUntilAckedWakesOnTheAck(t *testing.T) {
	imt := NewInflightMessageTracker(4)
	if !imt.WaitUntilAcked(context.Background(), []byte("k"), time.Second) {
		t.Fatal("a key with nothing in flight should not wait")
	}

	imt.EnflightMessage([]byte("k"), 10)
	imt.EnflightMessage([]byte("other"), 11)
	start := time.Now()
	go func() {
		time.Sleep(20 * time.Millisecond)
		imt.AcknowledgeMessage([]byte("other"), 11) // a different key does not release k
		time.Sleep(20 * time.Millisecond)
		imt.AcknowledgeMessage([]byte("k"), 10)
	}()
	if !imt.WaitUntilAcked(context.Background(), []byte("k"), 5*time.Second) {
		t.Fatal("the ack did not release the wait")
	}
	if waited := time.Since(start); waited < 40*time.Millisecond || waited > time.Second {
		t.Fatalf("waited %v, want about the 40ms until k was acked", waited)
	}
}

func TestWaitUntilAckedEnds(t *testing.T) {
	imt := NewInflightMessageTracker(4)
	imt.EnflightMessage([]byte("k"), 10)

	if imt.WaitUntilAcked(context.Background(), []byte("k"), 30*time.Millisecond) {
		t.Fatal("an unacked key reported acked after the timeout")
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	if imt.WaitUntilAcked(ctx, []byte("k"), 5*time.Second) {
		t.Fatal("an unacked key reported acked after ctx ended")
	}

	// a mismatched ack leaves the key in flight
	imt.AcknowledgeMessage([]byte("k"), 9)
	if imt.WaitUntilAcked(context.Background(), []byte("k"), 30*time.Millisecond) {
		t.Fatal("an ack for another timestamp released the key")
	}

	go func() { time.Sleep(20 * time.Millisecond); imt.Cleanup() }()
	if !imt.WaitUntilAcked(context.Background(), []byte("k"), 5*time.Second) {
		t.Fatal("Cleanup did not release the wait")
	}
}

func TestGetOldestAckedTimestampConcurrent(t *testing.T) {
	imt := NewInflightMessageTracker(8)
	const count = 200

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var prev int64
		for i := 0; i < count*4; i++ {
			ts := imt.GetOldestAckedTimestamp()
			if ts < prev {
				t.Errorf("oldest acked timestamp moved backward: %d -> %d", prev, ts)
				return
			}
			prev = ts
		}
	}()

	for i := 1; i <= count; i++ {
		key := []byte(fmt.Sprintf("k-%d", i))
		ts := int64(i * 10)
		imt.EnflightMessage(key, ts)
		imt.AcknowledgeMessage(key, ts)
	}
	wg.Wait()

	if got, want := imt.GetOldestAckedTimestamp(), int64(count*10); got != want {
		t.Fatalf("GetOldestAckedTimestamp() = %d, want %d", got, want)
	}
}

func TestRingBufferZeroCapacityDoesNotPanic(t *testing.T) {
	for _, cap := range []int{0, -5} {
		rb := NewRingBuffer(cap)
		rb.EnflightTimestamp(10)
		rb.EnflightTimestamp(20)
		rb.AckTimestamp(10)
		rb.AckTimestamp(20)
		if got := rb.OldestAckedTimestamp(); got != 20 {
			t.Fatalf("NewRingBuffer(%d): OldestAckedTimestamp() = %d, want 20", cap, got)
		}
		if rb.size != 0 {
			t.Fatalf("NewRingBuffer(%d): size = %d, want 0", cap, rb.size)
		}
	}
}

func TestRingBufferDuplicateAndUnknownTimestamps(t *testing.T) {
	t.Run("duplicate timestamps drained consecutively", func(t *testing.T) {
		rb := NewRingBuffer(4)
		rb.EnflightTimestamp(100)
		rb.EnflightTimestamp(100)
		rb.AckTimestamp(100)
		if rb.size != 1 {
			t.Fatalf("size after first ack = %d, want 1", rb.size)
		}
		rb.AckTimestamp(100)
		if rb.size != 0 {
			t.Fatalf("size after second ack = %d, want 0", rb.size)
		}
		if got := rb.OldestAckedTimestamp(); got != 100 {
			t.Fatalf("OldestAckedTimestamp() = %d, want 100", got)
		}
	})

	t.Run("out-of-order acks with duplicate timestamps", func(t *testing.T) {
		rb := NewRingBuffer(4)
		rb.EnflightTimestamp(50)
		rb.EnflightTimestamp(100)
		rb.EnflightTimestamp(100)
		rb.EnflightTimestamp(200)

		rb.AckTimestamp(100)
		rb.AckTimestamp(100)
		rb.AckTimestamp(200)
		if got := rb.OldestAckedTimestamp(); got != 0 {
			t.Fatalf("OldestAckedTimestamp() before head ack = %d, want 0", got)
		}

		rb.AckTimestamp(50)
		if got := rb.OldestAckedTimestamp(); got != 200 {
			t.Fatalf("OldestAckedTimestamp() after head ack = %d, want 200", got)
		}
		if rb.size != 0 {
			t.Fatalf("size after draining all = %d, want 0", rb.size)
		}
	})

	t.Run("unknown timestamps do not corrupt inflight slots", func(t *testing.T) {
		rb := NewRingBuffer(2)
		rb.AckTimestamp(42) // empty buffer must be a no-op
		if rb.size != 0 || rb.OldestAckedTimestamp() != 0 {
			t.Fatalf("empty ack mutated buffer: size=%d oldest=%d", rb.size, rb.OldestAckedTimestamp())
		}

		rb.EnflightTimestamp(10)
		rb.EnflightTimestamp(30)
		rb.AckTimestamp(5)  // smaller than all
		rb.AckTimestamp(20) // between existing entries
		rb.AckTimestamp(40) // larger than all
		if rb.size != 2 || rb.OldestAckedTimestamp() != 0 {
			t.Fatalf("unknown acks mutated buffer: size=%d oldest=%d", rb.size, rb.OldestAckedTimestamp())
		}

		rb.AckTimestamp(10)
		if got := rb.OldestAckedTimestamp(); got != 10 {
			t.Fatalf("OldestAckedTimestamp() = %d, want 10", got)
		}
		if rb.size != 1 {
			t.Fatalf("size = %d, want 1", rb.size)
		}
		rb.AckTimestamp(30)
		if got := rb.OldestAckedTimestamp(); got != 30 {
			t.Fatalf("OldestAckedTimestamp() = %d, want 30", got)
		}
		if rb.size != 0 {
			t.Fatalf("size = %d, want 0", rb.size)
		}
	})

	t.Run("wrap-around resets drained ack flags", func(t *testing.T) {
		rb := NewRingBuffer(2)
		for i := int64(1); i <= 10; i++ {
			rb.EnflightTimestamp(i * 10)
			rb.AckTimestamp(i * 10)
			if rb.size != 0 {
				t.Fatalf("step %d: size = %d, want 0", i, rb.size)
			}
			if got := rb.OldestAckedTimestamp(); got != i*10 {
				t.Fatalf("step %d: OldestAckedTimestamp() = %d, want %d", i, got, i*10)
			}
			for j, slot := range rb.buffer {
				if slot.Acked {
					t.Fatalf("step %d: drained slot %d still marked Acked", i, j)
				}
			}
		}
	})
}

func TestAcksAfterBackwardSeek(t *testing.T) {
	for _, capacity := range []int{1, 2, 8} {
		imt := NewInflightMessageTracker(capacity)
		imt.EnflightMessage([]byte("a"), 30)
		// a seek back resends older messages while a is still in flight
		imt.EnflightMessage([]byte("b"), 10)
		imt.EnflightMessage([]byte("c"), 20)

		imt.AcknowledgeMessage([]byte("c"), 20)
		imt.AcknowledgeMessage([]byte("b"), 10)
		if got := imt.GetOldestAckedTimestamp(); got != 0 {
			t.Fatalf("capacity %d: watermark = %d before the first message was acked, want 0", capacity, got)
		}
		imt.AcknowledgeMessage([]byte("a"), 30)
		if got := imt.GetOldestAckedTimestamp(); got != 30 {
			t.Fatalf("capacity %d: watermark = %d, want 30", capacity, got)
		}
		if size := imt.timestamps.size; size != 0 {
			t.Fatalf("capacity %d: size = %d after every ack, want 0", capacity, size)
		}
	}
}

func TestLateAckOfReplacedMessage(t *testing.T) {
	imt := NewInflightMessageTracker(4)
	imt.EnflightMessage([]byte("k"), 10)
	// the wait for k timed out, so the next message with the key went out too
	imt.EnflightMessage([]byte("k"), 20)

	imt.AcknowledgeMessage([]byte("k"), 10)
	if !imt.IsInflight([]byte("k")) {
		t.Fatal("the late ack released the newer message")
	}
	if got := imt.GetOldestAckedTimestamp(); got != 10 {
		t.Fatalf("watermark after the late ack = %d, want 10", got)
	}
	imt.AcknowledgeMessage([]byte("k"), 20)
	if got := imt.GetOldestAckedTimestamp(); got != 20 {
		t.Fatalf("watermark = %d, want 20", got)
	}
}
