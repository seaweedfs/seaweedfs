package sub_coordinator

import (
	"context"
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
