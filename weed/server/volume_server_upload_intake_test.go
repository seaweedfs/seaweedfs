package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func enterAsync(in *uploadIntake, ctx context.Context) <-chan *uploadIntakeTicket {
	ch := make(chan *uploadIntakeTicket, 1)
	go func() { ch <- in.enter(ctx, 30*time.Second) }()
	return ch
}

func waitForWaiters(t *testing.T, in *uploadIntake, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		in.mu.Lock()
		w := len(in.waiters)
		in.mu.Unlock()
		if w == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiters = %d, want %d", w, n)
		}
		time.Sleep(time.Millisecond)
	}
}

func fullIntake(t *testing.T) (*uploadIntake, []*uploadIntakeTicket) {
	in := newUploadIntake()
	var tickets []*uploadIntakeTicket
	for range uploadIntakeMinWindow {
		tickets = append(tickets, in.enter(context.Background(), uploadIntakeMaxWait))
	}
	return in, tickets
}

func TestUploadIntakeLetsUploadsInInOrder(t *testing.T) {
	in, tickets := fullIntake(t)
	first := enterAsync(in, context.Background())
	waitForWaiters(t, in, 1)
	second := enterAsync(in, context.Background())
	waitForWaiters(t, in, 2)
	select {
	case <-first:
		t.Fatal("an upload past the window was let in")
	default:
	}
	tickets[0].done()
	a := <-first
	select {
	case <-second:
		t.Fatal("the later upload was let in first")
	default:
	}
	tickets[1].done()
	b := <-second
	a.done()
	b.done()
	if in.admitted != 0 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d after all done", in.admitted, len(in.waiters))
	}
}

func TestUploadIntakeGrowsWhenWritesRunDry(t *testing.T) {
	in, tickets := fullIntake(t)
	waiter := enterAsync(in, context.Background())
	waitForWaiters(t, in, 1)
	// The body took longer to arrive than its write, and the write left
	// nothing to write while an upload waits: the link is slower than the disk.
	tickets[0].admittedAt = time.Now().Add(-time.Second)
	tickets[0].bodyRead()
	tickets[0].done()
	if in.window != uploadIntakeMinWindow+1 {
		t.Fatalf("window = %d, want %d", in.window, uploadIntakeMinWindow+1)
	}
	(<-waiter).done()
	tickets[1].done()
}

func TestUploadIntakeShrinksWhenBodiesWaitToBeWritten(t *testing.T) {
	in := newUploadIntake()
	in.window = 4
	tk := in.enter(context.Background(), uploadIntakeMaxWait)
	tk.bodyRead()
	tk.readAt = time.Now().Add(-time.Second)
	tk.admittedAt = tk.readAt
	tk.done()
	if in.window != 3 {
		t.Fatalf("window = %d after a body waited to be written, want 3", in.window)
	}
}

func TestUploadIntakeLetsAnUploadInAfterTheWait(t *testing.T) {
	in, tickets := fullIntake(t)
	late := in.enter(context.Background(), 20*time.Millisecond)
	if in.admitted != uploadIntakeMinWindow+1 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d, want %d and 0", in.admitted, len(in.waiters), uploadIntakeMinWindow+1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := enterAsync(in, ctx)
	waitForWaiters(t, in, 1)
	cancel()
	(<-cancelled).done()
	late.done()
	for _, tk := range tickets {
		tk.done()
	}
	if in.admitted != 0 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d after all done", in.admitted, len(in.waiters))
	}
}

func TestUploadIntakeNilTicket(t *testing.T) {
	var tk *uploadIntakeTicket
	tk.bodyRead()
	tk.done()
}

func TestUploadIntakeOnlyGatesClientsThatWait(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/1,01637037d6", nil)
	if (&VolumeServer{}).enterUploadIntake(context.Background(), r, 1) != nil {
		t.Fatal("an upload that sends its body at once was gated")
	}
	r.Header.Set("Expect", "100-continue")
	if (&VolumeServer{concurrentUploadLimit: 1 << 20}).enterUploadIntake(context.Background(), r, 1) != nil {
		t.Fatal("an upload was gated under an upload limit")
	}
}
