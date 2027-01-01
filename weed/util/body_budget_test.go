package util

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
)

func budgetedRequest(ctx context.Context, body io.Reader, declared int64) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", body).WithContext(ctx)
	r.ContentLength = declared
	return r
}

func readAs(ctx context.Context, b *BodyBudget, client string, size int) (*BudgetedBody, error) {
	r := budgetedRequest(ctx, bytes.NewReader(make([]byte, size)), int64(size))
	body := b.Wrap(httptest.NewRecorder(), r, client)
	_, err := io.ReadAll(r.Body)
	return body, err
}

func TestBodyBudgetCountsOnlyWhatArrived(t *testing.T) {
	ended, end := context.WithCancel(t.Context())
	end()
	b := NewBodyBudget(100, 50)
	for range 20 {
		sent, sender := io.Pipe()
		go sender.Write([]byte("1"))
		r := budgetedRequest(ended, sent, 50)
		body := b.Wrap(httptest.NewRecorder(), r, "slow")
		defer body.Release()
		if _, err := r.Body.Read(make([]byte, 50)); err != nil {
			break // the slow client has its part
		}
	}
	if body, err := readAs(ended, b, "other", 50); err != nil {
		t.Fatalf("beside %d bytes of slow bodies: %v", b.inUse, err)
	} else {
		body.Release()
	}
}

// A context that has ended makes a body without room fail instead of wait.
func TestBodyBudgetLeavesRoomForOtherClients(t *testing.T) {
	ended, end := context.WithCancel(t.Context())
	end()
	b := NewBodyBudget(100, 25)
	first, err := readAs(ended, b, "a", 25)
	if err != nil {
		t.Fatal(err)
	}
	if over, err := readAs(ended, b, "a", 1); err == nil || !over.TimedOut() {
		t.Fatalf("a client got more than its part: %v", err)
	}
	other, err := readAs(ended, b, "b", 25)
	if err != nil {
		t.Fatalf("another client: %v", err)
	}
	first.Checked()
	again, err := readAs(ended, b, "a", 25)
	if err != nil {
		t.Fatalf("after the first request was checked: %v", err)
	}
	again.Checked()
	last, err := readAs(ended, b, "a", 25)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAs(ended, b, "c", 1); err == nil {
		t.Fatal("more than the budget was read")
	}
	for _, body := range []*BudgetedBody{first, other, again, last} {
		body.Release()
	}
	if b.inUse != 0 || len(b.unchecked) != 0 {
		t.Fatalf("%d bytes and %v are left", b.inUse, b.unchecked)
	}
}

// A client may send a body over its part, one at a time, and it counts whole.
func TestBodyBudgetCountsABodyOverThePartOfItsClient(t *testing.T) {
	ended, end := context.WithCancel(t.Context())
	end()
	b := NewBodyBudget(100, 80)
	first, err := readAs(ended, b, "a", 80)
	if err != nil {
		t.Fatal(err)
	}
	for _, client := range []string{"a", "b"} {
		if _, err := readAs(ended, b, client, 80); err == nil {
			t.Fatalf("client %s got 80 bytes beside %d of 100", client, b.inUse)
		}
	}
	first.Release()
	again, err := readAs(ended, b, "a", 80)
	if err != nil {
		t.Fatal(err)
	}
	again.Release()
}

func TestBodyBudgetReadsManyBodiesAByteAtATime(t *testing.T) {
	b := NewBodyBudget(16, 8)
	var readers sync.WaitGroup
	for i := range 64 {
		readers.Go(func() {
			r := budgetedRequest(t.Context(), iotest.OneByteReader(strings.NewReader("12345678")), 8)
			body := b.Wrap(httptest.NewRecorder(), r, string(rune('a'+i%4)))
			defer body.Release()
			if data, err := io.ReadAll(r.Body); err != nil || len(data) != 8 {
				t.Errorf("read %q: %v", data, err)
			}
		})
	}
	readers.Wait()
	if b.inUse != 0 || len(b.unchecked) != 0 {
		t.Fatalf("%d bytes and %v are left", b.inUse, b.unchecked)
	}
}

// The sender stays connected and sends nothing more.
func TestBodyBudgetEndsABodyThatDoesNotArrive(t *testing.T) {
	b := NewBodyBudget(100, 50)
	b.readGrace = 1
	timedOut := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := b.Wrap(w, r, "a")
		defer body.Release()
		_, _ = io.ReadAll(r.Body)
		timedOut <- body.TimedOut()
	}))
	defer server.Close()
	sent, sender := io.Pipe()
	defer sender.Close()
	go func() {
		if resp, err := http.Post(server.URL, "application/json", sent); err == nil {
			resp.Body.Close()
		}
	}()
	if !<-timedOut {
		t.Fatal("the body ended without a timeout")
	}
}
