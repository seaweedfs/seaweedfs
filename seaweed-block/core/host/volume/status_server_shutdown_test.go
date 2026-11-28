package volume

import (
	"context"
	"runtime"
	"testing"
)

// Keep Serve runnable until after Close: starting a listener and immediately
// shutting it down must be safe even if the Serve goroutine has not run yet.
func TestStatusServerImmediateClose(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	if _, err := s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	runtime.Gosched() // let the delayed Serve execute before the test returns
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("repeated close: %v", err)
	}
}
