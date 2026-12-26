package main

import (
	"context"
	"testing"
	"time"
)

// THE NAMED DETACH'S EXIT: once the holder's own detach
// sealed the record, the process exits 0 (reason named_detached), so a unit
// that restarts on failure leaves it down. The close after the seal is
// bounded: a guest or a store that hangs the close cannot keep the process
// up past the bound, and the status is still 0.
func TestBlock12NamedDetachedExitsZeroWithinItsBound(t *testing.T) {
	prev := namedDetachedCloseBound
	namedDetachedCloseBound = 200 * time.Millisecond
	t.Cleanup(func() { namedDetachedCloseBound = prev })
	for _, c := range []struct {
		name  string
		hangs bool
	}{{"the close finishes", false}, {"the close hangs", true}} {
		t.Run(c.name, func(t *testing.T) {
			hang := make(chan struct{})
			defer close(hang)
			start := time.Now()
			code := superviseProcessFor(context.Background(), flags{namedVolume: "n"}, func(e *processExit) int {
				namedDetachedExit(e, flags{namedVolume: "n"})("id,7")
				<-e.done
				if c.hangs {
					<-hang
				}
				return 0
			})
			if code != 0 {
				t.Fatalf("exit %d, want 0", code)
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("exit took %v, want within the close bound", took)
			}
		})
	}
}
