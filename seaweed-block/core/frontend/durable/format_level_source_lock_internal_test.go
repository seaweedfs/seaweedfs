package durable

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// blockingView's projection blocks until released, as the host's does while
// another goroutine holds the replica adapter's lock; its FormatLevelNow
// takes no lock.
type blockingView struct {
	release chan struct{}
	level   uint32
}

func (v blockingView) Projection() frontend.Projection {
	<-v.release
	return frontend.Projection{FormatLevel: v.level}
}

func (v blockingView) FormatLevelNow() uint32 { return v.level }

// The level a chunk layer's HEAD write reads inside a capture never waits on
// the projection: with the projection blocked (the adapter's lock held
// elsewhere), the live source still answers the holder's level at once.
func TestTheLiveFormatLevelSourceDoesNotWaitOnTheProjection(t *testing.T) {
	v := blockingView{release: make(chan struct{}), level: 1}
	defer close(v.release)
	p := &DurableProvider{view: v}
	got := make(chan uint8, 1)
	go func() { got <- p.liveFormatLevel() }()
	select {
	case l := <-got:
		if l != 1 {
			t.Fatalf("live level %d, want 1", l)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the live format-level source waited on the projection (the adapter's lock)")
	}
}
