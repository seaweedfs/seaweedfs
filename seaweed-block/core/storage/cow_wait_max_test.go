package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The status names the longest single guest hold of a cut, not only the
// sum: a guest write to the chunk the copier holds waits until the copy is
// released, and LastCut.COWWaitMaxNs is at least that hold and at most the
// sum of all waits.
func TestCOWWaitMax_TheLongestGuestHoldIsShown(t *testing.T) {
	s, l, _, gate := cowFixture(t)
	waiting := make(chan struct{})
	var once sync.Once
	l.testCOWWait = func() { once.Do(func() { close(waiting) }) }
	cutDone, cutErr := cowStartCut(t, l, gate) // the copy of chunk 0 is held
	writeDone := make(chan error, 1)
	go func() { _, err := s.Write(1, makeBlock(ctBlockSize, 0xa1)); writeDone <- err }()
	cowWaitSignal(t, waiting, "a guest write waiting on the held chunk")
	const hold = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Absent(ctx, "the waiting guest write's completion", hold, func() bool { return len(writeDone) > 0 }); err != nil {
		t.Fatal(err)
	}
	gate.unblock()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	cowWaitSignal(t, cutDone, "cut")
	if err := <-cutErr; err != nil {
		t.Fatal(err)
	}
	lc := l.Stats().LastCut
	if lc.COWWaitMaxNs < hold.Nanoseconds() || lc.COWWaitMaxNs > lc.COWWaitNs+lc.COWSaveNs {
		t.Fatalf("longest guest hold %d ns; want at least the %v hold and at most the sums (wait %d, save %d)", lc.COWWaitMaxNs, hold, lc.COWWaitNs, lc.COWSaveNs)
	}
}
