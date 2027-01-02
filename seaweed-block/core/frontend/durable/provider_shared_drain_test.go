package durable_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A detach runs out of time behind an old write, and the volume serves again. Its drain
// lets the next write in, and is held right there. The next detach has to wait for that
// write, and what it was answered is in the image that the next holder opens.
func TestDetachAfterOneThatTimedOutSavesWhatWasAnswered(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	p, view := parkedLayoutProvider(t, fixture)
	openRecovered(t, p)
	b, err := p.Open(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	var first sync.Once
	letGo, goOn := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(goOn) })
	durable.SetTestDrainLetGo(b, func() { first.Do(func() { close(letGo); <-goOn }) })
	t.Cleanup(release)
	write := func(block int64, data []byte) <-chan error {
		view.arm()
		done := make(chan error, 1)
		go func() { _, err := b.Write(ctx, block*4096, data); done <- err }()
		if err := waits.Closed(ctx, "a write past the gate", view.entered); err != nil {
			t.Fatal(err)
		}
		return done
	}
	answer := func(what string, done <-chan error) {
		t.Helper()
		view.unpark()
		if got, err := waits.Recv(ctx, what, done); err != nil || got != nil {
			t.Fatalf("%s: %v, %v", what, got, err)
		}
	}
	t.Cleanup(view.unpark)

	old := write(1, block(5))
	short, end := context.WithTimeout(ctx, 100*time.Millisecond)
	_, _, err = p.DetachVolume(short, "v1")
	end()
	if !errors.Is(err, durable.ErrDetachAborted) {
		t.Fatalf("setup: the first detach: %v, want %v", err, durable.ErrDetachAborted)
	}
	answer("the old write", old)
	if err := waits.Closed(ctx, "the drain of the first detach letting go", letGo); err != nil {
		t.Fatal(err)
	}
	late := write(2, block(6))

	det := make(chan detachOutcome, 1)
	go func() {
		r, last, err := p.DetachVolume(ctx, "v1")
		det <- detachOutcome{r, last, err}
	}()
	admits := b.(interface{ AdmitsIO() error }).AdmitsIO
	if err := waits.Poll(ctx, "the second detach shutting the gate", time.Millisecond, func(context.Context) (bool, error) {
		return errors.Is(admits(), frontend.ErrNotReady), nil
	}); err != nil {
		t.Fatal(err)
	}
	ended := func() bool { return len(det) != 0 }
	if err := waits.Absent(ctx, "the end of the second detach beside both", 200*time.Millisecond, ended); err != nil {
		t.Error(err)
	}
	release()
	if err := waits.Absent(ctx, "the end of the second detach beside the new write", 500*time.Millisecond, ended); err != nil {
		t.Error(err)
	}
	answer("the new write", late)
	o, err := waits.Recv(ctx, "the second detach", det)
	if err != nil || o.err != nil {
		t.Fatalf("the second detach: %v, %v", o.err, err)
	}
	if head := layoutHead(t, fixture); head.State != layout.StateDetached || head.Gen != o.r.Head.Gen {
		t.Fatalf("the record is %q at %d; the detach said %d", head.State, head.Gen, o.r.Head.Gen)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	next, view := parkedLayoutProvider(t, fixture) // a folder of its own: all comes from the store
	grant := view.Projection()
	grant.Epoch++
	view.set(grant)
	openRecovered(t, next)
	nb, err := next.Open(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int64][]byte{1: block(5), 2: block(6)} {
		got := make([]byte, 4096)
		if _, err := nb.Read(ctx, n*4096, got); err != nil || !bytes.Equal(got, want) {
			t.Errorf("block %d was answered, and the image has %x (%v), want %x", n, got[:4], err, want[:4])
		}
	}
}
