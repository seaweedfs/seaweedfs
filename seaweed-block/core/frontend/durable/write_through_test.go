package durable_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func openWriteThrough(t *testing.T, on bool) *durable.StorageBackend {
	t.Helper()
	p, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl: durable.ImplWALStore, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 16, WriteThrough: on,
	}, newStubView(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	b, err := p.Open(t.Context(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	sb := b.(*durable.StorageBackend)
	sb.SetOperational(true, "test")
	return sb
}

// A write is answered after a Sync that covers it, and with the Sync's error.
// Without the option it is answered without one.
func TestAWriteThroughWriteIsAnsweredAfterItsSync(t *testing.T) {
	notDurable := errors.New("one replica is missing")
	for _, on := range []bool{true, false} {
		b := openWriteThrough(t, on)
		if frontend.WritesThrough(b) != on {
			t.Fatalf("the volume says that it writes through: %v; want %v", !on, on)
		}
		var steps []string
		var last, covered uint64
		var syncErr error
		if err := b.SetWriteObserver(writeObserverFunc{
			observe: func(_ context.Context, _ uint32, lsn uint64, _ []byte) error {
				steps, last = append(steps, "write"), lsn
				return nil
			},
			sync: func(_ context.Context, lsn uint64) error {
				steps, covered = append(steps, "sync"), lsn
				return syncErr
			},
		}); err != nil {
			t.Fatal(err)
		}
		want := []string{"write", "write"}
		if on {
			want = []string{"write", "write", "sync"}
		}
		if n, err := b.Write(t.Context(), 0, make([]byte, 2*4096)); err != nil || n != 2*4096 {
			t.Fatalf("write through=%v: %d, %v", on, n, err)
		}
		if !slices.Equal(steps, want) {
			t.Fatalf("write through=%v: before the answer: %v, want %v", on, steps, want)
		}
		if on && covered < last {
			t.Fatalf("the Sync covers up to %d, the write ends at %d", covered, last)
		}
		syncErr = notDurable
		if _, err := b.Write(t.Context(), 0, make([]byte, 4096)); errors.Is(err, notDurable) != on {
			t.Fatalf("write through=%v, a Sync that fails: the write is answered with %v", on, err)
		}
	}
}

// The Sync of a write runs in the write's own admission. A second one would
// wait for a stop that waits for the write.
func TestAStopBesideAWriteThroughWrite(t *testing.T) {
	b := openWriteThrough(t, true)
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	defer cancel()
	stopped := make(chan error, 1)
	if err := b.SetWriteObserver(writeObserverFunc{
		observe: func(context.Context, uint32, uint64, []byte) error { // the write is admitted, its Sync is not begun
			go func() { stopped <- durable.StopIOForTest(ctx, b, "test: stop beside a write") }()
			return waits.Poll(ctx, "the stop closes the door", time.Millisecond, func(context.Context) (bool, error) {
				return !durable.StopFlipAt(b).IsZero(), nil
			})
		},
	}); err != nil {
		t.Fatal(err)
	}
	written := make(chan error, 1)
	go func() { _, err := b.Write(ctx, 0, make([]byte, 4096)); written <- err }()
	if err, waitErr := waits.Recv(ctx, "the write beside a stop", written); waitErr != nil || err != nil {
		t.Fatalf("the write beside a stop: %v, %v", err, waitErr)
	}
	if err, waitErr := waits.Recv(ctx, "the stop", stopped); waitErr != nil || err != nil {
		t.Fatalf("the stop: %v, %v", err, waitErr)
	}
}
