package durable_test

import (
	"bytes"
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// readHookStorage runs onRead before a read, and fails the read with its error.
type readHookStorage struct {
	storage.LogicalStorage
	onRead func() error
}

func (s *readHookStorage) Read(lba uint32) ([]byte, error) {
	if s.onRead != nil {
		if err := s.onRead(); err != nil {
			return nil, err
		}
	}
	return s.LogicalStorage.Read(lba)
}

func TestIOStatusCountsEachRequestOnce(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	var s *readHookStorage
	b, _, _ := newTestBackend(t, logicalStorageFactory{make: func(t *testing.T, blocks uint32, size int) storage.LogicalStorage {
		s = &readHookStorage{LogicalStorage: logicalStorageFactories()[0].make(t, blocks, size)}
		return s
	}}, 16, 4096)

	data := make([]byte, 2*4096)
	if _, err := b.Write(ctx, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Read(ctx, 0, data[:4096]); err != nil {
		t.Fatal(err)
	}

	s.onRead = func() error { return syscall.EIO }
	if _, err := b.Read(ctx, 0, data); err == nil {
		t.Fatal("a read of a broken store succeeded")
	}
	b.SetOperational(false, "test: not ready")
	if _, err := b.Read(ctx, 0, data); err == nil {
		t.Fatal("a volume that is not ready answered a read")
	}
	if _, err := b.Write(ctx, 0, data); err == nil {
		t.Fatal("a volume that is not ready took a write")
	}
	if err := b.Sync(ctx); err == nil {
		t.Fatal("a volume that is not ready flushed")
	}
	b.SetOperational(true, "test")

	gate := waits.NewGate(t)
	s.onRead = func() error { gate.Arrive(); return nil }
	done := make(chan error, 1)
	go func() {
		_, err := b.Read(ctx, 0, make([]byte, 4096))
		done <- err
	}()
	if err := gate.Arrived(ctx, "the read at the store"); err != nil {
		t.Fatal(err)
	}
	type counts struct{ succeeded, bytes, retryable, permanent, inProgress uint64 }
	of := func(o durable.IOOpStatus) counts {
		return counts{o.Latency.Count, o.Bytes, o.Retryable, o.Permanent, o.InProgress}
	}
	st := b.IOStatus()
	for _, c := range []struct {
		op        string
		got, want counts
	}{
		{"read", of(st.Read), counts{1, 4096, 1, 1, 1}},
		{"write", of(st.Write), counts{1, 8192, 1, 0, 0}},
		{"flush", of(st.Flush), counts{1, 0, 1, 0, 0}},
	} {
		if c.got != c.want {
			t.Errorf("%s: %+v, want %+v", c.op, c.got, c.want)
		}
	}
	if st.Read.Latency.SumNanos == 0 {
		t.Error("the read that succeeded took no time")
	}
	if st.Discard != nil {
		t.Error("a volume that takes no discards counts them")
	}
	gate.Release()
	if err, bad := waits.Recv(ctx, "the held read", done); bad != nil || err != nil {
		t.Fatal(err, bad)
	}
	if got := of(b.IOStatus().Read); got != (counts{2, 8192, 1, 1, 0}) {
		t.Errorf("read, after the held one ended: %+v", got)
	}
}

// The zeros of a discard are no writes of the guest.
func TestIOStatusCountsDiscardsOnTheirOwn(t *testing.T) {
	v := sbFresh(t)
	v.mustWrite(0, bytes.Repeat([]byte{0x77}, pcChunkBlocks*4096))
	if err := v.discard(sbRange{0, pcChunkBlocks}); err != nil {
		t.Fatal(err)
	}
	st := v.p.Backend("v1").IOStatus()
	if st.Discard == nil || st.Discard.Latency.Count != 1 {
		t.Errorf("discards: %+v, want one", st.Discard)
	}
	if st.Write.Latency.Count != 1 || st.Write.Bytes != pcChunkBlocks*4096 {
		t.Errorf("writes: %d of %d bytes, want the one of the guest", st.Write.Latency.Count, st.Write.Bytes)
	}
}
