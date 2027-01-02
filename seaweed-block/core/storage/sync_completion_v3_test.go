package storage

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A Sync whose batch is durable answers, although the next batch is in its
// fsync: it needs nothing from that batch.
func TestASyncDoesNotWaitForTheFsyncOfTheNextBatch(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "store.bin"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	syncOne := func(lba uint32) chan error {
		if _, err := s.Write(lba, blk(byte(lba))); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := s.Sync(); done <- err }()
		return done
	}

	durable, next := waits.NewGate(t), waits.NewGate(t)
	var once sync.Once
	s.v3.testSyncBeforeCompletion = func() { once.Do(durable.Arrive) }
	first := syncOne(1)
	if err := durable.Arrived(ctx, "the first Sync behind its fsync"); err != nil {
		t.Fatal(err)
	}
	holdSlotFsync(s, next)
	second := syncOne(2)
	if err := next.Arrived(ctx, "the fsync of the second Sync"); err != nil {
		t.Fatal(err)
	}
	durable.Release()
	during, stop := waits.Deadline(t, ctx, 5*time.Second)
	defer stop()
	err, waitErr := waits.Recv(during, "the first Sync, during the fsync of the second", first)
	next.Release()
	if waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if err, waitErr := waits.Recv(ctx, "the second Sync", second); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
}
