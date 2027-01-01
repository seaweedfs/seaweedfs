package durable

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// steppedDown is the projection of a replica that is not the primary any more.
type steppedDown struct{}

func (steppedDown) Projection() frontend.Projection { return frontend.Projection{} }

// Only the error of the disk sends the host to the next primary. What else ends
// an operation on a stopped store is answered as on any other store.
func TestOnlyADiskErrorAsksTheNextPrimary(t *testing.T) {
	store, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "store"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	b := NewStorageBackend(store, steppedDown{}, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	failed := &os.PathError{Op: "sync", Path: "store", Err: syscall.EFBIG}
	if got := b.askNextPrimary(failed); got != error(failed) {
		t.Errorf("the store goes on, and %v became %v", failed, got)
	}
	store.WrapSyncForTest(func(func() error) error { return failed })
	if _, err := store.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Sync(); !errors.Is(err, failed) {
		t.Fatalf("the sync that fails: %v", err)
	}
	_, later := store.Sync()

	for _, err := range []error{
		fmt.Errorf("durable: storage sync: %w", failed),
		later, // the store names the fault
		fmt.Errorf("%w: %w", frontend.ErrBackendBusy, later),
		&os.PathError{Op: "write", Path: "store", Err: syscall.EROFS}, // the filesystem gave up after the first error
	} {
		got := b.askNextPrimary(err)
		if frontend.ClassifyBackendError(context.Background(), got) != frontend.BackendErrorStale || !errors.Is(got, frontend.ErrEffectUncertain) {
			t.Errorf("%v: answered with %v; want the next primary asked", err, got)
		}
	}
	for _, err := range []error{
		nil,
		context.Canceled,
		fmt.Errorf("durable: write lba=0: %w", context.DeadlineExceeded),
		errInvalidOffset,
		fmt.Errorf("%w: a replica is away: %w", frontend.ErrNotReady, syscall.ECONNRESET),
	} {
		if got := b.askNextPrimary(err); got != err {
			t.Errorf("%v: answered with %v; want it unchanged", err, got)
		}
	}

	// An operation that the backend did not admit met no disk.
	b.SetOperational(false, "attach pending")
	if err := b.Sync(context.Background()); !errors.Is(err, frontend.ErrNotReady) || errors.Is(err, frontend.ErrEffectUncertain) {
		t.Errorf("a sync before the backend serves: %v; want %v", err, frontend.ErrNotReady)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(context.Background()); !errors.Is(err, frontend.ErrBackendClosed) || errors.Is(err, frontend.ErrEffectUncertain) {
		t.Errorf("a sync after the close: %v; want %v", err, frontend.ErrBackendClosed)
	}
}
