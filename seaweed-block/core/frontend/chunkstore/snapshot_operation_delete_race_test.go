package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type heldOperationCreate struct {
	Filer
	kind    string
	reached chan struct{}
	release chan struct{}
	once    sync.Once
	dir     string
}

func (f *heldOperationCreate) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	if strings.Contains(dir, "/operations") && string(e.Extended[layoutKind]) == f.kind {
		f.once.Do(func() { f.dir = dir; close(f.reached) })
		select {
		case <-f.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return f.Filer.CreateEntry(ctx, dir, e, exclusive)
}

// Two independent catalogs share only the filer. A paused old request may
// leave bytes after deletion, but only in its permanently dead incarnation.
func TestSnapshotOperationDeleteFencesPausedPublications(t *testing.T) {
	testSnapshotOperationPausedPublication(t, true)
}

// The admission answer must refuse a closed volume even when its old write
// lands after deletion. No elapsed-time or remote-drain premise is used.
func TestSnapshotOperationAdmissionRechecksHeadAfterPublication(t *testing.T) {
	testSnapshotOperationPausedPublication(t, false)
}

func testSnapshotOperationPausedPublication(t *testing.T, checkIncarnation bool) {
	for _, kind := range []string{"snapshot-operation-index", "snapshot-operation"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			catalog, filer, blobs, _, volume := rerunFixture(t)
			held := &heldOperationCreate{Filer: filer, kind: kind, reached: make(chan struct{}), release: make(chan struct{})}
			other, err := NewBCatalog(held, blobs, catalog.base)
			if err != nil {
				t.Fatal(err)
			}
			store, err := other.Store(volume)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, _, err := store.CreateSnapshotOperation(ctx, "paused", "create", "daily", strings.Repeat("a", 64))
				done <- err
			}()
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(held.release) }) }
			joined := false
			defer func() {
				unblock()
				cancel()
				if !joined {
					select {
					case <-done:
					case <-time.After(2 * time.Second):
						t.Error("paused admission did not join")
					}
				}
			}()
			select {
			case <-held.reached:
			case err := <-done:
				joined = true
				t.Fatalf("did not reach publication barrier: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("publication barrier not reached")
			}
			geometry, err := catalog.ReadVolume(ctx, volume)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := catalog.DeleteVolume(ctx, volume, okDeleteAuthority{}); err != nil {
				t.Fatal(err)
			}
			unblock()
			var admissionErr error
			select {
			case admissionErr = <-done:
				joined = true
			case <-time.After(2 * time.Second):
				t.Fatal("late admission did not return")
			}
			if !errors.Is(admissionErr, layout.ErrVolumeDeleting) {
				t.Fatalf("late admission did not refuse closed volume: %v", admissionErr)
			}
			if !checkIncarnation {
				return
			}
			deadDir := path.Join(store.root, "operations", volume.ID.String()+"-0000000000000001")
			if held.dir != deadDir {
				t.Errorf("publication used reusable namespace %q, want %q", held.dir, deadDir)
			}
			// The late write really landed. Safety is not an empty-directory
			// assertion, a cancelled transport, or a request timeout.
			entries, listErr := filer.ListEntries(ctx, held.dir, "", "", 128)
			if listErr != nil || len(entries) == 0 {
				t.Fatalf("late-write witness missing: entries=%d err=%v", len(entries), listErr)
			}
			if op, found, err := store.ReadSnapshotOperation(ctx, "paused", "create"); !errors.Is(err, layout.ErrVolumeDeleting) || found {
				t.Errorf("closed incarnation answered late receipt: %+v found=%v err=%v", op, found, err)
			}
			reopened, err := catalog.Store(volume)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reopened.ReadSnapshotOperationHandle(ctx, "paused", "create", store.operationInstance(1), 1); !errors.Is(err, layout.ErrVolumeDeleting) {
				t.Errorf("new catalog read dead incarnation: %v", err)
			}
			replacement := newRef(t, volume.Name)
			if _, err := catalog.CreateVolume(ctx, replacement, geometry.Geometry); err != nil {
				t.Fatal(err)
			}
			fresh, err := catalog.Store(replacement)
			if err != nil {
				t.Fatal(err)
			}
			if h, found, err := fresh.ReadHead(ctx); err != nil || !found || h.Gen != 1 {
				t.Fatalf("creation generation not one: %+v found=%v err=%v", h, found, err)
			}
			op, created, err := fresh.CreateSnapshotOperation(ctx, "paused", "create", "daily", strings.Repeat("a", 64))
			if err != nil || !created || op.VolumeID != replacement.ID {
				t.Fatalf("replacement inherited old receipt: %+v %v", op, err)
			}
			// Dead-incarnation GC is repeatable and cannot touch the replacement.
			for i := 0; i < 2; i++ {
				if _, err := catalog.DeleteVolume(ctx, volume, okDeleteAuthority{}); err != nil {
					t.Fatal(err)
				}
			}
			entries, listErr = filer.ListEntries(ctx, held.dir, "", "", 128)
			if listErr != nil || len(entries) != 0 {
				t.Fatalf("dead-incarnation GC did not converge: %d %v", len(entries), listErr)
			}
			got, err := fresh.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
			if err != nil || got.Instance != op.Instance {
				t.Fatalf("old GC touched replacement: %+v %v", got, err)
			}

		})
	}
}
