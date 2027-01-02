package filer

import (
	"context"
	"fmt"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// parallelScanStore hands its entries over from a goroutine each, as a store does that
// reads several directories at once.
type parallelScanStore struct {
	*stubFilerStore
	entries int
}

func (s *parallelScanStore) ScanEntries(ctx context.Context, dir util.FullPath, fn func(ctx context.Context, entry *Entry) error) error {
	var all errgroup.Group
	for i := range s.entries {
		all.Go(func() error { return fn(ctx, &Entry{FullPath: dir.Child(fmt.Sprint(i))}) })
	}
	return all.Wait()
}

// The callers of the wrapper send the entries on a stream, which takes one at a time.
func TestScanHandsOverOneEntryAtATime(t *testing.T) {
	fsw := NewFilerStoreWrapper(&parallelScanStore{newStubFilerStore(), 50})
	running, seen := 0, 0 // no lock: -race finds calls at the same time as well
	if err := fsw.ScanEntries(context.Background(), "/d", func(context.Context, *Entry) error {
		if running++; running > 1 {
			t.Error("two entries at the same time")
		}
		time.Sleep(100 * time.Microsecond)
		running--
		seen++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != 50 {
		t.Errorf("handed over %d entries, want 50", seen)
	}
}
