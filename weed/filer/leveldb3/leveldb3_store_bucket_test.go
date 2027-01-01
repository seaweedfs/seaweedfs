package leveldb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestBucketEvents(t *testing.T) {
	store_test.TestBucketEvents(t, func(t *testing.T) filer.FilerStore {
		return openLevelDB3(t, t.TempDir())
	}, func(store filer.FilerStore, bucket string) bool {
		return util.FolderExists(filepath.Join(store.(*LevelDB3Store).dir, bucket))
	})
}

// A read opens the db of a bucket at any time, also while the bucket is deleted.
// What it opens is not one whose files are about to go.
func TestBucketReadWhileItIsDropped(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	store := openLevelDB3(t, dir)
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				store.FindEntry(ctx, "/buckets/b/object")
			}
		}
	}()
	stopReading := sync.OnceFunc(func() {
		close(stop)
		<-stopped
	})
	defer stopReading()
	for range 5 {
		if err := store.InsertEntry(ctx, namedFile("/buckets/b/former", 1)); err != nil {
			t.Fatal(err)
		}
		for i := range 2000 { // it takes a while to remove them
			if err := os.WriteFile(filepath.Join(dir, "b", fmt.Sprintf("file%d", i)), nil, 0644); err != nil {
				t.Fatal(err)
			}
		}
		store.OnBucketDeletion("b")
		if err := store.InsertEntry(ctx, namedFile("/buckets/b/object", 1)); err != nil {
			t.Fatal(err)
		}
		if !util.FileExists(filepath.Join(dir, "b", "CURRENT")) {
			t.Fatal("the bucket is in a db whose files are gone")
		}
		if _, err := store.FindEntry(ctx, "/buckets/b/former"); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("an entry of the dropped bucket is found: %v", err)
		}
	}
	stopReading()
	if left, _ := filepath.Glob(filepath.Join(dir, ".*")); len(left) > 0 {
		t.Errorf("left behind: %v", left)
	}
}
