package leveldb

import (
	"context"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestUnusedBucketsAreClosed(t *testing.T) {
	store := &LevelDB3Store{}
	if err := store.initialize(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	path := func(i int) util.FullPath { return util.FullPath(fmt.Sprintf("/buckets/bucket%d/file", i)) }
	const buckets = 10
	for i := range buckets {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path(i), Attr: filer.Attr{Mode: 0644}}); err != nil {
			t.Fatal(err)
		}
	}
	open := func() (count int) {
		for _, db := range store.dbs {
			if db.IsOpen() {
				count++
			}
		}
		return count
	}
	store.closeUnusedBucketsOver(3)
	if got := open(); got != buckets+1 {
		t.Fatalf("%d open right after their writes, want %d", got, buckets+1)
	}
	if _, err := store.FindEntry(ctx, path(5)); err != nil {
		t.Fatal(err)
	}
	store.closeUnusedBucketsOver(3)
	if got := open(); got != 4 || !store.dbs["bucket5"].IsOpen() {
		t.Fatalf("%d open, want the default db and 3 buckets, bucket5 among them", got)
	}
	for i := range buckets {
		if _, err := store.FindEntry(ctx, path(i)); err != nil {
			t.Fatalf("%s: %v", path(i), err)
		}
	}
}
