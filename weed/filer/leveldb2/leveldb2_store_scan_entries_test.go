package leveldb

import (
	"context"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
)

// A walk that reads each directory at another time misses a file that is moved from one it
// has not read yet into one that it has, and volume.fsck takes its chunks for orphans.
func TestScanEntriesSeesAFileMovedDuringTheScan(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.initialize(t.TempDir(), 8); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Shutdown)
	ctx := context.Background()
	insert := func(path weed_util.FullPath, mode os.FileMode) {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: mode}}); err != nil {
			t.Error(err)
		}
	}
	for _, dir := range []weed_util.FullPath{"/b", "/b/early", "/b/z", "/b/z/late", "/bc"} {
		insert(dir, os.ModeDir|0755)
	}
	for _, file := range []weed_util.FullPath{"/b/early/a", "/b/z/late/f1", "/b/z/late/f2", "/bc/x"} {
		insert(file, 0644)
	}
	if err := store.KvPut(ctx, []byte("link"), []byte("old")); err != nil {
		t.Fatal(err)
	}

	moved := make(chan struct{})
	var mu sync.Mutex
	seen := map[weed_util.FullPath]int{}
	if err := store.ScanEntries(ctx, "/b", func(scanCtx context.Context, entry *filer.Entry) error {
		mu.Lock()
		seen[entry.FullPath]++
		mu.Unlock()
		switch entry.FullPath {
		case "/b/early/a": // early was read
			insert("/b/early/f1", 0644)
			if err := store.DeleteEntry(ctx, "/b/z/late/f1"); err != nil {
				t.Error(err)
			}
			if err := store.KvPut(ctx, []byte("link"), []byte("new")); err != nil {
				t.Error(err)
			}
			// the record of a hard-linked file is of the same time
			if value, err := store.KvGet(scanCtx, []byte("link")); err != nil || string(value) != "old" {
				t.Errorf("KvGet in the scan = %q, %v, want the value of its time", value, err)
			}
			close(moved)
		case "/b/z/late": // late is not yet
			<-moved
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := map[weed_util.FullPath]int{"/b": 1, "/b/early": 1, "/b/early/a": 1, "/b/z": 1, "/b/z/late": 1, "/b/z/late/f1": 1, "/b/z/late/f2": 1}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("the scan gave %v, want %v", seen, want)
	}
	if _, err := store.FindEntry(ctx, "/b/early/f1"); err != nil {
		t.Errorf("the file was not moved: %v", err)
	}
}
