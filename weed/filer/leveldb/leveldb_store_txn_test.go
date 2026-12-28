package leveldb

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

func TestTransactions(t *testing.T) {
	store := &LevelDBStore{}
	if err := store.initialize(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
	store_test.TestFilerStoreTransactions(t, store)
}
