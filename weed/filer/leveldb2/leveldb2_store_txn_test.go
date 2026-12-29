package leveldb

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

func TestTransactions(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.initialize(t.TempDir(), 8); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
	store_test.TestFilerStoreTransactions(t, store)
}
