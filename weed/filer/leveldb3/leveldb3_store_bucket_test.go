package leveldb

import (
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestBucketEvents(t *testing.T) {
	store_test.TestBucketEvents(t, func(t *testing.T) filer.FilerStore {
		return openLevelDB3(t, t.TempDir())
	}, func(store filer.FilerStore, bucket string) bool {
		return util.FolderExists(filepath.Join(store.(*LevelDB3Store).dir, bucket))
	})
}
