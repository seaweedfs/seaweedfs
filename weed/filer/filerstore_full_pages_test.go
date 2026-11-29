package filer

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type fullPageListStore struct{ *stubFilerStore }

func (s *fullPageListStore) ListsFullPages() bool { return true }

// A path-specific store is wrapped in a FilerStorePathTranslator, and the
// directories it holds list in full pages when its backend does.
func TestListsFullPagesOfPathSpecificStore(t *testing.T) {
	fsw := NewFilerStoreWrapper(newStubFilerStore())
	fsw.AddPathSpecificStore("/full/", "full", &fullPageListStore{newStubFilerStore()})
	for dir, want := range map[string]bool{"/": false, "/other": false, "/full": true, "/full/sub": true} {
		if got := fsw.ListsFullPages(util.FullPath(dir)); got != want {
			t.Errorf("ListsFullPages(%s) = %v, want %v", dir, got, want)
		}
	}
}
