package meta_cache

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An update the local store refuses leaves the entry as it was in the store,
// so the listing of its directory is dropped and read from the filer again.
// The mount refreshes hard-link siblings this way; one whose refresh a full
// cache disk refused went on showing the old link count. An update the store
// takes, or one the version gate skips, keeps the listing.
func TestRefusedUpdateDropsTheListingOfItsDirectory(t *testing.T) {
	ctx := context.Background()
	for name, update := range map[string]func(mc *MetaCache, entry *filer.Entry, versionTsNs int64) error{
		"UpdateHardLinkCount": func(mc *MetaCache, entry *filer.Entry, versionTsNs int64) error {
			return mc.UpdateHardLinkCount(ctx, entry.FullPath, entry.HardLinkId, entry.HardLinkCounter, entry.Attr.Ctime, versionTsNs)
		},
		"UpdateEntryChecked": func(mc *MetaCache, entry *filer.Entry, versionTsNs int64) error {
			return mc.UpdateEntryChecked(ctx, entry, versionTsNs)
		},
	} {
		t.Run(name, func(t *testing.T) {
			mc, store, dropped, _ := newFullDiskMetaCache(t, "/", "/d")
			defer mc.Shutdown()
			entry := &filer.Entry{
				FullPath:        "/d/f",
				Attr:            filer.Attr{Mode: 0o644, Crtime: time.Unix(1, 0), Mtime: time.Unix(1, 0)},
				HardLinkId:      linkedFileId,
				HardLinkCounter: 2,
			}
			if err := mc.InsertEntry(ctx, entry, 100); err != nil {
				t.Fatalf("insert: %v", err)
			}

			entry.HardLinkCounter = 3
			if err := update(mc, entry, 200); err != nil {
				t.Fatalf("update with room on the disk: %v", err)
			}
			store.full.Store(true)
			if err := update(mc, entry, 50); err != nil {
				t.Fatalf("an update the version gate skips failed: %v", err)
			}
			if got := dropped(); len(got) != 0 {
				t.Fatalf("updates the store took or skipped dropped the listings of %v", got)
			}

			entry.HardLinkCounter = 4
			if err := update(mc, entry, 300); err == nil {
				t.Fatal("an update on a full disk succeeded")
			}
			if got := dropped(); !slices.Equal(got, []util.FullPath{"/d"}) {
				t.Fatalf("dropped the listings of %v, want [/d]", got)
			}
		})
	}
}
