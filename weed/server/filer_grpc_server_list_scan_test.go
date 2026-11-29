package weed_server

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// listScanStore counts the directory scans the filer asks of its store.
// fullPages names it after a store that fills its pages. dropSuffix makes it a store
// that is not one: it cuts a page to the limit and then drops the names with
// that suffix, as a store does whose index lists a name its entry has left.
type listScanStore struct {
	*renameTestStore
	scans      atomic.Int32
	fullPages  bool
	dropSuffix string
}

func (s *listScanStore) GetName() string {
	if s.fullPages {
		return "leveldb2"
	}
	return s.renameTestStore.GetName()
}

func (s *listScanStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	return s.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, "", eachEntryFunc)
}

func (s *listScanStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	s.scans.Add(1)
	return s.renameTestStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, func(entry *filer.Entry) (bool, error) {
		if s.dropSuffix != "" && strings.HasSuffix(entry.Name(), s.dropSuffix) {
			return true, nil
		}
		return eachEntryFunc(entry)
	})
}

// ListEntries reads a directory from its store a page at a time. From a store
// that fills its pages, a page that comes back
// short has reached the end of the directory and the listing stops there: one
// scan for a directory smaller than a page, not a second one that starts after
// the last name and finds nothing. A full page still needs the next scan to
// tell whether names follow, and a page that lost entries to expiry is filled
// again before it is judged, so no entry behind it is skipped.
func TestListEntriesStopsAtAShortPageOfAFullPageStore(t *testing.T) {
	page := filer.PaginationSize
	tests := []struct {
		name    string
		files   int
		expired int // of files, the first this many have outlived their TTL
		limit   uint32
		prefix  string
		want    int
		scans   int32
	}{
		{name: "empty directory", files: 0, want: 0, scans: 1},
		{name: "smaller than a page", files: 10, want: 10, scans: 1},
		{name: "one less than a page", files: page - 1, want: page - 1, scans: 1},
		{name: "exactly a page", files: page, want: page, scans: 2},
		{name: "a page and one more", files: page + 1, want: page + 1, scans: 2},
		{name: "two pages and a half", files: 2*page + page/2, want: 2*page + page/2, scans: 3},
		{name: "the caller's limit ends it", files: 10, limit: 5, want: 5, scans: 1},
		{name: "the caller's limit is the directory's size", files: 10, limit: 10, want: 10, scans: 1},
		{name: "a prefix a third of the names have", files: 300, prefix: "f001", want: 100, scans: 1},
		// the first page loses 10 entries to expiry and is filled again from the
		// store, which makes it a full page: the entries after it are listed too
		{name: "expired entries in a full page", files: page + 76, expired: 10, want: page + 66, scans: 3},
		{name: "expired entries in a short page", files: 20, expired: 5, want: 15, scans: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &listScanStore{renameTestStore: newRenameTestStore(), fullPages: true}
			names := listScanFill(store, tt.files, tt.expired)
			var want []string
			for _, name := range names[tt.expired:] {
				if strings.HasPrefix(name, tt.prefix) && len(want) < tt.want {
					want = append(want, name)
				}
			}
			listScanCheck(t, store, &filer_pb.ListEntriesRequest{Directory: "/dir", Limit: tt.limit, Prefix: tt.prefix}, want, tt.scans)
		})
	}
}

// A store that does not say it fills its pages is asked until a page comes
// back empty, as before: one whose pages end short with names behind them
// would otherwise lose the rest of the directory.
func TestListEntriesKeepsAskingAStoreOfShortPages(t *testing.T) {
	t.Run("a store that says nothing", func(t *testing.T) {
		store := &listScanStore{renameTestStore: newRenameTestStore()}
		names := listScanFill(store, 10, 0)
		listScanCheck(t, store, &filer_pb.ListEntriesRequest{Directory: "/dir"}, names, 2)
	})
	// the refill after the expired entries finds nothing, and the next page
	// starts after the last name listed, not over from the start
	t.Run("expired entries in a short page", func(t *testing.T) {
		store := &listScanStore{renameTestStore: newRenameTestStore()}
		names := listScanFill(store, 20, 5)
		listScanCheck(t, store, &filer_pb.ListEntriesRequest{Directory: "/dir"}, names[5:], 3)
	})
	t.Run("a store that drops names from its pages", func(t *testing.T) {
		store := &listScanStore{renameTestStore: newRenameTestStore(), dropSuffix: "7"}
		var want []string
		for _, name := range listScanFill(store, filer.PaginationSize+476, 0) {
			if !strings.HasSuffix(name, "7") {
				want = append(want, name)
			}
		}
		// a short first page, a short second page, an empty third
		listScanCheck(t, store, &filer_pb.ListEntriesRequest{Directory: "/dir"}, want, 3)
	})
}

// listScanFill puts files f00000, f00001, ... in /dir, the first expired of
// them past their TTL, and returns their names in order.
func listScanFill(store *listScanStore, files, expired int) (names []string) {
	store.entries["/dir"] = newDirectoryEntry("/dir", 1)
	for i := 0; i < files; i++ {
		entry := newFileEntry(fmt.Sprintf("/dir/f%05d", i), uint64(100+i))
		if i < expired {
			entry.TtlSec = 1 // newFileEntry creates it in 2023
		}
		store.entries[string(entry.FullPath)] = entry
		names = append(names, entry.Name())
	}
	return names
}

func listScanCheck(t *testing.T, store *listScanStore, req *filer_pb.ListEntriesRequest, want []string, scans int32) {
	t.Helper()
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 100000}}
	stream := &captureListStream{}
	if err := fs.ListEntries(req, stream); err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	if len(stream.responses) != len(want) {
		t.Fatalf("listed %d entries, want %d", len(stream.responses), len(want))
	}
	for i, resp := range stream.responses {
		if resp.Entry.Name != want[i] {
			t.Fatalf("entry %d is %q, want %q", i, resp.Entry.Name, want[i])
		}
	}
	if got := store.scans.Load(); got != scans {
		t.Fatalf("the store was scanned %d times, want %d", got, scans)
	}
}
