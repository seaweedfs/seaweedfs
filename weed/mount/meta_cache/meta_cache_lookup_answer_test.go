package meta_cache

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func lookupAnswer(name string, commitTsNs int64, size uint64, inode uint64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		CommitTsNs: commitTsNs,
		Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0100644, FileSize: size, Uid: 2000, Gid: 20, Inode: inode},
	}
}

// The cache holds entries with the filer's ids and maps them as it hands them
// out. The filer's answer to a lookup is stored the same way, and an entry the
// cache hands back in its place is mapped like any other.
//
// Local 1000 is the filer's 2000 and local 3000 the filer's 1000: an answer
// stored with its ids already mapped would come out as 3000.
func TestCacheLookupAnswerHoldsTheFilersIds(t *testing.T) {
	mapper, err := NewUidGidMapper("1000:2000,3000:1000", "")
	if err != nil {
		t.Fatalf("uid/gid mapper: %v", err)
	}
	mc := NewMetaCache(filepath.Join(t.TempDir(), "meta"), mapper, util.FullPath("/"), false,
		func(util.FullPath) {}, func(util.FullPath) bool { return true }, func(EntryInvalidation) {}, nil)
	defer mc.Shutdown()
	ctx := context.Background()

	answer := lookupAnswer("f", 100, 300, 9)
	if current, _ := mc.CacheLookupAnswer(ctx, "/dir", answer); current != nil {
		t.Fatalf("the empty cache handed back %v", current.FullPath)
	}
	if answer.Attributes.Uid != 2000 {
		t.Fatalf("the answer was changed: uid %d", answer.Attributes.Uid)
	}
	cached, versionTsNs, err := mc.FindEntry(ctx, "/dir/f")
	if err != nil || cached.FileSize != 300 || versionTsNs != 100 || cached.Attr.Uid != 1000 {
		t.Fatalf("the cache holds %+v at %d (%v), want size 300 and uid 1000 at 100", cached, versionTsNs, err)
	}

	// An older answer finds the newer entry and gets it back.
	current, currentTsNs := mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 50, 200, 8))
	if current == nil || current.FileSize != 300 || currentTsNs != 100 || current.Attr.Uid != 1000 {
		t.Fatalf("an older answer got back %+v at %d, want the cached size 300 and uid 1000 at 100", current, currentTsNs)
	}
	// A newer one replaces it.
	if current, _ := mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 150, 400, 10)); current != nil {
		t.Fatalf("a newer answer got back the cached entry of size %d", current.FileSize)
	}
	if cached, versionTsNs, err := mc.FindEntry(ctx, "/dir/f"); err != nil || cached.FileSize != 400 || versionTsNs != 150 {
		t.Fatalf("the cache holds %+v at %d (%v), want size 400 at 150", cached, versionTsNs, err)
	}
}

// A listing can claim a later position than the answer's and still hold an
// older entry, when the clocks of two filers differ. The lookup then answers
// with what the filer has, not with the cache. A name such a listing did not
// have may have been removed since the filer read it, and stays out.
func TestCacheLookupAnswerBelowTheListingsPosition(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	ctx := context.Background()

	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry("/dir", lookupAnswer("f", 40, 100, 7)), 40); err != nil {
		t.Fatalf("list f: %v", err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 90, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	if current, currentTsNs := mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8)); current != nil {
		t.Fatalf("the answer of a write at 60 got back the entry of the write at %d, at %d", current.CommitTsNs, currentTsNs)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("g", 60, 200, 8))
	if _, _, err := mc.FindEntry(ctx, "/dir/g"); err != filer_pb.ErrNotFound {
		t.Fatalf("a name the listing did not have came back (%v)", err)
	}
}

// A file with a dirty handle or a flush pending is this mount's until the
// flush lands, whatever version its cached entry has: the filer's entry, read
// before the flush, does not replace it.
func TestCacheLookupAnswerKeepsAnEntryWithUnflushedState(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	mc.SetPinnedChildFn(func(entry *filer.Entry) bool { return entry.Attr.Inode == 7 })
	ctx := context.Background()

	if err := mc.InsertEntry(ctx, filer.FromPbEntry("/dir", lookupAnswer("f", 0, 100, 7)), 40); err != nil {
		t.Fatalf("insert f: %v", err)
	}
	if current, _ := mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 7)); current != nil {
		t.Fatalf("the answer got back the cached entry of size %d", current.FileSize)
	}
	if cached, versionTsNs, err := mc.FindEntry(ctx, "/dir/f"); err != nil || cached.FileSize != 100 || versionTsNs != 40 {
		t.Fatalf("the cache holds %+v at %d (%v), want this mount's size 100 at 40", cached, versionTsNs, err)
	}
}

// A build keeps the newest answer of each name, up to maxBuildLookupAnswers
// names, and gives them up when it is aborted.
func TestCacheLookupAnswerWaitsForABuildAndGoesWithItsAbort(t *testing.T) {
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	ctx := context.Background()

	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8))
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 50, 100, 7))
	if _, _, err := mc.FindEntry(ctx, "/dir/f"); err != filer_pb.ErrNotFound {
		t.Fatalf("the store of a directory being built holds f (%v)", err)
	}
	if err := mc.AbortDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("abort build: %v", err)
	}

	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build again: %v", err)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("g", 70, 300, 9))
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("g", 65, 250, 9))
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 55, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	if !cached["/dir"] {
		t.Fatal("the build did not publish the directory")
	}
	if _, _, err := mc.FindEntry(ctx, "/dir/f"); err != filer_pb.ErrNotFound {
		t.Fatalf("the answer of an aborted build was stored (%v)", err)
	}
	if entry, versionTsNs, err := mc.FindEntry(ctx, "/dir/g"); err != nil || entry.FileSize != 300 || versionTsNs != 70 {
		t.Fatalf("the cache holds g %+v at %d (%v), want the newest answer, size 300 at 70", entry, versionTsNs, err)
	}
	// Nothing waits once the build is over.
	mc.RLock()
	waiting := len(mc.buildLookupAnswers)
	mc.RUnlock()
	if waiting != 0 {
		t.Fatalf("%d directories still hold answers", waiting)
	}
}

// A name was removed after the filer answered a lookup of it, and before a build
// whose listing comes without a snapshot. The listing does not have the name,
// and nothing says that it is the later of the two.
func TestCacheLookupAnswerGoesWithAListingWithoutASnapshot(t *testing.T) {
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	ctx := context.Background()

	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8))
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 0, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	if entry, _, err := mc.FindEntry(ctx, "/dir/f"); err != filer_pb.ErrNotFound {
		t.Errorf("the removed name is back: %+v (%v)", entry, err)
	}
	if !cached["/dir"] || len(mc.buildLookupAnswers) != 0 {
		t.Errorf("published %v, %d directories still hold answers", cached["/dir"], len(mc.buildLookupAnswers))
	}
}

// linkedAnswer is the filer's entry for one name of a hard-linked file.
func linkedAnswer(name string, commitTsNs int64, size uint64, links int32) *filer_pb.Entry {
	answer := lookupAnswer(name, commitTsNs, size, 7)
	answer.HardLinkId, answer.HardLinkCounter = []byte{1, 2, 3, 4}, links
	return answer
}

// A filer reads a hard-linked name and then the content the file's names share,
// which brings its own commit stamp. So a name removed at 20 can be answered
// with what was written through another name at 30. That answer must neither
// bring the name back nor keep its removal out.
func TestCacheLookupAnswerOfAHardLinkIsNotKept(t *testing.T) {
	ctx := context.Background()
	answer := func(mc *MetaCache) {
		if current, _ := mc.CacheLookupAnswer(ctx, "/dir", linkedAnswer("f", 30, 300, 1)); current != nil {
			t.Errorf("the answer got back %+v", current)
		}
	}
	remove := func(mc *MetaCache) {
		event := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 20, EventNotification: &filer_pb.EventNotification{OldEntry: linkedAnswer("f", 10, 100, 2)}}
		if err := mc.ApplyMetadataResponse(ctx, event, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Errorf("the removal: %v", err)
		}
	}
	for name, steps := range map[string]func(mc *MetaCache){
		"answered after the removal":  func(mc *MetaCache) { remove(mc); answer(mc) },
		"answered before the removal": func(mc *MetaCache) { answer(mc); remove(mc) },
		"answered during a build": func(mc *MetaCache) {
			if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
				t.Errorf("begin build: %v", err)
			}
			answer(mc)
			if err := mc.DeleteFolderChildren(ctx, "/dir"); err != nil {
				t.Errorf("wipe: %v", err)
			}
			if err := mc.CompleteDirectoryBuild(ctx, "/dir", 25, nil); err != nil {
				t.Errorf("complete build: %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
			defer mc.Shutdown()
			if err := mc.InsertEntry(ctx, filer.FromPbEntry("/dir", linkedAnswer("f", 10, 100, 2)), 10); err != nil {
				t.Fatalf("insert f: %v", err)
			}
			steps(mc)
			if f, _, err := mc.FindEntry(ctx, "/dir/f"); err != filer_pb.ErrNotFound {
				t.Errorf("the removed name is %+v (%v)", f, err)
			}
		})
	}
}

// Whether the links counted in the record a file's names share are with or
// without a name that got another file is for the events to settle: an answer
// is not kept over such a name either, and the lookup answers with it.
func TestCacheLookupAnswerOverAHardLinkIsNotKept(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()
	for _, name := range []string{"f", "g"} {
		if err := mc.InsertEntry(ctx, filer.FromPbEntry("/dir", linkedAnswer(name, 10, 100, 2)), 10); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}
	for _, commitTsNs := range []int64{5, 20} {
		if current, _ := mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", commitTsNs, 200, 8)); current != nil {
			t.Errorf("the answer at %d got back the linked file, size %d", commitTsNs, current.FileSize)
		}
	}
	for _, name := range []string{"f", "g"} {
		entry, _, err := mc.FindEntry(ctx, util.FullPath("/dir").Child(name))
		if err != nil || entry.FileSize != 100 || entry.HardLinkCounter != 2 {
			t.Errorf("%s is %+v (%v), want the linked file of size 100 and 2 links", name, entry, err)
		}
	}
}

// The listing of a directory is not served when an answer newer than it could
// not be stored: the build fails like one that cannot store its events.
func TestBuildThatCannotStoreAnAnswerIsNotPublished(t *testing.T) {
	mc, store, _, _ := newFullDiskMetaCache(t, "/")
	defer mc.Shutdown()
	ctx := context.Background()
	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry("/dir", lookupAnswer("f", 40, 100, 7)), 40); err != nil {
		t.Fatalf("list f: %v", err)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8))
	store.full.Store(true)
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 50, nil); !errors.Is(err, errCacheDiskFull) {
		t.Errorf("complete build: %v, want %v", err, errCacheDiskFull)
	}
	if mc.isCachedFn("/dir") {
		t.Error("the directory is served from its listing")
	}
}

// The events a build held are handed to open handles once it completes, also
// when an answer could not be stored.
func TestBuildThatCannotStoreAnAnswerInvalidatesItsEvents(t *testing.T) {
	mc, store, _, invalidations := newFullDiskMetaCache(t, "/")
	defer mc.Shutdown()
	ctx := context.Background()
	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	event := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/dir",
		TsNs:              45,
		EventNotification: &filer_pb.EventNotification{NewEntry: lookupAnswer("g", 45, 100, 9)},
	}
	if err := mc.ApplyMetadataResponse(ctx, event, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply g: %v", err)
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8))
	mc.WaitForEntryInvalidations()
	before := countPath(invalidations.paths(), "/dir/g")
	store.full.Store(true)
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 50, nil); !errors.Is(err, errCacheDiskFull) {
		t.Errorf("complete build: %v, want %v", err, errCacheDiskFull)
	}
	mc.WaitForEntryInvalidations()
	if got := countPath(invalidations.paths(), "/dir/g"); got != before+1 {
		t.Errorf("invalidations of /dir/g: %d after the build, want %d", got, before+1)
	}
}

// unreadableStore fails the read of one path.
type unreadableStore struct {
	filer.VirtualFilerStore
	path util.FullPath
}

func (s *unreadableStore) FindEntry(ctx context.Context, fp util.FullPath) (*filer.Entry, error) {
	if fp == s.path {
		return nil, errCacheDiskFull
	}
	return s.VirtualFilerStore.FindEntry(ctx, fp)
}

// What the cache holds at the name cannot be read, so the answer is not stored
// and the listing goes: a read that works again would serve the older entry.
func TestCacheLookupAnswerOverAnUnreadableEntryDropsTheListing(t *testing.T) {
	mc, _, dropped, _ := newFullDiskMetaCache(t, "/", "/dir")
	defer mc.Shutdown()
	mc.CacheLookupAnswer(context.Background(), "/dir", lookupAnswer("f", 40, 100, 7))
	mc.localStore = &unreadableStore{VirtualFilerStore: mc.localStore, path: "/dir/f"}
	mc.CacheLookupAnswer(context.Background(), "/dir", lookupAnswer("f", 60, 200, 8))
	if got := dropped(); !sameDirs(got, []util.FullPath{"/dir"}) {
		t.Errorf("dropped the listings of %v, want /dir", got)
	}
}

// A lookup interrupted after the filer answered it does not cost the directory
// its listing, and the answer is kept.
func TestCacheLookupAnswerOfAnInterruptedLookup(t *testing.T) {
	mc, _, dropped, _ := newFullDiskMetaCache(t, "/", "/dir")
	defer mc.Shutdown()
	ctx, interrupt := context.WithCancel(context.Background())
	interrupt()
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("f", 60, 200, 8))
	if got := dropped(); len(got) != 0 {
		t.Errorf("dropped the listings of %v", got)
	}
	if f, _, err := mc.FindEntry(context.Background(), "/dir/f"); err != nil || f.FileSize != 200 {
		t.Errorf("the cache holds %+v (%v), want the answer of size 200", f, err)
	}
}
