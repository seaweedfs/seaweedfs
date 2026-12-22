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

// linkedAnswer is the filer's entry for one name of a hard-linked file.
func linkedAnswer(name string, commitTsNs int64, size uint64, links int32) *filer_pb.Entry {
	answer := lookupAnswer(name, commitTsNs, size, 7)
	answer.HardLinkId, answer.HardLinkCounter = []byte{1, 2, 3, 4}, links
	return answer
}

// newLeftHardLink returns a cache of /dir where a, b and c were names of one
// file. A peer put another file at a at 20 and wrote the linked one through b
// at 30, and only the answer to a lookup of b was seen here.
func newLeftHardLink(t *testing.T) *MetaCache {
	t.Helper()
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	t.Cleanup(mc.Shutdown)
	for _, name := range []string{"a", "b", "c"} {
		mc.CacheLookupAnswer(context.Background(), "/dir", linkedAnswer(name, 10, 100, 3))
	}
	mc.CacheLookupAnswer(context.Background(), "/dir", linkedAnswer("b", 30, 300, 2))
	return mc
}

func wantLeftHardLink(t *testing.T, mc *MetaCache) {
	t.Helper()
	ctx := context.Background()
	if a, _, err := mc.FindEntry(ctx, "/dir/a"); err != nil || a.FileSize != 200 || len(a.HardLinkId) != 0 {
		t.Errorf("a is %+v (%v), want the file of size 200 put there at 20", a, err)
	}
	for _, name := range []string{"b", "c"} {
		entry, _, err := mc.FindEntry(ctx, util.FullPath("/dir").Child(name))
		if err != nil || entry.FileSize != 300 || entry.HardLinkCounter != 2 {
			t.Errorf("%s is %+v (%v), want size 300 and 2 links", name, entry, err)
		}
	}
}

// The names of a hard-linked file read one record, the commit stamp in it
// included. It says nothing about a name that has left the file, and the links
// it counts are without that name already.
func TestCacheLookupAnswerForANameThatLeftItsHardLink(t *testing.T) {
	mc := newLeftHardLink(t)
	if current, _ := mc.CacheLookupAnswer(context.Background(), "/dir", lookupAnswer("a", 20, 200, 8)); current != nil {
		t.Fatalf("the lookup of a got back the file that left the name, size %d", current.FileSize)
	}
	wantLeftHardLink(t, mc)
}

// The same for the events of the peer's rename over a, which come after the
// answer for b.
func TestEventsForANameThatLeftItsHardLink(t *testing.T) {
	mc := newLeftHardLink(t)
	for _, event := range []*filer_pb.SubscribeMetadataResponse{
		{Directory: "/dir", TsNs: 19, EventNotification: &filer_pb.EventNotification{OldEntry: linkedAnswer("a", 10, 100, 3)}},
		{Directory: "/dir", TsNs: 20, EventNotification: &filer_pb.EventNotification{NewEntry: lookupAnswer("a", 20, 200, 8), NewParentPath: "/dir"}},
	} {
		if err := mc.ApplyMetadataResponse(context.Background(), event, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("event at %d: %v", event.TsNs, err)
		}
	}
	wantLeftHardLink(t, mc)
}

// Where the shared record is from before the name left, the insert counts it off.
func TestCacheLookupAnswerCountsANameOffItsHardLink(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()
	for _, name := range []string{"a", "b", "c"} {
		mc.CacheLookupAnswer(ctx, "/dir", linkedAnswer(name, 10, 100, 3))
	}
	mc.CacheLookupAnswer(ctx, "/dir", lookupAnswer("a", 20, 200, 8))
	if b, _, err := mc.FindEntry(ctx, "/dir/b"); err != nil || b.FileSize != 100 || b.HardLinkCounter != 2 {
		t.Errorf("b is %+v (%v), want size 100 and 2 links", b, err)
	}
}

// A lookup of the same file does get the newer content back.
func TestCacheLookupAnswerOlderThanTheHardLinksContent(t *testing.T) {
	mc := newLeftHardLink(t)
	current, _ := mc.CacheLookupAnswer(context.Background(), "/dir", linkedAnswer("c", 25, 250, 2))
	if current == nil || current.FileSize != 300 {
		t.Fatalf("the lookup of c got back %+v, want the content of size 300", current)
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
