package meta_cache

import (
	"context"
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
