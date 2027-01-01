package meta_cache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var linkedFileId = filer.HardLinkId{1, 2, 3, 4}

// linkedName is one name of a hard-linked file with links names. Its size
// tells the versions of the file apart.
func linkedName(path util.FullPath, id filer.HardLinkId, size uint64, links int32) *filer.Entry {
	return &filer.Entry{
		FullPath:        path,
		Attr:            filer.Attr{Crtime: time.Unix(1, 0), Mtime: time.Unix(int64(size), 0), Mode: 0100644, FileSize: size, Inode: 7},
		HardLinkId:      id,
		HardLinkCounter: links,
	}
}

// applyLinkedWrite applies a peer's write of the file through path at tsNs.
func applyLinkedWrite(t *testing.T, mc *MetaCache, tsNs int64, path util.FullPath, size uint64) {
	t.Helper()
	dir, name := path.DirAndName()
	written := linkedName(path, linkedFileId, size, 2).ToProtoEntry()
	if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
		Directory:         dir,
		TsNs:              tsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: name}, NewEntry: written},
	}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("write through %s at %d: %v", path, tsNs, err)
	}
}

// rebuildDir caches dir again the way doEnsureVisited does, from a listing
// that returns entries at snapshotTsNs.
func rebuildDir(t *testing.T, mc *MetaCache, dir util.FullPath, snapshotTsNs int64, entries ...*filer.Entry) {
	t.Helper()
	ctx := context.Background()
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatalf("begin the build of %s: %v", dir, err)
	}
	if err := mc.deleteFolderChildrenForRebuild(ctx, dir); err != nil {
		t.Fatalf("wipe %s: %v", dir, err)
	}
	for start := 0; start < len(entries); start += batchInsertSize {
		if err := mc.doBatchInsertEntries(ctx, entries[start:min(start+batchInsertSize, len(entries))]); err != nil {
			t.Fatalf("insert the listing of %s: %v", dir, err)
		}
	}
	if err := mc.CompleteDirectoryBuild(ctx, dir, snapshotTsNs, nil); err != nil {
		t.Fatalf("complete the build of %s: %v", dir, err)
	}
	if left := len(mc.listedHardLinks); left != 0 {
		t.Errorf("hard links of %d directories are still remembered after the build", left)
	}
}

func wantLinkedSize(t *testing.T, mc *MetaCache, when string, want uint64, paths ...util.FullPath) {
	t.Helper()
	for _, path := range paths {
		entry, _, err := mc.FindEntry(context.Background(), path)
		if err != nil {
			t.Fatalf("%s: find %s: %v", when, path, err)
		}
		if entry.FileSize != want {
			t.Errorf("%s: %s has the version of size %d, want %d", when, path, entry.FileSize, want)
		}
	}
}

// newLinkedFile returns a cache of /d1 and /d2 holding the file as /d1/f and
// /d2/f, its version of size 8 written at 100. expire drops a listing, as its
// TTL does.
func newLinkedFile(t *testing.T) (mc *MetaCache, expire func(dirs ...util.FullPath)) {
	t.Helper()
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d1": true, "/d2": true})
	t.Cleanup(mc.Shutdown)
	applyLinkedWrite(t, mc, 100, "/d1/f", 8)
	applyLinkedWrite(t, mc, 100, "/d2/f", 8)
	return mc, func(dirs ...util.FullPath) {
		for _, dir := range dirs {
			cached[dir] = false
		}
	}
}

// TestRebuildShowsTheListedHardLinkContent: the names of a hard-linked file
// share one record, and a read prefers it to the entry. A rebuild has to bring
// it up to the listing, or a change made while no name was cached stays hidden
// for good.
func TestRebuildShowsTheListedHardLinkContent(t *testing.T) {
	for _, snapshotTsNs := range []int64{300, 0} {
		t.Run(fmt.Sprintf("snapshot %d", snapshotTsNs), func(t *testing.T) {
			mc, expire := newLinkedFile(t)
			expire("/d1", "/d2")
			rebuildDir(t, mc, "/d1", snapshotTsNs, linkedName("/d1/f", linkedFileId, 24, 2))
			wantLinkedSize(t, mc, "after the rebuild of /d1", 24, "/d1/f")
			rebuildDir(t, mc, "/d2", snapshotTsNs, linkedName("/d2/f", linkedFileId, 24, 2))
			wantLinkedSize(t, mc, "after the rebuild of /d2", 24, "/d1/f", "/d2/f")

			var listed []uint64
			if _, err := mc.localStore.ListDirectoryEntries(context.Background(), "/d2", "", true, 10, func(entry *filer.Entry) (bool, error) {
				listed = append(listed, entry.FileSize)
				return true, nil
			}); err != nil || len(listed) != 1 || listed[0] != 24 {
				t.Errorf("listing of /d2 has sizes %v, %v; want [24]", listed, err)
			}
		})
	}
}

// TestWriteThroughANameNotCached: the names in cached directories show what
// was written through one whose directory is not cached. An append through them
// would otherwise start at the old end, over the bytes that were added.
func TestWriteThroughANameNotCached(t *testing.T) {
	mc, expire := newLinkedFile(t)
	expire("/d2")

	applyLinkedWrite(t, mc, 200, "/d2/f", 24)
	wantLinkedSize(t, mc, "after a write through /d2/f", 24, "/d1/f")
	applyLinkedWrite(t, mc, 150, "/d2/f", 16)
	wantLinkedSize(t, mc, "after an older event", 24, "/d1/f")
	applyLinkedWrite(t, mc, 0, "/d2/f", 32)
	wantLinkedSize(t, mc, "after a write without a position", 32, "/d1/f")
	applyLinkedWrite(t, mc, 210, "/d1/f", 40)
	wantLinkedSize(t, mc, "after a write through /d1/f", 40, "/d1/f")

	// Nothing is kept for a file none of whose names is cached.
	other := linkedName("/d2/other", filer.HardLinkId{5, 6, 7, 8}, 8, 2)
	if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
		Directory: "/d2", TsNs: 300, EventNotification: &filer_pb.EventNotification{NewEntry: other.ToProtoEntry()},
	}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	if record, err := mc.localStore.KvGet(context.Background(), other.HardLinkId); !errors.Is(err, filer.ErrKvNotFound) {
		t.Errorf("record of a file with no cached name: %d bytes, %v", len(record), err)
	}
}

// TestRebuildShowsTheListedLinkCount: a removal does not lower the count in
// the record, the next listing does.
func TestRebuildShowsTheListedLinkCount(t *testing.T) {
	mc, expire := newLinkedFile(t)
	if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
		Directory:         "/d1",
		TsNs:              200,
		EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "f"}},
	}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("remove /d1/f: %v", err)
	}
	expire("/d2")
	rebuildDir(t, mc, "/d2", 300, linkedName("/d2/f", linkedFileId, 24, 1))

	entry, _, err := mc.FindEntry(context.Background(), "/d2/f")
	if err != nil {
		t.Fatalf("find /d2/f: %v", err)
	}
	if entry.FileSize != 24 || entry.HardLinkCounter != 1 {
		t.Errorf("/d2/f has size %d and %d links, want 24 and 1", entry.FileSize, entry.HardLinkCounter)
	}
}

// TestRebuildDoesNotRollTheHardLinkContentBack: a cached name of the file
// reads the record all along, so a listing older than the record leaves it,
// and an event older than the listing does not undo it.
func TestRebuildDoesNotRollTheHardLinkContentBack(t *testing.T) {
	mc, expire := newLinkedFile(t)
	expire("/d1")
	applyLinkedWrite(t, mc, 400, "/d2/f", 40)
	rebuildDir(t, mc, "/d1", 300, linkedName("/d1/f", linkedFileId, 24, 2))
	wantLinkedSize(t, mc, "after a listing older than the record", 40, "/d1/f", "/d2/f")

	expire("/d1")
	rebuildDir(t, mc, "/d1", 600, linkedName("/d1/f", linkedFileId, 60, 2))
	wantLinkedSize(t, mc, "after a listing newer than the record", 60, "/d1/f", "/d2/f")
	applyLinkedWrite(t, mc, 500, "/d2/f", 50)
	wantLinkedSize(t, mc, "after an event older than the listing", 60, "/d1/f", "/d2/f")
}

// TestRebuildOrdersTheListedContentByItsCommit: a listing can hold content
// newer than its snapshot. Neither an event between the two nor a listing of
// the same snapshot that was read before the write rolls it back.
func TestRebuildOrdersTheListedContentByItsCommit(t *testing.T) {
	listed := func(path util.FullPath, commitTsNs int64, size uint64) *filer.Entry {
		entry := linkedName(path, linkedFileId, size, 2)
		entry.CommitTsNs = commitTsNs
		return entry
	}
	mc, expire := newLinkedFile(t)
	expire("/d1")
	rebuildDir(t, mc, "/d1", 300, listed("/d1/f", 400, 40))
	applyLinkedWrite(t, mc, 350, "/d2/g", 35)
	wantLinkedSize(t, mc, "after the event of a new name", 40, "/d1/f", "/d2/f", "/d2/g")

	expire("/d1", "/d2")
	rebuildDir(t, mc, "/d2", 500, listed("/d2/f", 600, 60))
	rebuildDir(t, mc, "/d1", 500, listed("/d1/f", 400, 40))
	wantLinkedSize(t, mc, "after the listing read before the write", 60, "/d1/f", "/d2/f")
}

// unfencedStore refuses the versions of hard links.
type unfencedStore struct {
	filer.VirtualFilerStore
}

func (s unfencedStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if strings.HasPrefix(string(key), entryVersionHardLinkPrefix) {
		return errCacheDiskFull
	}
	return s.VirtualFilerStore.KvPut(ctx, key, value)
}

// TestRebuildFailsWithoutTheVersionOfTheRecord: with the new content and no
// version, an older event would roll it back.
func TestRebuildFailsWithoutTheVersionOfTheRecord(t *testing.T) {
	mc, expire := newLinkedFile(t)
	expire("/d1")
	mc.localStore = unfencedStore{mc.localStore}
	ctx := context.Background()
	if err := mc.BeginDirectoryBuild(ctx, "/d1"); err != nil {
		t.Fatalf("begin the build: %v", err)
	}
	if err := mc.doBatchInsertEntries(ctx, []*filer.Entry{linkedName("/d1/f", linkedFileId, 24, 2)}); err != nil {
		t.Fatalf("insert the listing: %v", err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, "/d1", 300, nil); !errors.Is(err, errCacheDiskFull) {
		t.Errorf("complete the build: %v, want %v", err, errCacheDiskFull)
	}
}

// TestRebuildShowsTheListedContentOfManyHardLinks takes more than one batch.
func TestRebuildShowsTheListedContentOfManyHardLinks(t *testing.T) {
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	const files = 2*batchInsertSize + 10
	version := func(size uint64) (entries []*filer.Entry) {
		for i := 0; i < files; i++ {
			entries = append(entries, linkedName(util.FullPath(fmt.Sprintf("/d1/f%04d", i)), filer.HardLinkId(fmt.Sprintf("link%04d", i)), size, 2))
		}
		return entries
	}
	for _, entry := range version(8) {
		if err := mc.InsertEntry(context.Background(), entry, 100); err != nil {
			t.Fatalf("insert %s: %v", entry.FullPath, err)
		}
	}
	cached["/d1"] = false
	rebuildDir(t, mc, "/d1", 300, version(24)...)
	for _, entry := range version(24) {
		wantLinkedSize(t, mc, "after the rebuild", 24, entry.FullPath)
	}
}

// TestNameLinkedBeforeAListingLandsAfterIt: the event of a link made before
// the listing finds a newer version of the file. The name lands all the same,
// with the listed content.
func TestNameLinkedBeforeAListingLandsAfterIt(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d2": true})
	defer mc.Shutdown()
	rebuildDir(t, mc, "/d1", 300, linkedName("/d1/f", linkedFileId, 24, 2))
	applyLinkedWrite(t, mc, 200, "/d2/g", 24)
	wantLinkedSize(t, mc, "after the event of the link", 24, "/d1/f", "/d2/g")
}

// TestRebuildWithoutARecordKeepsTheListedContent: with no record, every name
// reads its own entry, so a delayed event for another name must not make the
// older copy the record.
func TestRebuildWithoutARecordKeepsTheListedContent(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	rebuildDir(t, mc, "/d2", 150, linkedName("/d2/f", linkedFileId, 8, 2))
	rebuildDir(t, mc, "/d1", 300, linkedName("/d1/f", linkedFileId, 24, 2))
	applyLinkedWrite(t, mc, 200, "/d2/f", 20)
	wantLinkedSize(t, mc, "after an event older than the listing", 24, "/d1/f", "/d2/f")
}

// TestDelayedEventForANameOfANewerHardLink: a peer takes the name /d1/f from the
// file at 200 and writes the file through another name at 300. The listing of
// that name arrives first. It says nothing about /d1/f, and the links it counts
// are without that name.
func TestDelayedEventForANameOfANewerHardLink(t *testing.T) {
	other := &filer_pb.Entry{Name: "f", CommitTsNs: 200, Attributes: &filer_pb.FuseAttributes{Crtime: 2, Mtime: 5, FileMode: 0100644, FileSize: 5, Inode: 9}}
	old := linkedName("/d1/f", linkedFileId, 8, 3).ToProtoEntry()
	for name, events := range map[string][]*filer_pb.EventNotification{
		"removed":           {{OldEntry: old}},
		"renamed over":      {{OldEntry: old}, {NewEntry: other, NewParentPath: "/d1"}},
		"replaced in place": {{OldEntry: old, NewEntry: other, NewParentPath: "/d1"}},
	} {
		t.Run(name, func(t *testing.T) {
			mc, expire := newLinkedFile(t)
			expire("/d2")
			listed := linkedName("/d2/f", linkedFileId, 24, 2)
			listed.CommitTsNs = 300
			rebuildDir(t, mc, "/d2", 400, listed)
			for i, event := range events {
				if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
					Directory: "/d1", TsNs: int64(200 + i), EventNotification: event,
				}, SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatalf("event %d: %v", i, err)
				}
			}
			if name == "removed" {
				if entry, _, err := mc.FindEntry(context.Background(), "/d1/f"); err != filer_pb.ErrNotFound {
					t.Errorf("the removed name is %+v (%v)", entry, err)
				}
			} else {
				wantLinkedSize(t, mc, "after the events", 5, "/d1/f")
			}
			wantLinkedSize(t, mc, "after the events", 24, "/d2/f")
			if entry, _, err := mc.FindEntry(context.Background(), "/d2/f"); err != nil || entry.HardLinkCounter != 2 {
				t.Errorf("/d2/f is %+v (%v), want the 2 links listed", entry, err)
			}
		})
	}
}

// TestSectionRefreshOfNamesOfANewerHardLink: the same for a section listed
// before the write: it takes the names off the file and leaves the count.
func TestSectionRefreshOfNamesOfANewerHardLink(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()
	buildSectionedDir(t, mc, "/dir", 100, []string{"m"})
	for _, path := range []util.FullPath{"/dir/a", "/dir/b", "/dir/q"} {
		applyLinkedWrite(t, mc, 200, path, 8)
	}
	written := linkedName("/dir/q", linkedFileId, 24, 1)
	written.CommitTsNs = 600
	if err := mc.InsertEntry(ctx, written, 600); err != nil {
		t.Fatalf("write through q: %v", err)
	}
	if err := mc.enqueueAndWait(ctx, metadataApplyRequest{
		kind:      metadataSectionRefresh,
		buildPath: "/dir",
		refresh:   &sectionRefresh{hi: "m", snapshotTsNs: 500, entries: []*filer.Entry{linkedName("/dir/a", nil, 5, 0)}},
	}); err != nil {
		t.Fatalf("refresh: %v", err)
	}

	wantLinkedSize(t, mc, "after the refresh", 5, "/dir/a")
	if entry, _, err := mc.FindEntry(ctx, "/dir/b"); err != filer_pb.ErrNotFound {
		t.Errorf("the name the listing did not have is %+v (%v)", entry, err)
	}
	if _, err := mc.localStore.KvGet(ctx, linkedFileId); err != nil {
		t.Errorf("the record of the file is gone: %v", err)
	}
	if entry, _, err := mc.FindEntry(ctx, "/dir/q"); err != nil || entry.FileSize != 24 || entry.HardLinkCounter != 1 {
		t.Errorf("q is %+v (%v), want size 24 and 1 link", entry, err)
	}
}

// TestSectionRefreshOrdersTheListedContentByItsCommit: an event between the
// snapshot of a section's listing and the content it listed does not roll that
// content back through another name.
func TestSectionRefreshOrdersTheListedContentByItsCommit(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	buildSectionedDir(t, mc, "/dir", 100, []string{"m"})
	applyLinkedWrite(t, mc, 200, "/dir/q", 8)
	listed := linkedName("/dir/b", linkedFileId, 24, 2)
	listed.CommitTsNs = 600
	if err := mc.enqueueAndWait(context.Background(), metadataApplyRequest{
		kind:      metadataSectionRefresh,
		buildPath: "/dir",
		refresh:   &sectionRefresh{hi: "m", snapshotTsNs: 500, entries: []*filer.Entry{listed}},
	}); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	applyLinkedWrite(t, mc, 550, "/dir/q", 20)
	wantLinkedSize(t, mc, "after an event older than the listed content", 24, "/dir/b", "/dir/q")
}

// refreshSection applies the listing of the names below m of /dir.
func refreshSection(t *testing.T, mc *MetaCache, snapshotTsNs int64, entries ...*filer.Entry) {
	t.Helper()
	if err := mc.enqueueAndWait(context.Background(), metadataApplyRequest{
		kind:      metadataSectionRefresh,
		buildPath: "/dir",
		refresh:   &sectionRefresh{hi: "m", snapshotTsNs: snapshotTsNs, entries: entries},
	}); err != nil {
		t.Fatalf("refresh at %d: %v", snapshotTsNs, err)
	}
}

// TestListedContentNewerThanTheRecord: a listing brought content newer than its
// snapshot. What is read after that write is newer still, also where the
// snapshot of the read is older than the write.
func TestListedContentNewerThanTheRecord(t *testing.T) {
	listed := func(commitTsNs int64, size uint64) *filer.Entry {
		entry := linkedName("/dir/b", linkedFileId, size, 2)
		entry.CommitTsNs = commitTsNs
		return entry
	}
	for name, read := range map[string]func(t *testing.T, mc *MetaCache, snapshotTsNs int64, entry *filer.Entry){
		"by a section refresh": func(t *testing.T, mc *MetaCache, snapshotTsNs int64, entry *filer.Entry) {
			refreshSection(t, mc, snapshotTsNs, entry)
		},
		"for a sibling of a new link": func(t *testing.T, mc *MetaCache, snapshotTsNs int64, entry *filer.Entry) {
			if err := mc.UpdateEntryChecked(context.Background(), entry, snapshotTsNs); err != nil {
				t.Fatalf("update at %d: %v", snapshotTsNs, err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
			defer mc.Shutdown()
			buildSectionedDir(t, mc, "/dir", 100, []string{"m"})
			applyLinkedWrite(t, mc, 200, "/dir/q", 8)
			refreshSection(t, mc, 500, listed(600, 24))

			read(t, mc, 550, listed(650, 40))
			wantLinkedSize(t, mc, "after the newer content", 40, "/dir/b", "/dir/q")
			applyLinkedWrite(t, mc, 620, "/dir/q", 30)
			wantLinkedSize(t, mc, "after an event older than that", 40, "/dir/b", "/dir/q")
			read(t, mc, 560, listed(610, 28))
			wantLinkedSize(t, mc, "after content read before it", 40, "/dir/b", "/dir/q")
		})
	}
}

// TestSectionRefreshKeepsTheListedLinkCount: the count a section lists for a
// file is without the names that left it before the listing.
func TestSectionRefreshKeepsTheListedLinkCount(t *testing.T) {
	for name, others := range map[string][]*filer.Entry{
		"removed":  nil,
		"replaced": {linkedName("/dir/c", nil, 5, 0)},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
			defer mc.Shutdown()
			buildSectionedDir(t, mc, "/dir", 100, []string{"m"})
			for _, path := range []util.FullPath{"/dir/a", "/dir/c", "/dir/q"} {
				applyLinkedWrite(t, mc, 200, path, 8)
			}
			refreshSection(t, mc, 500, append([]*filer.Entry{linkedName("/dir/a", linkedFileId, 8, 2)}, others...)...)
			for _, path := range []util.FullPath{"/dir/a", "/dir/q"} {
				if entry, _, err := mc.FindEntry(context.Background(), path); err != nil || entry.HardLinkCounter != 2 {
					t.Errorf("%s is %+v (%v), want the 2 links listed", path, entry, err)
				}
			}
		})
	}
}

// TestCheckedUpdateFailsWithoutTheVersionOfTheRecord: an update that stores
// the content of a hard link but not its version fails, and its listing is
// read again.
func TestCheckedUpdateFailsWithoutTheVersionOfTheRecord(t *testing.T) {
	ctx := context.Background()
	mc, _, dropped, _ := newFullDiskMetaCache(t, "/", "/d")
	defer mc.Shutdown()
	if err := mc.InsertEntry(ctx, linkedName("/d/f", linkedFileId, 8, 2), 100); err != nil {
		t.Fatalf("insert: %v", err)
	}
	mc.localStore = unfencedStore{mc.localStore}
	if err := mc.UpdateEntryChecked(ctx, linkedName("/d/f", linkedFileId, 24, 2), 200); !errors.Is(err, errCacheDiskFull) {
		t.Errorf("update: %v, want %v", err, errCacheDiskFull)
	}
	if got := dropped(); len(got) != 1 || got[0] != "/d" {
		t.Errorf("dropped the listings of %v, want [/d]", got)
	}
}

// TestLinkRefreshDuringARebuild: a link at 200 refreshes the file's other names
// while the directory of one is read again. The end of the build puts the row
// of the listed name in the shared record, so the refresh must leave the listed
// content there, and the new count.
func TestLinkRefreshDuringARebuild(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		listedTsNs, snapshotTsNs int64
		listedLinks, wantLinks   int32
		refresh                  func(mc *MetaCache) error
	}{
		"with content looked up before a write": {250, 300, 3, 3, func(mc *MetaCache) error {
			lookedUp := linkedName("/d2/f", linkedFileId, 16, 3)
			lookedUp.CommitTsNs = 150
			return mc.UpdateEntryChecked(ctx, lookedUp, 200)
		}},
		"after a failed lookup": {150, 160, 2, 3, func(mc *MetaCache) error {
			return mc.UpdateHardLinkCount(ctx, "/d2/f", linkedFileId, 3, time.Unix(50, 0), 200)
		}},
		"after a failed lookup, listed after a later link": {250, 300, 4, 4, func(mc *MetaCache) error {
			return mc.UpdateHardLinkCount(ctx, "/d2/f", linkedFileId, 3, time.Unix(50, 0), 200)
		}},
		"after a failed lookup, listed after a later delete": {150, 300, 2, 2, func(mc *MetaCache) error {
			if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{
				Directory: "/d1", TsNs: 250, EventNotification: &filer_pb.EventNotification{OldEntry: linkedName("/d1/g", linkedFileId, 24, 3).ToProtoEntry()},
			}, SubscriberMetadataResponseApplyOptions); err != nil {
				return err
			}
			return mc.UpdateHardLinkCount(ctx, "/d2/f", linkedFileId, 3, time.Unix(50, 0), 200)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			mc, expire := newLinkedFile(t)
			expire("/d2")
			if err := mc.BeginDirectoryBuild(ctx, "/d2"); err != nil {
				t.Fatalf("begin: %v", err)
			}
			if err := mc.deleteFolderChildrenForRebuild(ctx, "/d2"); err != nil {
				t.Fatalf("wipe: %v", err)
			}
			listed := linkedName("/d2/f", linkedFileId, 24, tc.listedLinks)
			listed.CommitTsNs = tc.listedTsNs
			if err := mc.doBatchInsertEntries(ctx, []*filer.Entry{listed}); err != nil {
				t.Fatalf("insert the listing: %v", err)
			}
			if err := tc.refresh(mc); err != nil {
				t.Fatalf("refresh: %v", err)
			}
			if err := mc.CompleteDirectoryBuild(ctx, "/d2", tc.snapshotTsNs, nil); err != nil {
				t.Fatalf("complete: %v", err)
			}
			wantLinkedSize(t, mc, "after the rebuild", 24, "/d1/f", "/d2/f")
			if entry, _, err := mc.FindEntry(ctx, "/d1/f"); err != nil || entry.HardLinkCounter != tc.wantLinks {
				t.Errorf("/d1/f is %+v (%v), want %d links", entry, err, tc.wantLinks)
			}
		})
	}
}

// TestDeleteOfANameCountsItOff: the other names of a hard-linked file show one
// link less once the delete of a name arrives, whether or not that name's
// directory is cached. No event says so for each of them. The delete says
// nothing about the content: a write from before it can arrive later.
func TestDeleteOfANameCountsItOff(t *testing.T) {
	linked := func(size uint64, tsNs int64, links int32) *filer_pb.Entry {
		entry := linkedName("/d/f", linkedFileId, size, links)
		entry.CommitTsNs = tsNs
		return entry.ToProtoEntry()
	}
	type event struct {
		dir      string
		tsNs     int64
		old, new *filer_pb.Entry
	}
	deleted := func(tsNs int64, links int32) event { return event{"/d2", tsNs, linked(8, 100, links), nil} }
	written := func(tsNs int64, links int32) event {
		return event{"/d1", tsNs, linked(8, 100, links), linked(24, tsNs, links)}
	}
	for _, tc := range []struct {
		name      string
		uncached  bool
		events    []event
		wantSize  uint64
		wantLinks int32
	}{
		{"cached directory", false, []event{deleted(200, 4)}, 8, 3},
		{"directory not cached", true, []event{deleted(200, 4)}, 8, 3},
		{"after links not heard of", false, []event{deleted(200, 6)}, 8, 5},
		{"then an earlier write", false, []event{deleted(200, 4), written(150, 4)}, 24, 3},
		{"then an earlier delete", true, []event{deleted(200, 3), deleted(150, 4)}, 8, 2},
		{"then a new link", false, []event{deleted(200, 4), written(250, 4)}, 24, 4},
		{"earlier than the record", true, []event{written(250, 4), deleted(200, 4)}, 24, 4},
		{"without a position", false, []event{deleted(0, 4)}, 8, 4},
		{"by name only", false, []event{{"/d2", 200, &filer_pb.Entry{Name: "f"}, nil}}, 8, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d1": true, "/d2": !tc.uncached})
			t.Cleanup(mc.Shutdown)
			ctx := context.Background()
			apply := func(e event, options MetadataResponseApplyOptions) {
				t.Helper()
				if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{
					Directory: e.dir, TsNs: e.tsNs, EventNotification: &filer_pb.EventNotification{OldEntry: e.old, NewEntry: e.new},
				}, options); err != nil {
					t.Fatal(err)
				}
			}
			for _, dir := range []string{"/d1", "/d2"} {
				apply(event{dir, 100, nil, linked(8, 100, 4)}, SubscriberMetadataResponseApplyOptions)
			}
			for _, e := range tc.events {
				// The mount applies its own change, and the subscription sends it again.
				apply(e, LocalMetadataResponseApplyOptions)
				apply(e, SubscriberMetadataResponseApplyOptions)
			}
			entry, _, err := mc.FindEntry(ctx, "/d1/f")
			if err != nil {
				t.Fatal(err)
			}
			if entry.FileSize != tc.wantSize || entry.HardLinkCounter != tc.wantLinks {
				t.Errorf("/d1/f has size %d and %d links, want %d and %d", entry.FileSize, entry.HardLinkCounter, tc.wantSize, tc.wantLinks)
			}
		})
	}
}

// TestListingFromBeforeADeleteKeepsTheLinkCount: a listing taken before a
// delete brings the content it has, not the count of then.
func TestListingFromBeforeADeleteKeepsTheLinkCount(t *testing.T) {
	for name, list := range map[string]func(*testing.T, *MetaCache, *filer.Entry){
		"rebuild": func(t *testing.T, mc *MetaCache, listed *filer.Entry) { rebuildDir(t, mc, "/dir", 200, listed) },
		"section": func(t *testing.T, mc *MetaCache, listed *filer.Entry) { refreshSection(t, mc, 200, listed) },
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
			defer mc.Shutdown()
			buildSectionedDir(t, mc, "/dir", 100, []string{"m"})
			applyLinkedWrite(t, mc, 110, "/dir/a", 8)
			applyLinkedWrite(t, mc, 110, "/dir/q", 8)
			if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/dir", TsNs: 300, EventNotification: &filer_pb.EventNotification{OldEntry: linkedName("/dir/q", linkedFileId, 24, 2).ToProtoEntry()},
			}, SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			list(t, mc, linkedName("/dir/a", linkedFileId, 24, 2))
			wantLinkedSize(t, mc, "after the listing", 24, "/dir/a")
			if entry, _, err := mc.FindEntry(context.Background(), "/dir/a"); err != nil || entry.HardLinkCounter != 1 {
				t.Errorf("/dir/a after the listing: %+v, %v; want 1 link", entry, err)
			}
		})
	}
}

// TestRenameOfANameKeepsTheLinkCount: a rename into or out of a directory whose
// listing is being read is applied in two halves, and the half that removes the
// old name takes no link off the file.
func TestRenameOfANameKeepsTheLinkCount(t *testing.T) {
	ctx := context.Background()
	for _, building := range []util.FullPath{"/d2", "/d3"} {
		for name, end := range map[string]func(mc *MetaCache) error{
			"completed": func(mc *MetaCache) error { return mc.CompleteDirectoryBuild(ctx, building, 150, nil) },
			"aborted":   func(mc *MetaCache) error { return mc.AbortDirectoryBuild(ctx, building) },
		} {
			t.Run(string(building)+" "+name, func(t *testing.T) {
				mc, _ := newLinkedFile(t)
				wantLinks := func(when string) {
					t.Helper()
					if entry, _, err := mc.FindEntry(ctx, "/d1/f"); err != nil || entry.HardLinkCounter != 2 {
						t.Errorf("%s: /d1/f is %+v (%v), want 2 links", when, entry, err)
					}
				}
				if err := mc.BeginDirectoryBuild(ctx, building); err != nil {
					t.Fatal(err)
				}
				if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{
					Directory: "/d2", TsNs: 200, EventNotification: &filer_pb.EventNotification{
						OldEntry:      linkedName("/d2/f", linkedFileId, 8, 2).ToProtoEntry(),
						NewEntry:      linkedName("/d3/f", linkedFileId, 8, 2).ToProtoEntry(),
						NewParentPath: "/d3",
					},
				}, SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatal(err)
				}
				wantLinks("after the rename")
				if err := end(mc); err != nil {
					t.Fatal(err)
				}
				wantLinks("after the build")
			})
		}
	}
}

// While a filer is asked for the count, a rebuild lists the file with the link
// that another client has made since.
func TestCountOfALookupLeavesTheCountListedSince(t *testing.T) {
	ctx := context.Background()
	mc, expire := newLinkedFile(t)
	expire("/d2")
	if err := mc.BeginDirectoryBuild(ctx, "/d2"); err != nil {
		t.Fatal(err)
	}
	before := mc.LinkCountState(ctx, "/d2/f", linkedFileId)
	if err := mc.deleteFolderChildrenForRebuild(ctx, "/d2"); err != nil {
		t.Fatal(err)
	}
	listed := linkedName("/d2/f", linkedFileId, 24, 3)
	listed.CommitTsNs = 250
	if err := mc.doBatchInsertEntries(ctx, []*filer.Entry{listed}); err != nil {
		t.Fatal(err)
	}
	if taken, err := mc.TakeHardLinkCount(ctx, "/d2/f", linkedFileId, 2, time.Unix(50, 0), before); taken || err != nil {
		t.Fatalf("the count is taken: %v (%v), want it refused", taken, err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, "/d2", 300, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []util.FullPath{"/d1/f", "/d2/f"} {
		if entry, _, err := mc.FindEntry(ctx, path); err != nil || entry.HardLinkCounter != 3 {
			t.Errorf("%s is %+v (%v), want 3 links", path, entry, err)
		}
	}
}

// lockCheckingBatchStore reports a listing that is stored without the lock.
type lockCheckingBatchStore struct {
	metaBatchStore
	mc *MetaCache
	t  *testing.T
}

func (s *lockCheckingBatchStore) BatchInsertEntries(ctx context.Context, entries []*filer.Entry) error {
	if s.mc.TryLock() {
		s.mc.Unlock()
		s.t.Error("a link count can be read before the listed row and written back over it")
	}
	return s.metaBatchStore.BatchInsertEntries(ctx, entries)
}

func TestListingWaitsForALinkCountUpdate(t *testing.T) {
	mc, _ := newLinkedFile(t)
	mc.batchStore = &lockCheckingBatchStore{mc.batchStore, mc, t}
	if err := mc.doBatchInsertEntries(context.Background(), []*filer.Entry{linkedName("/d2/f", linkedFileId, 24, 3)}); err != nil {
		t.Fatal(err)
	}
}
