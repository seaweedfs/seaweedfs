package mount

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// openUnpublishedCreate sets up the handle Create leaves for a deferred
// create: dirty, with no base, holding writes the filer has not seen.
func openUnpublishedCreate(t *testing.T, wfs *WFS, path util.FullPath, data []byte) (*FileHandle, uint64) {
	t.Helper()
	inode := wfs.inodeToPath.Lookup(path, time.Now().Unix(), false, false, 0, true)
	_, name := path.DirAndName()
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: inode, Crtime: 1, Mtime: 1},
	}, 0, 0)
	fh.RememberPath(path)
	fh.dirtyMetadata = true
	fh.baseEntry.Store(nil)
	if len(data) > 0 {
		if _, err := fh.dirtyPages.AddPage(0, data, true, time.Now().UnixNano()); err != nil {
			t.Fatalf("AddPage: %v", err)
		}
	}
	fh.UpdateEntry(func(entry *filer_pb.Entry) {
		entry.Attributes.FileSize = uint64(len(data))
	})
	return fh, inode
}

func applyPeerEvent(t *testing.T, wfs *WFS, resp *filer_pb.SubscribeMetadataResponse) {
	t.Helper()
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// cacheInRoot puts entry into the cached listing of the root.
func cacheInRoot(t *testing.T, wfs *WFS, entry *filer_pb.Entry) {
	t.Helper()
	wfs.inodeToPath.MarkChildrenCached("/")
	if entry.Attributes == nil {
		entry.Attributes = &filer_pb.FuseAttributes{FileMode: 0o600, Crtime: 5, Mtime: 5}
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), 1<<40); err != nil {
		t.Fatalf("cache /%s: %v", entry.Name, err)
	}
}

func wantInodeAt(t *testing.T, wfs *WFS, path util.FullPath, want uint64) {
	t.Helper()
	if got, _ := wfs.inodeToPath.GetInode(path); got != want {
		t.Fatalf("%s resolves to inode %d, want %d", path, got, want)
	}
}

// requireWritesKept checks the handle still holds its own unflushed writes,
// its own entry and no base, so its flush stays a create-if-not-exists.
func requireWritesKept(t *testing.T, fh *FileHandle, pages *PageWriter, data []byte) {
	t.Helper()
	if fh.dirtyPages != pages {
		t.Fatal("the handle's unflushed writes were discarded")
	}
	buf := make([]byte, len(data))
	if maxStop, err := fh.dirtyPages.ReadDirtyDataAt(buf, 0, time.Now().UnixNano()); err != nil || maxStop != int64(len(data)) || !bytes.Equal(buf, data) {
		t.Fatalf("dirty data = %q (maxStop %d, err %v), want %q", buf, maxStop, err, data)
	}
	if fh.baseEntry.Load() != nil {
		t.Fatal("the handle took the peer's entry as its base")
	}
	if size := fh.GetEntry().GetEntry().Attributes.FileSize; size != uint64(len(data)) {
		t.Fatalf("live entry size = %d, want %d", size, len(data))
	}
	if fh.isDeleted {
		t.Fatal("the handle was marked deleted; its flush would be skipped")
	}
}

// Two mounts create the same name, each before the other publishes. The
// peer's create reaching this mount must not replace the writes of the file
// this mount created: its flush then publishes nothing and close() succeeds
// although the writes are gone.
func TestPeerCreateKeepsUnpublishedCreateWrites(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fh, inode := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	pages := fh.dirtyPages

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{
				Name:       "file",
				Attributes: &filer_pb.FuseAttributes{FileSize: 10, Inode: inode + 1000, Crtime: 2, Mtime: 2},
			},
			NewParentPath: "/dir",
		},
	})

	requireWritesKept(t, fh, pages, []byte("BBBB"))
}

// The peer deleted its own file at the name; the file this mount created was
// never on the filer and is not unlinked.
func TestPeerDeleteDoesNotUnlinkUnpublishedCreate(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	pages := fh.dirtyPages

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "file"},
		},
	})

	requireWritesKept(t, fh, pages, []byte("BBBB"))
}

// The peer renamed its own file away from the name; the file this mount
// created stays on its name instead of following the peer's file.
func TestPeerRenameAwayLeavesUnpublishedCreateOnItsName(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	path := util.FullPath("/dir/file")
	fh, inode := openUnpublishedCreate(t, wfs, path, []byte("BBBB"))
	pages := fh.dirtyPages

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file"},
			NewEntry:      &filer_pb.Entry{Name: "moved", Attributes: &filer_pb.FuseAttributes{FileSize: 10}},
			NewParentPath: "/dir",
		},
	})

	requireWritesKept(t, fh, pages, []byte("BBBB"))
	if got, status := wfs.inodeToPath.GetPath(inode); status != fuse.OK || got != path {
		t.Fatalf("inode resolves to %q (%v), want %s", got, status, path)
	}
}

// The peer renamed another file onto the name. That replaces nothing of the
// file this mount created, so its handle is not marked deleted; its flush is
// refused instead of skipped, so the writes are not dropped silently.
func TestPeerRenameOntoUnpublishedCreateDoesNotMarkItDeleted(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	pages := fh.dirtyPages
	wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), time.Now().Unix(), false, false, 0, true)

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "other"},
			NewEntry:      &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileSize: 10}},
			NewParentPath: "/dir",
		},
	})

	requireWritesKept(t, fh, pages, []byte("BBBB"))
}

// Another mount renames /dir/other over /dir/file, which is open here with the
// attributes held. The renamed file may be open by its old name as well. With
// link, both are the hard link of that id.
func peerRenameOntoOpenFile(t *testing.T, held, renamed *filer_pb.FuseAttributes, sourceOpen bool, link ...byte) (*WFS, *FileHandle) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	target := wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 42, true)
	source := wfs.inodeToPath.Lookup("/dir/other", 2, false, false, 43, true)
	if sourceOpen {
		wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: proto.Clone(renamed).(*filer_pb.FuseAttributes), HardLinkId: link}, 0, 0)
	}
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, target, &filer_pb.Entry{Name: "file", Attributes: held, HardLinkId: link}, 0, 0)
	fh.RememberPath("/dir/file")
	fh.dirtyMetadata = true
	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "other", Attributes: renamed, HardLinkId: link},
			NewEntry:      &filer_pb.Entry{Name: "file", Attributes: renamed, HardLinkId: link},
			NewParentPath: "/dir",
		},
	})
	return wfs, fh
}

// The name was opened here after the rename and before its event: the cache or
// the filer had the renamed file there already, and it was opened under the
// inode of the file before it. The handle goes on with it.
func TestPeerRenameOntoANameOpenedSince(t *testing.T) {
	for _, sourceOpen := range []bool{false, true} {
		t.Run(fmt.Sprintf("source open %v", sourceOpen), func(t *testing.T) {
			wfs, fh := peerRenameOntoOpenFile(t, &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}, &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}, sourceOpen)
			if fh.isDeleted {
				t.Fatal("the handle of the renamed file was marked deleted: its writes are dropped")
			}
			if got := fh.FullPath(); got != "/dir/file" {
				t.Fatalf("the handle publishes at %q, want /dir/file", got)
			}
			if inode, _ := wfs.inodeToPath.GetInode("/dir/file"); !sourceOpen && inode != fh.inode {
				t.Fatalf("/dir/file goes by inode %d, want the open one, %d", inode, fh.inode)
			}
			if inode, found := wfs.inodeToPath.GetInode("/dir/other"); found {
				t.Fatalf("the vacated /dir/other still goes by inode %d", inode)
			}
		})
	}
}

// As for a hard link, which has no inode number to go by.
func TestPeerRenameOfAHardLinkOntoANameOpenedSince(t *testing.T) {
	for _, sourceOpen := range []bool{false, true} {
		attributes := &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}
		if _, fh := peerRenameOntoOpenFile(t, attributes, attributes, sourceOpen, 1); fh.isDeleted {
			t.Errorf("source open %v: the handle of the renamed file was marked deleted: its writes are dropped", sourceOpen)
		}
	}
}

// An open by the old name read it before a peer's rename over the open
// /dir/file took it away, and made its handle once the rename's event had
// looked for one. That handle follows the file to its new name.
func TestPeerRenameOntoANameOpenedSinceMovesASourceOpenedMeanwhile(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	renamed := &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}
	target := wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 42, true)
	targetFh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, target, &filer_pb.Entry{Name: "file", Attributes: proto.Clone(renamed).(*filer_pb.FuseAttributes)}, 0, 0)
	targetFh.RememberPath("/dir/file")
	source := wfs.inodeToPath.Lookup("/dir/other", 2, false, false, 43, true)
	rename := meta_cache.EntryInvalidation{Path: "/dir/other", RenamedTo: "/dir/file", Inode: 43, Crtime: 2, TsNs: 1500}
	if !wfs.holdsFileAt(rename.RenamedTo, rename) {
		t.Fatal("the handle at /dir/file does not hold the renamed file")
	}
	sourceFh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: proto.Clone(renamed).(*filer_pb.FuseAttributes)}, 0, 0)
	sourceFh.RememberPath("/dir/other")
	if !wfs.dropVacatedName(rename, 0) {
		t.Fatal("the vacated /dir/other was not dropped")
	}
	if got := sourceFh.FullPath(); got != "/dir/file" {
		t.Fatalf("the handle opened by the old name publishes at %q, want /dir/file", got)
	}
	if got := targetFh.FullPath(); got != "/dir/file" {
		t.Fatalf("the handle at the new name publishes at %q, want /dir/file", got)
	}
}

// With the writeback cache, the handle opened by the old name meanwhile
// publishes its change at the new name after close, though the handle there
// keeps the name's inode.
func TestPeerRenameOntoANameOpenedSincePublishesASourceOpenedMeanwhile(t *testing.T) {
	wfs, fake, _ := newNoReplaceRename(t)
	fake.mu.Lock()
	moved := fake.entries["/checkpoints/a"]
	delete(fake.entries, "/checkpoints/a")
	moved.Name = "b"
	fake.entries["/checkpoints/b"] = moved
	fake.mu.Unlock()
	openWritebackHandle(t, wfs, fake, "/checkpoints/b", 42)
	opened := fake.stored("/checkpoints/b")
	opened.Name = "a"
	wfs.inodeToPath.Lookup("/checkpoints/a", time.Now().Unix(), false, false, 43, true)
	sourceFh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, 43, opened, 0, 0)
	sourceFh.RememberPath("/checkpoints/a")
	sourceFh.writebackContentError = new(atomic.Bool)
	rename := meta_cache.EntryInvalidation{Path: "/checkpoints/a", RenamedTo: "/checkpoints/b", Inode: 11, Crtime: 1, TsNs: 1500}
	if !wfs.holdsFileAt(rename.RenamedTo, rename) || !wfs.dropVacatedName(rename, 0) {
		t.Fatal("the vacated /checkpoints/a was not dropped")
	}
	changeAndClose(wfs, sourceFh)
	if b := fake.stored("/checkpoints/b"); b.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("b at the filer after the deferred flush = %v, want mode 0600", b.GetAttributes())
	}
}

// A peer renamed /dir/other over the open /dir/file and created another file
// at /dir/other, and a writer opened that one by the old name once the rename's
// event had looked for a handle. Its handle keeps the name.
func TestPeerRenameOntoANameOpenedSinceKeepsAnotherFileOpenedAtTheOldName(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	renamed := &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}
	target := wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 42, true)
	targetFh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, target, &filer_pb.Entry{Name: "file", Attributes: proto.Clone(renamed).(*filer_pb.FuseAttributes)}, 0, 0)
	targetFh.RememberPath("/dir/file")
	source := wfs.inodeToPath.Lookup("/dir/other", 2, false, false, 43, true)
	rename := meta_cache.EntryInvalidation{Path: "/dir/other", RenamedTo: "/dir/file", Inode: 43, Crtime: 2, TsNs: 1500}
	successorFh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 44, Crtime: 3}}, 0, 0)
	successorFh.RememberPath("/dir/other")
	if wfs.dropVacatedName(rename, 0) {
		t.Fatal("the name of the file opened at /dir/other was dropped")
	}
	if got, found := wfs.inodeToPath.GetInode("/dir/other"); !found || got != source {
		t.Fatalf("/dir/other answers to %d (found %v), want %d", got, found, source)
	}
	if got := successorFh.FullPath(); got != "/dir/other" {
		t.Fatalf("the handle of the file at the old name publishes at %q, want /dir/other", got)
	}
	if got := targetFh.FullPath(); got != "/dir/file" {
		t.Fatalf("the handle at the new name publishes at %q, want /dir/file", got)
	}
}

// This mount renamed /dir/other over /dir/file, the new name was opened, and a
// later file was created at /dir/other before the rename's own event: that
// file keeps its inode.
func TestOwnRenameOntoANameOpenedSinceKeepsALaterSource(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	moved := wfs.inodeToPath.Lookup("/dir/file", 2, false, false, 43, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, moved, &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}}, 0, 0)
	fh.RememberPath("/dir/file")
	later := wfs.inodeToPath.Lookup("/dir/other", 3, false, false, 50, true)
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/dir/other", RenamedTo: "/dir/file", Inode: 43, Crtime: 2, TsNs: 1500, Signatures: []int32{wfs.signature}})
	if inode, found := wfs.inodeToPath.GetInode("/dir/other"); !found || inode != later {
		t.Fatalf("/dir/other goes by inode %d (%v), want the later file's %d", inode, found, later)
	}
}

// The same after another mount's rename, with the later file in the listing
// here already.
func TestPeerRenameOntoANameOpenedSinceKeepsALaterSource(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	moved := wfs.inodeToPath.Lookup("/file", 2, false, false, 43, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, moved, &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}}, 0, 0)
	fh.RememberPath("/file")
	later := wfs.inodeToPath.Lookup("/other", 3, false, false, 50, true)
	cacheInRoot(t, wfs, &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 50, Crtime: 3}})
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/other", RenamedTo: "/file", Inode: 43, Crtime: 2})
	wantInodeAt(t, wfs, "/other", later)
	wantInodeAt(t, wfs, "/file", moved)
}

// Control: the file that was there before is destroyed, also when it has the
// number or the creation time of the renamed one, or when neither has a number
// and both were created in one second.
func TestPeerRenameOntoAFileOpenedBefore(t *testing.T) {
	for _, c := range []struct{ held, renamed *filer_pb.FuseAttributes }{
		{&filer_pb.FuseAttributes{Inode: 43, Crtime: 1}, &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}},
		{&filer_pb.FuseAttributes{Inode: 42, Crtime: 2}, &filer_pb.FuseAttributes{Inode: 43, Crtime: 2}},
		{&filer_pb.FuseAttributes{Crtime: 2}, &filer_pb.FuseAttributes{Crtime: 2}},
	} {
		for _, sourceOpen := range []bool{false, true} {
			if _, fh := peerRenameOntoOpenFile(t, c.held, c.renamed, sourceOpen); !fh.isDeleted {
				t.Errorf("the handle of the replaced file %v, source open %v, was not marked deleted", c.held, sourceOpen)
			}
		}
	}
}

// Control: a file the filer has is destroyed by a rename over it, and its
// handle must not flush the old content back over what took the name.
func TestPeerRenameOntoPublishedFileMarksItDeleted(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileSize: 200, Inode: inode},
	}, 0, 0)
	fh.dirtyMetadata = true
	wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), time.Now().Unix(), false, false, 0, true)

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "other"},
			NewEntry:      &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileSize: 10}},
			NewParentPath: "/dir",
		},
	})

	if !fh.isDeleted {
		t.Fatal("a published file replaced by a rename was not marked deleted")
	}
}
