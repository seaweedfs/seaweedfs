package mount

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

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
	fh.dirtyMetadata.Store(true)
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

// The peer renamed another file or a directory onto the name. That replaces
// nothing of the file this mount created, so its handle is not marked deleted;
// its flush is refused instead of skipped, so the writes are not dropped
// silently, and do not land at the name once that is free again.
func TestPeerRenameOntoUnpublishedCreateDoesNotMarkItDeleted(t *testing.T) {
	for name, directory := range map[string]bool{"a file": false, "a directory": true} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			pages := fh.dirtyPages
			wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), time.Now().Unix(), directory, false, 0, true)

			applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
				Directory: "/dir",
				TsNs:      int64(10 * time.Second),
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      &filer_pb.Entry{Name: "other", IsDirectory: directory},
					NewEntry:      &filer_pb.Entry{Name: "file", IsDirectory: directory, Attributes: &filer_pb.FuseAttributes{FileSize: 10}},
					NewParentPath: "/dir",
				},
			})

			requireWritesKept(t, fh, pages, []byte("BBBB"))
			if !fh.nameTaken {
				t.Error("the handle still counts the name as its own")
			}
		})
	}
}

// The event of the peer's directory rename comes when the old name has another
// directory already, which stays there. The new name is the renamed one's all
// the same.
func TestLateDirectoryRenameOntoUnpublishedCreateTakesTheName(t *testing.T) {
	const earlier, next = 41, 71
	wfs := newInvalidateTestWFS(t)
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	pages := fh.dirtyPages
	other := wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), time.Now().Unix(), true, false, next, true)
	seen := time.Unix(0, wfs.inodeToPath.dirStates[other].fileInodeNs)

	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/dir/other", RenamedTo: "/dir/file", WasDirectory: true, Inode: earlier, TsNs: seen.Add(-100 * time.Millisecond).UnixNano()})

	if got, _ := wfs.inodeToPath.GetPath(other); got != "/dir/other" {
		t.Fatalf("the later directory leads to %s", got)
	}
	requireWritesKept(t, fh, pages, []byte("BBBB"))
	if !fh.nameTaken {
		t.Error("the handle still counts the name as its own")
	}
}

// The event of the peer's rename comes late: what it moved onto the name has
// left it, and this mount has made another file there since. That file keeps its
// name and is published, whether or not the filer has it yet.
func TestLatePeerRenameLeavesTheFileMadeAtItsNameSince(t *testing.T) {
	// A hard link's number does not tell whose the old name is.
	const reused, linked = " whose old name another has by now", "a hard link"
	for _, moved := range []string{"a file", "a file" + reused, linked, "a file open here", "a directory", "a directory" + reused} {
		for _, stored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, stored %v", moved, stored), func(t *testing.T) {
				wfs := newInvalidateTestWFS(t)
				directory := strings.HasPrefix(moved, "a directory")
				attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
				number := uint64(77)
				if strings.HasSuffix(moved, reused) {
					number = 78
				}
				var link []byte
				if moved == linked {
					link = []byte("id")
				}
				source := wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), 1, directory, false, number, true)
				if moved == "a file open here" {
					wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
				}
				fh, inode := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
				if stored {
					fh.baseEntry.Store(proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry))
					fh.advanceEntryVersion(1600, 0)
				}

				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
					Directory: "/dir",
					TsNs:      1500,
					EventNotification: &filer_pb.EventNotification{
						OldEntry:      &filer_pb.Entry{Name: "other", IsDirectory: directory, Attributes: attributes, HardLinkId: link},
						NewEntry:      &filer_pb.Entry{Name: "file", IsDirectory: directory, Attributes: attributes, HardLinkId: link},
						NewParentPath: "/dir",
					},
				})

				if fh.isDeleted || fh.nameTaken {
					t.Errorf("the handle was marked deleted (%v) or off its name (%v)", fh.isDeleted, fh.nameTaken)
				}
				if path := fh.FullPath(); path != "/dir/file" {
					t.Errorf("the handle publishes at %q", path)
				}
				// The directory has the name until the event that it left it.
				if holder, _ := wfs.inodeToPath.GetInode("/dir/file"); moved != "a directory" && holder != inode {
					t.Errorf("the name leads to inode %d, want the new file's %d", holder, inode)
				}
				if holder, found := wfs.inodeToPath.GetInode("/dir/other"); found != (number == 78 || moved == linked) {
					t.Errorf("the old name leads to inode %d: %v", holder, found)
				}
				if wfs.inodeToPath.OpenedByLostName(inode, 1) {
					t.Error("the new file counts as one that lost its name")
				}
			})
		}
	}
}

// A hard link open here was stored by its name /dir/link after another mount had
// renamed a file over its name /dir/file. That says nothing about /dir/file: the
// renamed file has it.
func TestLatePeerRenameOntoANameOfALinkStoredSince(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
	wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), 1, false, false, 77, true)
	fh, inode := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	wfs.inodeToPath.AddPath(inode, "/dir/link")
	fh.UpdateEntry(func(entry *filer_pb.Entry) { entry.HardLinkId = []byte("id") })
	fh.baseEntry.Store(proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry))
	fh.advanceEntryVersion(1600, 0)

	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1500,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "other", Attributes: attributes},
			NewEntry:      &filer_pb.Entry{Name: "file", Attributes: attributes},
			NewParentPath: "/dir",
		},
	})

	if holder, _ := wfs.inodeToPath.GetInode("/dir/file"); holder == inode {
		t.Error("the name still leads to the hard link")
	}
	if path := fh.FullPath(); path != "/dir/link" || fh.isDeleted {
		t.Errorf("the handle publishes at %q, deleted %v", path, fh.isDeleted)
	}
}

func TestTookNameAfter(t *testing.T) {
	const second = int64(time.Second)
	for _, c := range []struct {
		name      string
		stored    int64 // when the filer stored the file, 0 if it has not
		filer     int32 // the filer whose clock that is
		linked    bool
		made      int64 // the second the file was made in
		renamedAt int64
		want      bool
	}{
		{name: "stored after the rename", stored: 1501, renamedAt: 1500, want: true},
		{name: "stored before it", stored: 1499, renamedAt: 1500},
		{name: "stored by a filer with another clock, which nothing orders", stored: 1499, filer: 6, renamedAt: 1500, want: true},
		{name: "a hard link stored after it", stored: 1501, linked: true, renamedAt: 1500},
		{name: "made after it", made: 100, renamedAt: 90 * second, want: true},
		{name: "made in its second", made: 100, renamedAt: 100*second + 999, want: true},
		{name: "made before it", made: 100, renamedAt: 102 * second},
		{name: "a rename without a time", stored: 1501, renamedAt: 0},
	} {
		wfs := newInvalidateTestWFS(t)
		fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), nil)
		fh.UpdateEntry(func(entry *filer_pb.Entry) {
			entry.Attributes.Crtime = c.made
			if c.linked {
				entry.HardLinkId = []byte("id")
			}
		})
		if c.stored != 0 {
			fh.baseEntry.Store(fh.GetEntry().GetEntry())
			fh.advanceEntryVersion(c.stored, c.filer)
		}
		if got := fh.tookNameAfter(meta_cache.EntryInvalidation{TsNs: c.renamedAt, Signatures: []int32{5}}); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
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
	fh.dirtyMetadata.Store(true)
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
	fh.dirtyMetadata.Store(true)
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

// The file that a late rename brought to the name of one made since is open here
// by its old name. Its handle goes along when another mount moves the file from
// there, or removes it.
func TestLatePeerRenameOfAnOpenFileIsFollowedFurther(t *testing.T) {
	for _, c := range []struct {
		name     string
		tsNs     int64
		from, to string
		number   uint64
		named    util.FullPath // the name it was given here before the event
		taken    bool          // a file made here since has the next name too
		next     string        // it is renamed once more, to this
		over     bool          // another file was looked up at the next name
		forgot   bool          // its name here is forgotten before the next rename
		local    string        // this mount renames it to this
		further  string        // after the next or local rename, its name here forgotten, it is renamed to this
		path     util.FullPath
		deleted  bool
	}{
		{name: "moved", tsNs: 1550, from: "file", to: "file.old", number: 77, path: "/dir/file.old"},
		{name: "moved onto another one made since", tsNs: 1550, from: "file", to: "file.old", number: 77, taken: true, path: "/dir/file.old"},
		{name: "moved past another one made since", tsNs: 1550, from: "file", to: "file.old", number: 77, taken: true, next: "file.last", path: "/dir/file.last"},
		{name: "moved over a file looked up here", tsNs: 1550, from: "file", to: "file.old", number: 77, over: true, path: "/dir/file.old"},
		{name: "moved on after its name here is forgotten", tsNs: 1550, from: "file", to: "file.old", number: 77, forgot: true, next: "file.last", path: "/dir/file.last"},
		{name: "moved on twice, its name here forgotten between", tsNs: 1550, from: "file", to: "file.old", number: 77, next: "file.last", further: "file.final", path: "/dir/file.final"},
		{name: "moved on here, its name here forgotten after", tsNs: 1550, from: "file", to: "file.old", number: 77, local: "file.here", further: "file.final", path: "/dir/file.final"},
		{name: "removed", tsNs: 1550, from: "file", number: 77, path: "/dir/file", deleted: true},
		{name: "another file removed", tsNs: 1550, from: "file", number: 78, path: "/dir/file"},
		{name: "removed before", tsNs: 1450, from: "file", number: 77, path: "/dir/file"},
		{name: "one of its number removed elsewhere", tsNs: 1550, from: "third", number: 77, path: "/dir/file"},
		{name: "has another name here", tsNs: 1550, from: "file", to: "file.old", number: 77, named: "/dir/third", path: "/dir/third"},
	} {
		// Another file of its number is open here, the later file is forgotten.
		for _, setting := range []struct{ twin, forgotten bool }{{}, {twin: true}, {forgotten: true}, {twin: true, forgotten: true}} {
			t.Run(fmt.Sprintf("%s %+v", c.name, setting), func(t *testing.T) {
				wfs := newInvalidateTestWFS(t)
				open := func(name string) (*FileHandle, uint64) {
					inode := wfs.inodeToPath.Lookup(util.FullPath("/dir").Child(name), 1, false, false, 77, true)
					fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}}, 0, 0)
					return fh, inode
				}
				var first *FileHandle
				if setting.twin {
					first, _ = open("first")
				}
				moved, source := open("other")
				fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
				rename := func(tsNs int64, from, to string, number uint64) {
					attributes := &filer_pb.FuseAttributes{Inode: number, Crtime: 1}
					event := &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}}
					if to != "" {
						event.NewEntry, event.NewParentPath = &filer_pb.Entry{Name: to, Attributes: attributes}, "/dir"
					}
					applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: event})
				}

				rename(1500, "other", "file", 77)
				if c.named != "" {
					wfs.inodeToPath.AddPath(source, c.named)
				}
				if c.taken {
					openUnpublishedCreate(t, wfs, util.FullPath("/dir").Child(c.to), nil)
				}
				if c.over {
					wfs.inodeToPath.Lookup(c.path, 1, false, false, 90, true)
				}
				if setting.forgotten {
					wfs.fhMap.RemoveFileHandle(fh.fh, later)
					wfs.inodeToPath.Forget(later, 1, nil, nil)
				}
				rename(c.tsNs, c.from, c.to, c.number)
				if c.forgot {
					wfs.inodeToPath.Forget(source, 1, nil, nil)
				}
				if c.next != "" {
					rename(c.tsNs+50, c.to, c.next, c.number)
				}
				if c.local != "" {
					wfs.moveRenamedLocally(util.FullPath("/dir").Child(c.to), util.FullPath("/dir").Child(c.local), nil, 0, "", nil, c.tsNs+50)
				}
				if c.further != "" {
					wfs.inodeToPath.Forget(source, 1, nil, nil)
					rename(c.tsNs+100, c.next+c.local, c.further, c.number)
				}

				if path := moved.FullPath(); path != c.path || moved.isDeleted != c.deleted {
					t.Errorf("the renamed file publishes at %q, deleted %v; want %q, %v", path, moved.isDeleted, c.path, c.deleted)
				}
				if holder, _ := wfs.inodeToPath.GetInode("/dir/file.old"); (holder == source) != (c.name == "moved" || c.over) {
					t.Errorf("file.old leads to inode %d, the renamed file's is %d", holder, source)
				}
				if path := fh.FullPath(); path != "/dir/file" || fh.isDeleted {
					t.Errorf("the new file publishes at %q, deleted %v", path, fh.isDeleted)
				}
				if first != nil && (first.FullPath() != "/dir/first" || first.isDeleted) {
					t.Errorf("the other file of the number publishes at %q, deleted %v", first.FullPath(), first.isDeleted)
				}
				wfs.fhMap.ReleaseByHandle(moved.fh)
				if noted := wfs.fhMap.renamedTo; len(noted) > 0 {
					t.Errorf("a closed file is still noted: %v", noted)
				}
			})
		}
	}
}

// A late rename brought an open file to the name of one made since, which is
// closed and forgotten; the kernel then looks the name up afresh and renames
// it here. The handle, on the vacated name only by its note, goes along, and
// a peer's rename from there takes it further.
func TestLocalRenameOfAFileALateRenameLeftNoted(t *testing.T) {
	for _, forgotten := range []bool{true, false} {
		t.Run(fmt.Sprintf("later file forgotten %v", forgotten), func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
			source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
			moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
			fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1500, EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "other", Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: "file", Attributes: attributes}, NewParentPath: "/dir"}})
			renamed := fh.GetEntry().GetEntry()
			if forgotten {
				wfs.fhMap.RemoveFileHandle(fh.fh, later)
				wfs.inodeToPath.Forget(later, 1, nil, nil)
				wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
				renamed = &filer_pb.Entry{Name: "file", Attributes: attributes}
			}
			wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: renamed}, 0, "", nil, 1550)
			applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1600, EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "file.here", Attributes: renamed.Attributes}, NewEntry: &filer_pb.Entry{Name: "file.final", Attributes: renamed.Attributes}, NewParentPath: "/dir"}})

			want := util.FullPath("/dir/file.final")
			if !forgotten {
				want = "/dir/file"
			}
			if path := moved.FullPath(); path != want || moved.isDeleted {
				t.Errorf("the late renamed file publishes at %q, deleted %v; want %q", path, moved.isDeleted, want)
			}
		})
	}
}

// The subscriber applies a peer's later rename of an open file while the reply
// to this mount's rename of it is being applied: the handle keeps the later
// name to publish at.
func TestLocalRenameKeepsTheNameOfALaterPeerRename(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
	inode := wfs.inodeToPath.Lookup("/dir/a", 1, false, false, 77, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: "a", Attributes: attributes}, 0, 0)
	fh.followedRename = followedRename{to: "/dir/c", tsNs: 1600}
	fh.RememberPath("/dir/c")

	wfs.moveRenamedLocally("/dir/a", "/dir/b", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "b", Attributes: attributes}}, 0, "", nil, 1550)

	if saved := util.FullPath(fh.savedDir).Child(fh.savedName); saved != "/dir/c" {
		t.Errorf("the handle publishes at %q, want /dir/c", saved)
	}
}

// A late rename left an open file noted by a name it is looked up by afresh.
// Peers' renames from where this mount then renames it reach the subscriber
// before the reply to this mount's rename does: the handle catches up.
func TestLocalRenameOfANotedFileCatchesUpWithAPeerRename(t *testing.T) {
	for _, names := range [][]string{{"file.final"}, {"file.mid", "file.final"}} {
		t.Run(strings.Join(names, " then "), func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
			wfs.inodeToPath.MarkChildrenCached("/dir")
			attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
			source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
			moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
			fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			rename := func(tsNs int64, from, to string) {
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
					OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: to, Attributes: attributes}, NewParentPath: "/dir"}})
			}
			rename(1500, "other", "file")
			wfs.fhMap.RemoveFileHandle(fh.fh, later)
			wfs.inodeToPath.Forget(later, 1, nil, nil)
			wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
			from := "file.here"
			for i, to := range names {
				rename(1600+int64(i)*50, from, to)
				from = to
			}

			wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}}, 0, "", nil, 1550)

			if path := moved.FullPath(); path != "/dir/file.final" || moved.isDeleted {
				t.Errorf("the late renamed file publishes at %q, deleted %v; want /dir/file.final", path, moved.isDeleted)
			}
		})
	}
}

// As above, and this mount then renames the file, now looked up by its note,
// to a name a later rename noted another open file by: the file stays where
// its note is, and the other file keeps its note.
func TestLocalRenameOfAFileLookedUpByItsNoteToANameNotedSince(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	wfs.inodeToPath.MarkChildrenCached("/dir")
	attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
	source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
	moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
	fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1500, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "other", Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: "file", Attributes: attributes}, NewParentPath: "/dir"}})
	wfs.fhMap.RemoveFileHandle(fh.fh, later)
	wfs.inodeToPath.Forget(later, 1, nil, nil)
	wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1600, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: "file.final", Attributes: attributes}, NewParentPath: "/dir"}})
	wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}}, 0, "", nil, 1550)
	if path, _ := wfs.inodeToPath.GetPath(moved.inode); path != "/dir/file.final" || wfs.fhMap.FindRenamedTo("/dir/file.final") != moved {
		t.Fatalf("the late renamed file is looked up at %q, noted by /dir/file.final %v", path, wfs.fhMap.FindRenamedTo("/dir/file.final") == moved)
	}
	another := wfs.inodeToPath.Lookup("/dir/two", 1, false, false, 88, true)
	noted, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, another, &filer_pb.Entry{Name: "two", Attributes: &filer_pb.FuseAttributes{Inode: 88, Crtime: 1}}, 0, 0)
	noted.followedRename = followedRename{to: "/dir/b", tsNs: 1700}
	wfs.fhMap.SetRenamedTo("/dir/b", noted, 1700, nil)

	wfs.moveRenamedLocally("/dir/file.final", "/dir/b", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "b", Attributes: attributes}}, 0, "", nil, 1650)
	wfs.inodeToPath.Forget(moved.inode, 1, nil, nil)

	if path := moved.FullPath(); path != "/dir/file.final" || moved.isDeleted || wfs.fhMap.FindRenamedTo("/dir/file.final") != moved {
		t.Errorf("the late renamed file publishes at %q, deleted %v, noted by /dir/file.final %v; want /dir/file.final, still noted there", path, moved.isDeleted, wfs.fhMap.FindRenamedTo("/dir/file.final") == moved)
	}
	if holder := wfs.fhMap.FindRenamedTo("/dir/b"); holder != noted {
		t.Errorf("/dir/b notes %v, want the file a later rename brought there", holder)
	}
}

// As above, but the subscriber applies a peer's rename from where the handle
// catches up to after the catch-up read the cache there and before it noted
// the handle there: the handle still follows it.
func TestLocalRenameOfANotedFileCatchesUpWithAPeerRenameMeanwhile(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	wfs.inodeToPath.MarkChildrenCached("/dir")
	attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
	source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
	moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
	fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	rename := func(tsNs int64, from, to string) {
		applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: to, Attributes: attributes}, NewParentPath: "/dir"}})
	}
	rename(1500, "other", "file")
	wfs.fhMap.RemoveFileHandle(fh.fh, later)
	wfs.inodeToPath.Forget(later, 1, nil, nil)
	wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
	rename(1600, "file.here", "file.final")

	lock := wfs.fhLockTable.AcquireLock("test", moved.fh, util.ExclusiveLock)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}}, 0, "", nil, 1550)
	}()
	time.Sleep(50 * time.Millisecond)
	// Queued behind the local rename, ahead of the catch-up.
	wfs.fhLockTable.ReleaseLock(moved.fh, lock)
	lock = wfs.fhLockTable.AcquireLock("test", moved.fh, util.ExclusiveLock)
	time.Sleep(50 * time.Millisecond)
	rename(1700, "file.final", "file.last")
	wfs.fhLockTable.ReleaseLock(moved.fh, lock)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the local rename did not finish")
	}

	if path := moved.FullPath(); path != "/dir/file.last" || moved.isDeleted {
		t.Errorf("the late renamed file publishes at %q, deleted %v; want /dir/file.last", path, moved.isDeleted)
	}
}

// As above, but what the cache recorded at the name since is not about the
// open file: a copy that kept its inode number was made there and deleted, or
// the name was taken again and looked up. The handle stays as it is, neither
// deleted nor taking the other file's name.
func TestLocalRenameOfANotedFileDoesNotCatchUpWithAnotherFile(t *testing.T) {
	for _, c := range []struct {
		name  string
		after func(wfs *WFS, event func(tsNs int64, from, to string, attributes *filer_pb.FuseAttributes))
		check func(t *testing.T, wfs *WFS, moved *FileHandle)
	}{
		{name: "a copy deleted", after: func(wfs *WFS, event func(int64, string, string, *filer_pb.FuseAttributes)) {
			event(1600, "file.here", "file.final", &filer_pb.FuseAttributes{Inode: 77, Crtime: 1})
			event(1700, "", "file.here", &filer_pb.FuseAttributes{Inode: 77, Crtime: 5})
			event(1800, "file.here", "", &filer_pb.FuseAttributes{Inode: 77, Crtime: 5})
		}},
		{name: "the name taken again", after: func(wfs *WFS, event func(int64, string, string, *filer_pb.FuseAttributes)) {
			event(1600, "file.here", "file.mid", &filer_pb.FuseAttributes{Inode: 77, Crtime: 1})
			event(1650, "file.mid", "file.final", &filer_pb.FuseAttributes{Inode: 77, Crtime: 1})
			event(1700, "", "file.mid", &filer_pb.FuseAttributes{Inode: 88, Crtime: 5})
			wfs.inodeToPath.Lookup("/dir/file.mid", 1, false, false, 88, true)
		}, check: func(t *testing.T, wfs *WFS, moved *FileHandle) {
			if inode, found := wfs.inodeToPath.GetInode("/dir/file.mid"); !found || inode == moved.inode {
				t.Errorf("/dir/file.mid maps to %d, found %v; want the file made there", inode, found)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
			wfs.inodeToPath.MarkChildrenCached("/dir")
			attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
			source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
			moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
			fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			event := func(tsNs int64, from, to string, attributes *filer_pb.FuseAttributes) {
				notification := &filer_pb.EventNotification{NewParentPath: "/dir"}
				if from != "" {
					notification.OldEntry = &filer_pb.Entry{Name: from, Attributes: attributes}
				}
				if to != "" {
					notification.NewEntry = &filer_pb.Entry{Name: to, Attributes: attributes}
				}
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: notification})
			}
			event(1500, "other", "file", attributes)
			wfs.fhMap.RemoveFileHandle(fh.fh, later)
			wfs.inodeToPath.Forget(later, 1, nil, nil)
			wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
			c.after(wfs, event)

			wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}}, 0, "", nil, 1550)

			if path := moved.FullPath(); path != "/dir/file.here" || moved.isDeleted {
				t.Errorf("the late renamed file publishes at %q, deleted %v; want /dir/file.here", path, moved.isDeleted)
			}
			if c.check != nil {
				c.check(t, wfs, moved)
			}
		})
	}
}

// A late rename left an open file noted by a name it is looked up by afresh,
// and this mount renames it to a name a later rename noted another open file
// by. The late reply tells nothing about the first file's end: it is not
// deleted, and the other file keeps its note.
func TestLocalRenameOfANotedFileToANameNotedSince(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	wfs.inodeToPath.MarkChildrenCached("/dir")
	attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
	source := wfs.inodeToPath.Lookup("/dir/other", 1, false, false, 77, true)
	moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, &filer_pb.Entry{Name: "other", Attributes: attributes}, 0, 0)
	fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1500, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "other", Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: "file", Attributes: attributes}, NewParentPath: "/dir"}})
	wfs.fhMap.RemoveFileHandle(fh.fh, later)
	wfs.inodeToPath.Forget(later, 1, nil, nil)
	wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 77, true)
	another := wfs.inodeToPath.Lookup("/dir/two", 1, false, false, 88, true)
	noted, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, another, &filer_pb.Entry{Name: "two", Attributes: &filer_pb.FuseAttributes{Inode: 88, Crtime: 1}}, 0, 0)
	noted.followedRename = followedRename{to: "/dir/file.here", tsNs: 1600}
	wfs.fhMap.SetRenamedTo("/dir/file.here", noted, 1600, nil)

	wfs.moveRenamedLocally("/dir/file", "/dir/file.here", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file.here", Attributes: attributes}}, 0, "", nil, 1550)

	if moved.isDeleted {
		t.Errorf("the late renamed file is deleted")
	}
	if holder := wfs.fhMap.FindRenamedTo("/dir/file.here"); holder != noted {
		t.Errorf("/dir/file.here notes %v, want the file a later rename brought there", holder)
	}
}

// A late rename left an open file noted by a name a file made here since has,
// and another one noted by its name here. This mount renames the second over
// the first one's name after a peer moved the first one on, which it has not
// heard of yet. The first one still follows its file when it does.
func TestLocalRenameOverANotedNameKeepsItsNote(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	rename := func(tsNs int64, from, to string, number uint64) {
		attributes := &filer_pb.FuseAttributes{Inode: number, Crtime: 1}
		applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: to, Attributes: attributes}, NewParentPath: "/dir"}})
	}
	open := func(name string, number uint64) *FileHandle {
		inode := wfs.inodeToPath.Lookup(util.FullPath("/dir").Child(name), 1, false, false, number, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: number, Crtime: 1}}, 0, 0)
		return fh
	}
	first, second := open("one", 77), open("two", 88)
	openUnpublishedCreate(t, wfs, "/dir/b", []byte("BBBB"))
	made, later := openUnpublishedCreate(t, wfs, "/dir/e", []byte("EEEE"))
	rename(1500, "one", "b", 77)
	rename(1510, "two", "e", 88)
	wfs.fhMap.RemoveFileHandle(made.fh, later)
	wfs.inodeToPath.Forget(later, 1, nil, nil)
	wfs.inodeToPath.Lookup("/dir/e", 1, false, false, 88, true)

	wfs.moveRenamedLocally("/dir/e", "/dir/b", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "b", Attributes: &filer_pb.FuseAttributes{Inode: 88, Crtime: 1}}}, 0, "", nil, 1600)
	rename(1550, "b", "d", 77)

	if path := first.FullPath(); path != "/dir/d" || first.isDeleted {
		t.Errorf("the first file publishes at %q, deleted %v; want /dir/d", path, first.isDeleted)
	}
	if path := second.FullPath(); path != "/dir/b" || second.isDeleted {
		t.Errorf("the second file publishes at %q, deleted %v; want /dir/b", path, second.isDeleted)
	}
}

// noteRaceWFS sets up a file a late rename left noted by /dir/e, which a file
// made here since has: that one is closed and the name is looked up afresh.
func noteRaceWFS(t *testing.T) (wfs *WFS, open func(name string, number uint64) *FileHandle, rename func(tsNs int64, from, to string, number uint64), second *FileHandle) {
	wfs = newInvalidateTestWFS(t)
	rename = func(tsNs int64, from, to string, number uint64) {
		attributes := &filer_pb.FuseAttributes{Inode: number, Crtime: 1}
		applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: to, Attributes: attributes}, NewParentPath: "/dir"}})
	}
	open = func(name string, number uint64) *FileHandle {
		inode := wfs.inodeToPath.Lookup(util.FullPath("/dir").Child(name), 1, false, false, number, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: number, Crtime: 1}}, 0, 0)
		return fh
	}
	second = open("two", 88)
	made, later := openUnpublishedCreate(t, wfs, "/dir/e", []byte("EEEE"))
	rename(1510, "two", "e", 88)
	wfs.fhMap.RemoveFileHandle(made.fh, later)
	wfs.inodeToPath.Forget(later, 1, nil, nil)
	wfs.inodeToPath.Lookup("/dir/e", 1, false, false, 88, true)
	return
}

// moveWhileLocked renames /dir/e to /dir/b here while the test holds held's
// lock, and runs during before it lets go.
func moveWhileLocked(t *testing.T, wfs *WFS, held *FileHandle, during func()) {
	lock := wfs.fhLockTable.AcquireLock("test", held.fh, util.ExclusiveLock)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.moveRenamedLocally("/dir/e", "/dir/b", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "b", Attributes: &filer_pb.FuseAttributes{Inode: 88, Crtime: 1}}}, 0, "", nil, 1600)
	}()
	time.Sleep(50 * time.Millisecond)
	during()
	wfs.fhLockTable.ReleaseLock(held.fh, lock)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the local rename did not finish")
	}
}

// A later rename notes another open file by the destination while this mount's
// rename of a noted file is checking it: the file stays where its note is.
func TestLocalRenameOfANotedFileToANameNotedMeanwhile(t *testing.T) {
	wfs, open, _, second := noteRaceWFS(t)
	displaced := open("x", 99)
	displaced.followedRename = followedRename{to: "/dir/b", tsNs: 1400}
	wfs.fhMap.SetRenamedTo("/dir/b", displaced, 1400, nil)
	third := open("three", 66)
	third.followedRename = followedRename{to: "/dir/b", tsNs: 1700}

	moveWhileLocked(t, wfs, displaced, func() { wfs.fhMap.SetRenamedTo("/dir/b", third, 1700, nil) })

	if path := second.FullPath(); path != "/dir/e" || second.isDeleted || wfs.fhMap.FindRenamedTo("/dir/e") != second {
		t.Errorf("the noted file publishes at %q, deleted %v, noted by /dir/e %v; want /dir/e, still noted there", path, second.isDeleted, wfs.fhMap.FindRenamedTo("/dir/e") == second)
	}
	if holder := wfs.fhMap.FindRenamedTo("/dir/b"); holder != third {
		t.Errorf("/dir/b notes %v, want the file the later rename brought there", holder)
	}
}

// As TestLocalRenameOverANotedNameKeepsItsNote, but the subscriber moves the
// first file on while this mount's rename is past checking the note it keeps:
// the second file takes the name the first one gave up.
func TestLocalRenameOverANotedNameTakesTheNoteGivenUpMeanwhile(t *testing.T) {
	wfs, open, rename, second := noteRaceWFS(t)
	first := open("one", 77)
	openUnpublishedCreate(t, wfs, "/dir/b", []byte("BBBB"))
	rename(1500, "one", "b", 77)

	moveWhileLocked(t, wfs, second, func() { rename(1550, "b", "d", 77) })

	if path := first.FullPath(); path != "/dir/d" || first.isDeleted {
		t.Errorf("the first file publishes at %q, deleted %v; want /dir/d", path, first.isDeleted)
	}
	if path := second.FullPath(); path != "/dir/b" || second.isDeleted {
		t.Errorf("the second file publishes at %q, deleted %v; want /dir/b", path, second.isDeleted)
	}
	if holder := wfs.fhMap.FindRenamedTo("/dir/b"); holder != second {
		t.Errorf("/dir/b notes %v, want the second file", holder)
	}
}

// Another mount renames a file over the name a late rename brought a file open
// here to, while a file made here since has the name. The open file is
// destroyed as by a rename over its inode: its handle must not publish there.
// A rename there before, whose event comes late, destroyed the other file
// instead, and the open one follows its next rename.
func TestPeerRenameOverTheNameALateRenameBroughtAnOpenFileTo(t *testing.T) {
	for _, c := range []struct {
		name      string
		tsNs      int64
		incoming  string // how this mount knows the file renamed over it
		destroyed bool
	}{
		{name: "renamed over", tsNs: 1550, incoming: "looked up", destroyed: true},
		{name: "renamed over from a name not known here", tsNs: 1550, destroyed: true},
		{name: "renamed over by a file open here", tsNs: 1550, incoming: "open", destroyed: true},
		{name: "renamed over before", tsNs: 1450, incoming: "looked up"},
		{name: "renamed over before by a file open here", tsNs: 1450, incoming: "open"},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), 1, false, false, 77, true)
			moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}}, 0, 0)
			fh, later := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			var incoming *FileHandle
			if c.incoming != "" {
				third := wfs.inodeToPath.Lookup(util.FullPath("/dir/third"), 1, false, false, 79, true)
				if c.incoming == "open" {
					incoming, _, _, _ = wfs.fhMap.AcquireFileHandle(wfs, third, &filer_pb.Entry{Name: "third", Attributes: &filer_pb.FuseAttributes{Inode: 79, Crtime: 1}}, 0, 0)
				}
			}
			rename := func(tsNs int64, from, to string, number uint64) {
				attributes := &filer_pb.FuseAttributes{Inode: number, Crtime: 1}
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
					OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}, NewEntry: &filer_pb.Entry{Name: to, Attributes: attributes}, NewParentPath: "/dir",
				}})
			}

			rename(1500, "other", "file", 77)
			rename(c.tsNs, "third", "file", 79)
			if !c.destroyed {
				rename(1600, "file", "final", 77)
			}

			if moved.isDeleted != c.destroyed {
				t.Errorf("the file renamed over is marked deleted %v, want %v", moved.isDeleted, c.destroyed)
			}
			if path := moved.FullPath(); !c.destroyed && path != "/dir/final" {
				t.Errorf("the file renamed on publishes at %q", path)
			}
			if path := fh.FullPath(); path != "/dir/file" || fh.isDeleted {
				t.Errorf("the new file publishes at %q, deleted %v", path, fh.isDeleted)
			}
			if holder, _ := wfs.inodeToPath.GetInode("/dir/file"); holder != later {
				t.Errorf("the name leads to inode %d, want the new file's %d", holder, later)
			}
			if incoming != nil && (incoming.FullPath() != "/dir/file" || incoming.isDeleted != !c.destroyed || (wfs.fhMap.FindRenamedTo("/dir/file") == incoming) != c.destroyed) {
				t.Errorf("the file renamed over it publishes at %q, deleted %v", incoming.FullPath(), incoming.isDeleted)
			}
		})
	}
}

// A file a late rename brought to the name of one made since is reached only by
// a note that does not cross a handover, so it holds the handover back until it
// has a name here again, or is deleted.
func TestLatePeerRenameOfAnOpenFileHoldsHandoverBack(t *testing.T) {
	for _, then := range []string{"renamed", "removed"} {
		t.Run(then, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), 1, false, false, 77, true)
			moved, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}}, 0, 0)
			openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), []byte("BBBB"))
			rename := func(tsNs int64, from, to string) {
				attributes := &filer_pb.FuseAttributes{Inode: 77, Crtime: 1}
				event := &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: from, Attributes: attributes}}
				if to != "" {
					event.NewEntry, event.NewParentPath = &filer_pb.Entry{Name: to, Attributes: attributes}, "/dir"
				}
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: event})
			}
			heldBack := func() bool {
				_, release, blockers := wfs.lockHandlesForHandover()
				release()
				for _, why := range blockers {
					if strings.HasPrefix(why, string(moved.FullPath())+": a late rename left it") {
						return true
					}
				}
				return false
			}

			rename(1500, "other", "file")
			if !heldBack() {
				t.Error("the file a late rename left without a name here does not hold the handover back")
			}
			if then == "renamed" {
				rename(1550, "file", "file.old")
			} else {
				rename(1550, "file", "")
			}
			if heldBack() {
				t.Errorf("the file holds the handover back after it was %s", then)
			}
		})
	}
}
