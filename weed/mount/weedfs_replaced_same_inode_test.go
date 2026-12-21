package mount

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
)

// A writer on another mount publishes generation after generation of d/f by
// writing d/f.tmp.ba and renaming it over d/f, some twenty times a second. Its
// mount numbers a new file by the path and the second, stepping past a number
// only while it holds it: the previous generation still has the number at d/f
// when the next tmp file is created, and has lost it to that one's rename by
// the time the one after is. So generations n and n+2 store the same inode
// number, and the same creation time, and n+1 the next number.
//
// A reader here holds d/f open on generation n. These tests give its handle
// generation n+2 as the first entry it sees after n, and read on.

const (
	tornGen    = 2783 // the first torn read seen: "gen2783-differs@16384 stat=38593"
	tornInode  = uint64(8854146469129211641)
	tornCrtime = int64(1796392775)
	tornWriter = int32(5) // the writer's mount
	tornFiler  = int32(7) // the filer that mount writes through
	// tornFirstRead is the kernel's first readahead window: the reader's one
	// read() arrives as a READ of this many bytes and a READ of the rest.
	tornFirstRead = 16384
)

// tornGenBytes is generation n as the writer wrote it: a header, then bytes
// that follow from n.
func tornGenBytes(n int) []byte {
	size := 1 + n*7919%200000
	b := []byte(fmt.Sprintf("GEN %d %d\n", n, size))
	for i := 0; i < size; i++ {
		b = append(b, byte('a'+(n+i)%26))
	}
	return b
}

// tornGenEntry is generation n as the filer stores it, in one chunk.
func tornGenEntry(name string, n int, inode uint64) *filer_pb.Entry {
	size := uint64(len(tornGenBytes(n)))
	return &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Inode: inode, Crtime: tornCrtime, Mtime: tornCrtime, MtimeNs: int32(n), FileSize: size, FileMode: 0100644, Uid: 2000, Gid: 20,
		},
		Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(n), Cookie: 1}, Size: size, ModifiedTsNs: int64(n)}},
	}
}

// tornRename is the event of the writer's rename of generation n over d/f.
func tornRename(n int, inode uint64, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: "/d", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: tornGenEntry("f.tmp.ba", n, inode), NewEntry: tornGenEntry("f", n, inode), NewParentPath: "/d", Signatures: []int32{tornWriter, tornFiler}}}
}

// tornTargetDelete is the event the filer logs ahead of a rename's own for the
// file the rename destroyed at d/f.
func tornTargetDelete(n int, inode uint64, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: "/d", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: tornGenEntry("f", n, inode), DeleteChunks: true, Signatures: []int32{tornWriter, tornFiler}}}
}

// openTornReadFile opens a clean handle on generation tornGen at /d/f, which
// its rename event brought there. Every generation's chunk can be read, as on
// a cluster that has not yet deleted a replaced file's data.
func openTornReadFile(t *testing.T, dirCached bool) (*WFS, *FileHandle, uint64) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	cache := chunk_cache.NewTieredChunkCache(256, t.TempDir(), 64, 1024*1024, nil)
	t.Cleanup(cache.Shutdown)
	wfs.chunkCache = cache
	for n := tornGen; n <= tornGen+2; n++ {
		cache.SetChunk(tornGenEntry("f", n, tornInode).Chunks[0].GetFileIdString(), tornGenBytes(n))
	}

	dir := util.FullPath("/d")
	wfs.inodeToPath.Lookup(dir, tornCrtime, true, false, 0, true)
	if dirCached {
		wfs.inodeToPath.MarkChildrenCached(dir)
	}
	applySubscribed(t, wfs, tornRename(tornGen, tornInode, 1000))

	held := tornGenEntry("f", tornGen, tornInode)
	wfs.mapPbIdFromFilerToLocal(held)
	inode := wfs.inodeToPath.Lookup(dir.Child("f"), tornCrtime, false, false, tornInode, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, held, 1000, tornFiler)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath(dir.Child("f"))
	return wfs, fh, inode
}

// tornRead is one FUSE READ through the open handle.
func tornRead(t *testing.T, wfs *WFS, fh *FileHandle, offset, size int) []byte {
	t.Helper()
	buf := make([]byte, size)
	result, status := wfs.Read(make(chan struct{}), &fuse.ReadIn{Fh: uint64(fh.fh), Offset: uint64(offset), Size: uint32(size)}, buf)
	if status != fuse.OK {
		t.Fatalf("read of %d bytes at %d: %v", size, offset, status)
	}
	data, _ := result.Bytes(buf)
	return data
}

// The descriptor must go on reading generation n. It read the first 16 KiB of
// it, and then the bytes of generation n+2 from there on: the handle took the
// entry for an update of its file, because the inode numbers are equal.
func TestOpenHandleKeepsItsFileWhenTheReplacementStoresTheSameInode(t *testing.T) {
	next := func() []*filer_pb.SubscribeMetadataResponse {
		return []*filer_pb.SubscribeMetadataResponse{
			tornTargetDelete(tornGen, tornInode, 2000), tornRename(tornGen+1, tornInode+1, 2001),
			tornTargetDelete(tornGen+1, tornInode+1, 3000), tornRename(tornGen+2, tornInode, 3001),
		}
	}
	for _, tc := range []struct {
		name      string
		dirCached bool
		events    []*filer_pb.SubscribeMetadataResponse
	}{
		// The cache applies events as they arrive and the handle one by one
		// behind it: two renames later the cache holds n+2 while the handle
		// is at the event that removed n.
		{"cache two renames ahead of the handle", true, next()},
		// The events of n+1 never reached this handle.
		{"rename of n+2 first, from the cache", true, next()[3:]},
		{"rename of n+2 first, from the event", false, next()[3:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, inode := openTornReadFile(t, tc.dirCached)
			want := tornGenBytes(tornGen)
			got := tornRead(t, wfs, fh, 0, tornFirstRead)

			// hold the worker at its first invalidation until the cache has every event
			gate := make(chan struct{})
			var first sync.Once
			wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) { first.Do(func() { <-gate }) })
			for _, event := range tc.events {
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatalf("apply event: %v", err)
				}
			}
			close(gate)
			wfs.metaCache.WaitForEntryInvalidations()

			got = append(got, tornRead(t, wfs, fh, tornFirstRead, len(want)-tornFirstRead)...)
			if !bytes.Equal(got, want) {
				at := 0
				for at < len(got) && at < len(want) && got[at] == want[at] {
					at++
				}
				t.Errorf("torn read: gen%d-differs@%d stat=%d, read %d bytes", tornGen, at, len(want), len(got))
			}
			entry := fh.GetEntry().GetEntry()
			if keys := chunkFileKeys(entry); len(keys) != 1 || keys[0] != tornGen || entry.GetAttributes().GetFileSize() != uint64(len(want)) {
				t.Errorf("the handle holds chunks %v and size %d, want generation %d's own and %d", keys, entry.GetAttributes().GetFileSize(), tornGen, len(want))
			}
			if keys := chunkFileKeys(fh.baseEntry.Load()); len(keys) != 1 || keys[0] != tornGen {
				t.Errorf("the handle's base holds chunks %v, want generation %d's own", keys, tornGen)
			}
			// As for a replacement with another number: the file is gone from
			// the name, which the kernel looks up again.
			if !fh.isDeleted {
				t.Error("handle of the replaced file not marked deleted; a write through it would go into the replacement")
			}
			if got, found := wfs.inodeToPath.GetInode("/d/f"); found && got == inode {
				t.Error("the name still answers to the replaced file's inode")
			}
		})
	}
}

// The same events, about the file the handle holds, are not a replacement:
// the entry they bring shares a chunk with the one the handle opened.
func TestSameInodeEventsAboutTheOpenFileStillInstall(t *testing.T) {
	touched := func(e *filer_pb.Entry) *filer_pb.Entry {
		e.Attributes.Mtime, e.Attributes.FileMode = tornCrtime+9, 0100600
		return e
	}
	check := func(t *testing.T, wfs *WFS, fh *FileHandle, inode uint64, chunks int) {
		t.Helper()
		wfs.metaCache.WaitForEntryInvalidations()
		if fh.isDeleted {
			t.Fatal("handle marked deleted by an event about its own file; later writes would be dropped")
		}
		if got, found := wfs.inodeToPath.GetInode("/d/f"); !found || got != inode {
			t.Fatalf("the name answers to inode %d (found %v), want the handle's %d", got, found, inode)
		}
		entry := fh.GetEntry().GetEntry()
		if keys := chunkFileKeys(entry); len(keys) != chunks || keys[0] != tornGen || entry.GetAttributes().GetMtime() != tornCrtime+9 {
			t.Fatalf("the handle holds chunks %v and mtime %d, want %d chunks from generation %d on and the event's mtime", keys, entry.GetAttributes().GetMtime(), chunks, tornGen)
		}
	}

	// The rename that brought the file, delivered again after a chmod.
	t.Run("rename of the open file onto its name", func(t *testing.T) {
		wfs, fh, inode := openTornReadFile(t, false)
		event := tornRename(tornGen, tornInode, 2000)
		touched(event.EventNotification.NewEntry)
		applySubscribed(t, wfs, event)
		check(t, wfs, fh, inode, 1)
	})
	// Another name of the file renamed over this one.
	t.Run("rename of a hard link of the open file onto its name", func(t *testing.T) {
		wfs, fh, inode := openTornReadFile(t, false)
		event := tornRename(tornGen, tornInode, 2000)
		linked := touched(event.EventNotification.NewEntry)
		linked.HardLinkId, linked.HardLinkCounter = []byte{7, 7, 7}, 1
		applySubscribed(t, wfs, event)
		check(t, wfs, fh, inode, 1)
	})
	// The delete of an earlier file of the same number arrives late, while
	// the cache holds the open file with a peer's append.
	t.Run("late delete of an earlier file", func(t *testing.T) {
		wfs, fh, inode := openTornReadFile(t, true)
		appended := touched(tornGenEntry("f", tornGen, tornInode))
		appended.Chunks = append(appended.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 9, Cookie: 1}, Offset: int64(appended.Attributes.FileSize), Size: 10, ModifiedTsNs: 9})
		wfs.mapPbIdFromFilerToLocal(appended)
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", appended), 2500); err != nil {
			t.Fatalf("cache the append: %v", err)
		}
		handled, _, detached := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{
			Path: "/d/f", TsNs: 2000, Deleted: true, Inode: tornInode, Crtime: tornCrtime, Signatures: []int32{tornWriter, tornFiler},
		})
		if !handled || detached {
			t.Fatalf("handled %v detached %v, want the event applied and the name kept", handled, detached)
		}
		check(t, wfs, fh, inode, 2)
	})
}

// The two halves of a rename the handle followed reach it one after the
// other, but other handles follow renames in between: the invalidation worker
// and a local rename's catch-up both move handles. The destination's half
// still brings the handle its own file.
func TestFollowedRenameSurvivesAnotherHandlesRename(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	tmp, to := util.FullPath("/dir/0100.json.tmp-7"), util.FullPath("/dir/elsewhere.json")
	event := staleRenameEvent(staleLaterInode, staleLaterCrt)
	moved := event.EventNotification.NewEntry
	moved.Name = to.Name()
	sigs := event.EventNotification.Signatures

	otherInode := staleLaterInode + 100
	otherPath := util.FullPath("/dir/other.json")
	wfs.inodeToPath.Lookup(otherPath, staleLaterCrt, false, false, otherInode, true)
	other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, otherInode, staleEntry("other.json", otherInode, staleLaterCrt, 10, "3,other"), staleLaterTsNs, staleOtherFiler)
	other.RememberPath(otherPath)

	wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: tmp, TsNs: event.TsNs, Signatures: sigs, RenamedTo: to, Inode: staleLaterInode, Crtime: staleLaterCrt})
	wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: otherPath, TsNs: event.TsNs + 1, Signatures: sigs, RenamedTo: "/dir/other2.json", Inode: otherInode, Crtime: staleLaterCrt})
	_, _, detached := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: to, Entry: moved, TsNs: event.TsNs, Signatures: sigs, RenamedFrom: tmp, Inode: staleLaterInode, Crtime: staleLaterCrt})

	if detached || fh.isDeleted {
		t.Fatal("handle detached from its own file by the other half of the rename it followed")
	}
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != to {
		t.Fatalf("renamed file answers to %q, want %s", got, to)
	}
	if got := other.FullPath(); got != "/dir/other2.json" {
		t.Fatalf("other handle path = %q, want /dir/other2.json", got)
	}
}
