//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// peerRename moves a name on the filer the way another mount does and returns
// the rename's event, which this mount's subscription has not received yet.
// The filer stamps the moved file.
func peerRename(fake *hardLinkFiler, from, to string, signatures ...int32) *filer_pb.SubscribeMetadataResponse {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	before := fake.resolve(from)
	fake.stamp++
	fake.blobs[string(before.HardLinkId)].CommitTsNs = fake.stamp
	fake.records[to] = &filer_pb.Entry{Name: to, HardLinkId: before.HardLinkId}
	delete(fake.records, from)
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, EventNotification: &filer_pb.EventNotification{
		OldEntry: before, NewEntry: fake.resolve(to), NewParentPath: "/", Signatures: signatures}}
}

// rewriteAndFlush replaces the whole content of the open file by one chunk.
func rewriteAndFlush(t *testing.T, wfs *WFS, fh *FileHandle, key uint64) fuse.Status {
	t.Helper()
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks, e.Attributes.FileSize = []*filer_pb.FileChunk{linkHandleChunk(key, 0)}, 100
	})
	fh.dirtyMetadata.Store(true)
	return wfs.doFlush(context.Background(), fh, 1000, 20, false, 0)
}

func wantChunks(t *testing.T, what string, entry *filer_pb.Entry, want ...uint64) {
	t.Helper()
	if got := chunkFileKeys(entry); !slices.Equal(got, want) {
		t.Fatalf("%s holds chunks %v, want %v", what, got, want)
	}
}

func wantInodeAt(t *testing.T, wfs *WFS, path util.FullPath, want uint64) {
	t.Helper()
	if got, _ := wfs.inodeToPath.GetInode(path); got != want {
		t.Fatalf("%s resolves to inode %d, want %d", path, got, want)
	}
}

// Another mount renames one of the two names of an open file. A write here is
// stored before the rename's event arrives: refused at the old name when that
// is the one the handle publishes through, and then stored under the other. The
// handle keeps that write over the event's older entry, also when the filer
// that logged the event has a store, and so a clock, of its own. The new name
// becomes one of the file's, looked up here before or not: once the peer
// removes the other name, the handle publishes through it.
func TestLateRenameEventNamesTheOpenHardLink(t *testing.T) {
	type variant struct {
		renamed, other string
		write          string
		lookedUp       bool
		otherClock     bool
	}
	var variants []variant
	for _, write := range []string{"none", "append", "rewrite"} {
		for _, lookedUp := range []bool{false, true} {
			for _, otherClock := range []bool{false, true} {
				variants = append(variants, variant{"tmp", "final", write, lookedUp, otherClock}, variant{"final", "tmp", write, lookedUp, otherClock})
			}
		}
	}
	for _, v := range variants {
		t.Run(fmt.Sprintf("%+v", v), func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			event := peerRename(fake, v.renamed, "moved", 5)
			code, held := fuse.OK, []uint64{1}
			switch v.write {
			case "append":
				code, held = appendAndFlush(t, wfs, fh, 9), []uint64{1, 9}
			case "rewrite":
				code, held = rewriteAndFlush(t, wfs, fh, 9), []uint64{9}
			}
			if code != fuse.OK {
				t.Fatalf("flush before the event: %v", code)
			}
			if v.otherClock {
				fh.entryVersionSignature.Store(7)
			}
			if v.lookedUp {
				wfs.inodeToPath.Lookup("/moved", 1, false, true, 42, true)
			}

			deliverPeerDelete(t, wfs, event)
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), held...)
			wantInodeAt(t, wfs, "/moved", inode)
			wantInodeAt(t, wfs, util.FullPath("/"+v.renamed), 0)
			if code := appendAndFlush(t, wfs, fh, 10); code != fuse.OK {
				t.Fatalf("flush after the event: %v", code)
			}

			peerUnlink(t, wfs, fake, v.other)
			if code := appendAndFlush(t, wfs, fh, 11); code != fuse.OK {
				t.Fatalf("flush after the peer removed %s: %v", v.other, code)
			}
			wantChunks(t, "/moved", fake.stored("moved"), append(held, 10, 11)...)
		})
	}
}

// A filer before 4.18 tells of a rename in two events, a create at the new name
// and then a delete of the old one. An open file goes along: what is written to
// it from then on is stored at the new name. A flush between the two still
// stores it at the old one.
func TestOpenFileFollowsARenameToldInTwoEvents(t *testing.T) {
	const dir = util.FullPath("/checkpoints/run")
	for _, between := range []bool{false, true} {
		t.Run(fmt.Sprintf("flush between=%v", between), func(t *testing.T) {
			wfs, fake, _, _, fh := newRenameCommitWFS(t)
			left := fake.stored(dir.Child("model.bin"))
			moved := proto.Clone(left).(*filer_pb.Entry)
			moved.Name = "model.old"
			now := time.Now().UnixNano()
			tell := func(tsNs int64, event *filer_pb.EventNotification) {
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: tsNs, EventNotification: event})
				wfs.metaCache.WaitForEntryInvalidations()
			}
			tell(now, &filer_pb.EventNotification{NewEntry: moved, NewParentPath: string(dir)})
			if between {
				if code := rewriteAndFlush(t, wfs, fh, 8); code != fuse.OK {
					t.Fatalf("flush between the events: %v", code)
				}
				left = fake.stored(dir.Child("model.bin"))
			}
			fake.mu.Lock()
			fake.entries[dir.Child(moved.Name)] = moved
			delete(fake.entries, dir.Child(left.Name))
			fake.mu.Unlock()
			tell(now+1, &filer_pb.EventNotification{OldEntry: left})

			if code := rewriteAndFlush(t, wfs, fh, 9); code != fuse.OK {
				t.Fatalf("flush after the rename: %v", code)
			}
			wantChunks(t, "the new name", fake.stored(dir.Child("model.old")), 9)
			if fake.stored(dir.Child("model.bin")) != nil {
				t.Error("the flush made the old name again")
			}
		})
	}
}

// Another mount rewrites the open file through a name this one never saw and
// renames that name. The handle takes the new content, which shares no chunk
// with its own, and the file keeps the new name: by the event's position when
// it was logged by the filer the handle's entry came from, else by the time of
// the write.
func TestPeerRewriteAndRenameOfAnUnknownName(t *testing.T) {
	for _, tc := range []struct {
		name      string
		signature int32
		mtime     int64
	}{
		{"same clock", 0, 1},
		{"another clock", 7, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			fh.entryVersionSignature.Store(tc.signature)
			wfs.inodeToPath.RemovePath("/tmp", nil)
			rewritten := fake.stored("tmp")
			rewritten.Chunks = []*filer_pb.FileChunk{linkHandleChunk(8, 0)}
			rewritten.Attributes.Mtime = tc.mtime
			fake.mu.Lock()
			fake.store(rewritten)
			fake.mu.Unlock()

			deliverPeerDelete(t, wfs, peerRename(fake, "tmp", "moved", 5))
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), 8)
			wantInodeAt(t, wfs, "/moved", inode)
			peerUnlink(t, wfs, fake, "final")
			if code := appendAndFlush(t, wfs, fh, 10); code != fuse.OK {
				t.Fatalf("flush after the peer removed the other name: %v", code)
			}
			wantChunks(t, "/moved", fake.stored("moved"), 8, 10)
		})
	}
}

func TestWrittenAfter(t *testing.T) {
	at := func(sec int64, ns int32) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: sec, MtimeNs: ns}}
	}
	for _, tc := range []struct {
		a, b *filer_pb.Entry
		want bool
	}{
		{at(2, 0), at(1, 5), true},
		{at(1, 5), at(1, 4), true},
		{at(1, 5), at(1, 5), false},
		{at(1, 4), at(1, 5), false},
		{at(1, 5), at(2, 0), false},
		{at(1, 0), nil, true},
		{nil, at(1, 0), false},
	} {
		if got := writtenAfter(tc.a, tc.b); got != tc.want {
			t.Errorf("writtenAfter(%v, %v) = %v", tc.a.GetAttributes(), tc.b.GetAttributes(), got)
		}
	}
}

// The file is opened by its nodeid after the peer renamed its first name and
// before the event arrives. The open leaves the old name, and the event still
// gives the open file the new one.
func TestLateRenameEventAfterAnOpenLeftTheName(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	wfs.ReleaseHandle(fh.fh)
	event := peerRename(fake, "tmp", "moved")
	in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_WRONLY)}
	out := &fuse.OpenOut{}
	code := wfs.Open(make(chan struct{}), in, out)
	if code == fuse.Status(syscall.ESTALE) { // the kernel looks it up and opens once more
		lookupInRoot(t, wfs, "final")
		code = wfs.Open(make(chan struct{}), in, out)
	}
	if code != fuse.OK {
		t.Fatalf("open after the peer renamed the first name: %v", code)
	}
	reopened := wfs.GetHandle(FileHandleId(out.Fh))
	t.Cleanup(func() { wfs.ReleaseHandle(reopened.fh) })
	wantInodeAt(t, wfs, "/tmp", 0)

	deliverPeerDelete(t, wfs, event)
	wantInodeAt(t, wfs, "/moved", inode)
	peerUnlink(t, wfs, fake, "final")
	if code := appendAndFlush(t, wfs, reopened, 2); code != fuse.OK {
		t.Fatalf("flush after the peer removed the other name: %v", code)
	}
	wantChunks(t, "/moved", fake.stored("moved"), 1, 2)
}

// The peer renames a name the handle was flushed off, and by the time the
// event arrives a new file is open here at the old name. That file keeps the
// name, and the renamed one gets its new name though nothing looked it up.
func TestLateRenameEventPassesANewFileAtTheOldName(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	event := peerRename(fake, "tmp", "moved")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	created := wfs.inodeToPath.Lookup("/tmp", 5, false, false, 0, true)
	other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, created, &filer_pb.Entry{Name: "tmp",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Crtime: 5, Mtime: 5}}, event.TsNs+1, 0)
	t.Cleanup(func() { other.dirtyPages.Destroy() })

	deliverPeerDelete(t, wfs, event)
	wantInodeAt(t, wfs, "/tmp", created)
	wantInodeAt(t, wfs, "/moved", inode)
	if fh.isDeleted || other.isDeleted {
		t.Fatalf("marked deleted: the renamed file %v, the new one %v", fh.isDeleted, other.isDeleted)
	}
}

// Two names of a file whose entry has no inode number are open here as two
// inodes. The rename moves the one at the old name, and the other handle, of
// the same file, does not count as replaced.
func TestPeerRenameOfALinkOpenAsTwoInodes(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	second := wfs.inodeToPath.Lookup("/final", 1, false, false, 0, true)
	other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, second, fake.stored("final"), fake.stamp, 0)
	t.Cleanup(func() { other.dirtyPages.Destroy() })
	for range 100 { // whatever order the map gives them in
		if got := wfs.fhMap.FindHardLink(fh.baseEntry.Load().HardLinkId, inode); len(got) != 2 || got[0] != fh {
			t.Fatal("found the other handle of the file, not the one on the inode asked for")
		}
	}
	deliverPeerDelete(t, wfs, peerRename(fake, "tmp", "moved"))
	wantInodeAt(t, wfs, "/moved", inode)
	wantInodeAt(t, wfs, "/final", second)
	if fh.isDeleted || other.isDeleted {
		t.Fatalf("marked deleted: the renamed name's handle %v, the other's %v", fh.isDeleted, other.isDeleted)
	}
}

// Of two handles on the file, the one marked deleted does not take the name a
// peer's link gives the file: the live one does.
func TestPeerLinkNamesTheLiveHandleOfTheFile(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	second := wfs.inodeToPath.Lookup("/final", 1, false, false, 0, true)
	other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, second, fake.stored("final"), fake.stamp, 0)
	t.Cleanup(func() { other.dirtyPages.Destroy() })
	lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
	fh.isDeleted = true
	wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	for i := range 20 { // whatever order the map gives them in
		name := fmt.Sprintf("link%d", i)
		for _, event := range linkByPeer(fake, "final", name) {
			deliverPeerDelete(t, wfs, event)
		}
		wantInodeAt(t, wfs, util.FullPath("/"+name), second)
	}
}

// A peer gave the open file one more name and removed it again. A file created
// here at that name before the removal's event arrives is a file of its own.
func TestCreateAtANameAPeerGaveAndRemoved(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.option.DefaultPermissions = true
	for _, event := range linkByPeer(fake, "tmp", "final") {
		deliverPeerDelete(t, wfs, event)
	}
	wantInodeAt(t, wfs, "/final", inode)
	removal := peerDelete(t, fake, "final")

	created := createForWrite(t, wfs, "final")
	t.Cleanup(func() { created.dirtyPages.Destroy() })
	if created == fh || created.inode == inode {
		t.Fatal("the new file shares the open file's handle")
	}
	deliverPeerDelete(t, wfs, removal)
	wantInodeAt(t, wfs, "/final", created.inode)
	for _, open := range []*FileHandle{created, fh} {
		if code := appendAndFlush(t, wfs, open, 3); code != fuse.OK {
			t.Fatalf("flush of %s: %v", open.FullPath(), code)
		}
	}
	wantStored(t, fake, "final", 1, 0)
	wantStored(t, fake, "tmp", 2, 1)
}

// Only a rename's event leaves the content alone. A peer's write that a filer
// with a clock of its own logged reaches the open handle as before.
func TestPeerWriteOnAnotherClockReachesTheOpenHardLink(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fh.entryVersionSignature.Store(7)
	before, written := fake.stored("final"), fake.stored("final")
	written.Chunks = append(written.Chunks, linkHandleChunk(8, 100))
	fake.mu.Lock()
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/", EventNotification: &filer_pb.EventNotification{
		OldEntry: before, NewEntry: fake.store(written), NewParentPath: "/", Signatures: []int32{5}}}
	event.TsNs = fake.stamp
	fake.mu.Unlock()
	deliverPeerDelete(t, wfs, event)
	wantChunks(t, "the handle", fh.GetEntry().GetEntry(), 1, 8)
}

// A rename's or a link's event gives an open file no name that is not the
// file's by now, and a handle marked deleted, whose flushes are skipped, no name
// at all.
func TestLateEventLeavesOtherNamesAlone(t *testing.T) {
	const another = 77
	for name, tc := range map[string]struct {
		prepare func(t *testing.T, wfs *WFS, fh *FileHandle)
		own     bool
		want    uint64
		dropped bool // the kernel is told to look the name up again
	}{
		"free": {want: 42},
		"another file's": {prepare: func(t *testing.T, wfs *WFS, _ *FileHandle) {
			wfs.inodeToPath.Lookup("/moved", 5, false, false, another, true)
		}, want: another},
		"handle deleted": {prepare: func(t *testing.T, _ *WFS, fh *FileHandle) { fh.isDeleted = true }},
		"not hard links": {prepare: func(t *testing.T, _ *WFS, fh *FileHandle) { fh.baseEntry.Store(&filer_pb.Entry{Name: "final"}) }},
		"inode forgotten": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			wfs.inodeToPath.Forget(fh.inode, 2, nil, nil)
		}},
		"this mount's own":   {own: true},
		"cached, gone again": {prepare: func(t *testing.T, wfs *WFS, _ *FileHandle) { wfs.inodeToPath.MarkChildrenCached("/") }},
		"cached, replaced":   {prepare: func(t *testing.T, wfs *WFS, _ *FileHandle) { cacheInRoot(t, wfs, &filer_pb.Entry{Name: "moved"}) }},
		"cached, still the file's": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			cacheInRoot(t, wfs, &filer_pb.Entry{Name: "moved", HardLinkId: fh.baseEntry.Load().HardLinkId})
		}, want: 42},
		// one the kernel still knows by the name, though the peer removed it
		"cached, a removed file's before": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			wfs.inodeToPath.Lookup("/moved", 5, false, false, another, true)
			cacheInRoot(t, wfs, &filer_pb.Entry{Name: "moved", HardLinkId: fh.baseEntry.Load().HardLinkId})
		}, want: 42, dropped: true},
		"cached, another open file's": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			wfs.inodeToPath.Lookup("/moved", 5, false, false, another, true)
			other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, another, &filer_pb.Entry{Name: "moved", Attributes: &filer_pb.FuseAttributes{}}, 1<<40, 0)
			t.Cleanup(func() { other.dirtyPages.Destroy() })
			cacheInRoot(t, wfs, &filer_pb.Entry{Name: "moved", HardLinkId: fh.baseEntry.Load().HardLinkId})
		}, want: another},
	} {
		for _, linked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, linked %v", name, linked), func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				linkInRoot(t, wfs, inode, "final")
				wfs.inodeToPath.RemovePath("/tmp", nil)
				if tc.prepare != nil {
					tc.prepare(t, wfs, fh)
				}
				id := fh.baseEntry.Load().HardLinkId
				invalidation := meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/moved", TsNs: fake.stamp + 1, HardLinkId: id}
				if linked {
					invalidation.Path, invalidation.RenamedTo = "/moved", ""
					invalidation.Entry = &filer_pb.Entry{Name: "moved", HardLinkId: id}
				}
				if tc.own {
					invalidation.Signatures = []int32{wfs.signature}
				}
				dropped := false
				oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
				kernelEntryNotify = func(_ *fuse.Server, _ uint64, name string) fuse.Status {
					dropped = dropped || name == "moved"
					return fuse.OK
				}
				kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
				t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
				wfs.fuseServer = &fuse.Server{}

				wfs.onEntryInvalidation(invalidation)
				wantInodeAt(t, wfs, "/moved", tc.want)
				if dropped != tc.dropped {
					t.Fatalf("kernel lookup of moved dropped: %v, want %v", dropped, tc.dropped)
				}
			})
		}
	}
}

// linkByPeer gives the file at from another name on the filer the way another
// mount does and returns the events: the file with its link id and count, and
// the new name.
func linkByPeer(fake *hardLinkFiler, from, to string, signatures ...int32) []*filer_pb.SubscribeMetadataResponse {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	before := fake.resolve(from)
	linked := proto.Clone(before).(*filer_pb.Entry)
	if len(linked.HardLinkId) == 0 {
		linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 1
	}
	linked.HardLinkCounter++
	events := []*filer_pb.SubscribeMetadataResponse{{Directory: "/", EventNotification: &filer_pb.EventNotification{OldEntry: before, NewEntry: fake.store(linked), NewParentPath: "/", Signatures: signatures}}}
	events[0].TsNs = fake.stamp
	linked.Name = to
	events = append(events, &filer_pb.SubscribeMetadataResponse{Directory: "/", EventNotification: &filer_pb.EventNotification{NewEntry: fake.store(linked), NewParentPath: "/", Signatures: signatures}})
	events[1].TsNs = fake.stamp
	return events
}

// Another mount links the open file to a second name, which nothing here ever
// looked up, and the first one goes. The handle goes on under the second, also
// when the cached directory shows all of that before the first event reaches
// the handle.
func TestPeerLinkNamesTheOpenFile(t *testing.T) {
	for name, take := range map[string]func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse{
		"removed": func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
			return []*filer_pb.SubscribeMetadataResponse{peerDelete(t, fake, "tmp")}
		},
		// the filer logs a rename over a file as a delete and a rename
		"replaced": func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
			removed := peerDelete(t, fake, "tmp")
			fake.mu.Lock()
			defer fake.mu.Unlock()
			source := &filer_pb.Entry{Name: "source", Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 5, Mtime: 5}}
			target := proto.Clone(source).(*filer_pb.Entry)
			target.Name = "tmp"
			moved := &filer_pb.EventNotification{OldEntry: source, NewEntry: fake.store(target), NewParentPath: "/"}
			return []*filer_pb.SubscribeMetadataResponse{removed, {Directory: "/", TsNs: fake.stamp, EventNotification: moved}}
		},
	} {
		for _, cacheAhead := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, cache ahead %v", name, cacheAhead), func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				events := func() []*filer_pb.SubscribeMetadataResponse {
					return append(linkByPeer(fake, "tmp", "final"), take(t, fake)...)
				}
				if cacheAhead {
					wfs.inodeToPath.MarkChildrenCached("/")
					if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored("tmp")), fake.stamp); err != nil {
						t.Fatal(err)
					}
					held := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
					for _, event := range events() {
						if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
							t.Fatal(err)
						}
					}
					wfs.fhLockTable.ReleaseLock(fh.fh, held)
					wfs.metaCache.WaitForEntryInvalidations()
				} else {
					for _, event := range events() {
						deliverPeerDelete(t, wfs, event)
					}
				}
				wantInodeAt(t, wfs, "/final", inode)
				if got, _ := wfs.inodeToPath.GetInode("/tmp"); got == inode {
					t.Fatal("/tmp still answers to the open file")
				}
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
					t.Fatalf("flush after the first name went: %v", code)
				}
				wantChunks(t, "/final", fake.stored("final"), 1, 2)
			})
		}
	}
}

// An earlier file of the new name was looked up here, in a directory this mount
// does not cache, so that one has the name here when the event arrives. No event
// waits for the filer to say whose name it is. The open file is flushed through
// it once no other name is known here, for as long as the filer has it there.
func TestPeerLinkOverAFileSeenBefore(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	deliver := func(t *testing.T, wfs *WFS, fake *hardLinkFiler, events ...*filer_pb.SubscribeMetadataResponse) {
		t.Helper()
		asked := fake.lookups
		for _, event := range events {
			deliverPeerDelete(t, wfs, event)
		}
		if fake.lookups != asked {
			t.Fatalf("the events waited for %d lookups", fake.lookups-asked)
		}
	}
	for name, link := range map[string]func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse{
		"linked": func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
			return append(linkByPeer(fake, "tmp", "final"), peerDelete(t, fake, "tmp"))
		},
		"moved there from a name not known here": func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
			linked := linkByPeer(fake, "tmp", "other")
			return []*filer_pb.SubscribeMetadataResponse{linked[0], peerRename(fake, "other", "final"), peerDelete(t, fake, "tmp")}
		},
		"moved there with no name known here": func(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
			linked := linkByPeer(fake, "tmp", "other")
			return []*filer_pb.SubscribeMetadataResponse{linked[0], peerDelete(t, fake, "tmp"), peerRename(fake, "other", "final")}
		},
	} {
		for then, follow := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle){
			"flushed again": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
				if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
					t.Fatalf("the second flush: %v", code)
				}
				wantChunks(t, "/final", fake.stored("final"), 1, 2, 3)
			},
			"flushed by the timer": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
				fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks = append(e.Chunks, linkHandleChunk(3, 200)) })
				fh.dirtyMetadata.Store(true)
				if err := wfs.flushFileMetadata(fh); err != nil {
					t.Fatal(err)
				}
				wantChunks(t, "/final", fake.stored("final"), 1, 2, 3)
				peerDelete(t, fake, "final")
				if code := appendAndFlush(t, wfs, fh, 4); code != fuse.OK || !fh.isDeleted {
					t.Fatalf("flush of the removed file: %v, marked deleted %v", code, fh.isDeleted)
				}
			},
			"renamed": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
				deliver(t, wfs, fake, peerRename(fake, "final", "kept"))
				wantInodeAt(t, wfs, "/kept", fh.inode)
				if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
					t.Fatalf("flush after the rename: %v", code)
				}
				wantChunks(t, "/kept", fake.stored("kept"), 1, 2, 3)
			},
			"removed": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
				deliver(t, wfs, fake, peerDelete(t, fake, "final"))
				if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK || !fh.isDeleted {
					t.Fatalf("flush of the removed file: %v, marked deleted %v", code, fh.isDeleted)
				}
				if fake.stored("final") != nil {
					t.Fatal("the flush made /final again")
				}
			},
			"replaced while it lives on": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
				linkByPeer(fake, "final", "unknown")
				peerDelete(t, fake, "final")
				fake.mu.Lock()
				fake.store(&filer_pb.Entry{Name: "final", Chunks: []*filer_pb.FileChunk{linkHandleChunk(50, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 44, Crtime: 5}})
				fake.mu.Unlock()
				if code := appendAndFlush(t, wfs, fh, 3); code != fuse.EIO || fh.isDeleted {
					t.Fatalf("flush without a name: %v, want EIO; marked deleted %v", code, fh.isDeleted)
				}
				wantChunks(t, "/final", fake.stored("final"), 50)
				wantChunks(t, "/unknown", fake.stored("unknown"), 1, 2)
			},
		} {
			t.Run(name+", then "+then, func(t *testing.T) {
				wfs, fake, fh, _ := openLinkTestFile(t)
				fake.mu.Lock()
				fake.store(&filer_pb.Entry{Name: "final", Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 1}})
				fake.mu.Unlock()
				holder := wfs.inodeToPath.Lookup("/final", 1, false, false, 43, true)
				wfs.readAuth = newReadAuth(wfs)
				deliver(t, wfs, fake, peerDelete(t, fake, "final"))
				deliver(t, wfs, fake, link(t, fake)...)
				wantInodeAt(t, wfs, "/final", holder)
				if path := wfs.readAuth.paths[linkHandleChunk(1, 0).GetFileIdString()]; path != "/final" {
					t.Fatalf("read tokens are asked for at %q", path)
				}
				fake.failName, fake.failLookups, fake.deleted = "final", 1, true
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK || fake.failLookups != 0 {
					t.Fatalf("flush after the first name went: %v, %d failed lookups left", code, fake.failLookups)
				}
				wantChunks(t, "/final", fake.stored("final"), 1, 2)
				follow(t, wfs, fake, fh)
			})
		}
	}
}

// A flush that could not read a link change leaves it to the next one, also when
// the handle has no name here and its base is from before the first link.
func TestFlushKeepsALinkChangeItCouldNotRead(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	wfs, fake, fh, _ := openLinkTestFile(t)
	id := linkByPeer(fake, "tmp", "final")[0].EventNotification.NewEntry.HardLinkId
	fh.linkRefresh = id
	wfs.inodeToPath.RemovePath("/tmp", nil)
	fake.failName, fake.failLookups, fake.deleted = "tmp", 1000, true
	if code := appendAndFlush(t, wfs, fh, 2); code == fuse.OK || !bytes.Equal(fh.linkRefresh, id) {
		t.Fatalf("flush without an answer: %v, link id kept %v", code, bytes.Equal(fh.linkRefresh, id))
	}
	fake.failLookups = 0
	if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("the next flush: %v", code)
	}
	wantStored(t, fake, "final", 2, 2)
}

// Another mount renames a name of a hard-linked file and puts a new file there.
// When a flush here found the file gone from the name and a lookup gave it to
// the new file, the late event of the rename leaves the new file where it is.
// An inode that still is the renamed file's moves, also when the new file was
// created with the same number.
func TestLateRenameEventLeavesTheFileThatTookTheName(t *testing.T) {
	for name, tc := range map[string]struct {
		number   uint64 // the new file's
		lookedUp bool
	}{
		"looked up":                 {77, true},
		"not looked up":             {77, false},
		"not looked up, one number": {42, false},
	} {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, closed %v", name, closed), func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				linkInRoot(t, wfs, inode, "final")
				event := peerRename(fake, "tmp", "moved", 5)
				if tc.lookedUp {
					if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
						t.Fatalf("flush before the event: %v", code)
					}
				}
				link := fh.baseEntry.Load().HardLinkId
				if closed {
					wfs.ReleaseHandle(fh.fh)
				}
				cacheInRoot(t, wfs, &filer_pb.Entry{Name: "moved", HardLinkId: link})
				cacheInRoot(t, wfs, &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: tc.number, FileMode: 0o600, Crtime: 5}})
				wantNew, wantMoved := uint64(0), inode
				if tc.lookedUp {
					wantNew = wfs.inodeToPath.Lookup("/tmp", 5, false, false, tc.number, true)
					if closed {
						wantMoved = 0 // unknown until it is looked up
					}
				}

				wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/moved", TsNs: event.TsNs, Inode: 42, HardLinkId: link})
				wantInodeAt(t, wfs, "/tmp", wantNew)
				wantInodeAt(t, wfs, "/moved", wantMoved)
			})
		}
	}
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

// A peer removes one name of the open file, and a write here is stored through
// the handle's name before the event arrives. The handle's content is newer
// than the event, and the removed name still leaves the file: a file created
// at it later would share the inode. It stays where it is the file's again.
func TestLateUnlinkEventAfterAFlushTakesTheName(t *testing.T) {
	for name, tc := range map[string]struct {
		prepare func(t *testing.T, wfs *WFS, fh *FileHandle)
		own     bool
		stays   bool
	}{
		"gone":             {},
		"cached, replaced": {prepare: func(t *testing.T, wfs *WFS, _ *FileHandle) { cacheInRoot(t, wfs, &filer_pb.Entry{Name: "final"}) }},
		"cached, relinked": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			cacheInRoot(t, wfs, &filer_pb.Entry{Name: "final", HardLinkId: fh.baseEntry.Load().HardLinkId})
		}, stays: true},
		"this mount's own": {own: true, stays: true},
		// stored through it later than the event
		"the handle's name": {prepare: func(t *testing.T, wfs *WFS, fh *FileHandle) {
			wfs.inodeToPath.RemovePath("/tmp", nil)
			wfs.inodeToPath.AddAlias(fh.inode, "/tmp")
		}, stays: true},
		"another file's": {prepare: func(t *testing.T, _ *WFS, fh *FileHandle) {
			fh.baseEntry.Store(&filer_pb.Entry{Name: "final", HardLinkId: []byte("another")})
		}, stays: true},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			event := peerDelete(t, fake, "final")
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush before the event: %v", code)
			}
			if tc.prepare != nil {
				tc.prepare(t, wfs, fh)
			}
			link := event.EventNotification.OldEntry.HardLinkId
			invalidation := meta_cache.EntryInvalidation{Path: "/final", Deleted: true, TsNs: event.TsNs, HardLinkId: link, LiveHardLinkId: link}
			if tc.own {
				invalidation.Signatures = []int32{wfs.signature}
			}
			wfs.onEntryInvalidation(invalidation)
			if tc.stays {
				wantInodeAt(t, wfs, "/final", inode)
				return
			}
			wantInodeAt(t, wfs, "/final", 0)
			if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK || fh.isDeleted {
				t.Fatalf("flush after the event: %v, marked deleted %v", code, fh.isDeleted)
			}
			wantStored(t, fake, "tmp", 3, 1)
		})
	}
}

// Another hard-linked file had the open file's name for a while. The cache is
// ahead of that event and shows the open file there again: it keeps the name
// and its content. Files that other clients store have no inode number, and
// one created within the same second can have the same one.
func TestLateEventOfAnotherLinkYieldsToTheCache(t *testing.T) {
	for _, tc := range []struct {
		linked       bool // the open file has another name, too
		held, inode  uint64
		createdLater int64
	}{
		{false, 42, 43, 0},
		{false, 42, 0, 0},
		{false, 0, 0, 1},
		{true, 42, 43, 0},
		{true, 42, 0, 0},
		{true, 0, 0, 0},
		{true, 42, 42, 0},
	} {
		t.Run(fmt.Sprintf("%+v", tc), func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			if tc.linked {
				linkInRoot(t, wfs, inode, "final")
				wfs.inodeToPath.RemovePath("/final", nil)
			}
			held := fake.stored("tmp")
			held.Attributes.Inode = tc.held
			fh.SetEntry(proto.Clone(held).(*filer_pb.Entry))
			fh.baseEntry.Store(proto.Clone(held).(*filer_pb.Entry))
			cacheInRoot(t, wfs, held)
			other := &filer_pb.Entry{Name: "tmp", HardLinkId: []byte("other"), HardLinkCounter: 2, Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0)},
				Attributes: &filer_pb.FuseAttributes{Inode: tc.inode, Crtime: held.Attributes.Crtime + tc.createdLater, Mtime: 5}}
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", Entry: other, TsNs: fake.stamp + 1,
				Inode: tc.inode, Crtime: other.Attributes.Crtime, HardLinkId: other.HardLinkId})
			if fh.isDeleted {
				t.Fatal("the open file was marked deleted at a name it has")
			}
			wantInodeAt(t, wfs, "/tmp", inode)
			if got := fh.baseEntry.Load().GetHardLinkId(); !bytes.Equal(got, held.HardLinkId) {
				t.Fatalf("the open file holds link %x, want %x", got, held.HardLinkId)
			}
			wantChunks(t, "the open file", fh.GetEntry().GetEntry(), 1)
		})
	}
}

// A peer writes to a name of the open file and then puts another file there.
// The cache is ahead of the first event and shows that other file. The handle
// takes the write, and goes on under the name it knows besides.
func TestLateEventLeavesTheNameAnotherFileHas(t *testing.T) {
	for _, number := range []uint64{0, 43} {
		t.Run(fmt.Sprintf("inode %d", number), func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			written := fake.stored("tmp")
			written.Chunks = append(written.Chunks, linkHandleChunk(8, 100))
			fake.mu.Lock()
			written = fake.store(written)
			event := meta_cache.EntryInvalidation{Path: "/tmp", Entry: written, TsNs: fake.stamp, Inode: 42, HardLinkId: written.HardLinkId}
			fake.mu.Unlock()
			peerDelete(t, fake, "tmp")
			cacheInRoot(t, wfs, &filer_pb.Entry{Name: "tmp", Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: number, Crtime: 5, Mtime: 5}})

			if _, _, detached := wfs.invalidateOpenFileHandle(event); !detached {
				t.Error("the kernel keeps its lookup of the name")
			}
			wantInodeAt(t, wfs, "/tmp", 0)
			wantInodeAt(t, wfs, "/final", inode)
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), 1, 8)
			if !bytes.Equal(fh.linkRefresh, event.HardLinkId) {
				t.Error("the next flush does not read the entry under the other name")
			}
			if code := appendAndFlush(t, wfs, fh, 9); code != fuse.OK {
				t.Fatalf("flush after the event: %v", code)
			}
			wantChunks(t, "/final", fake.stored("final"), 1, 8, 9)
			wantStored(t, fake, "final", 3, 1)
		})
	}
}

// A peer links the open file to a name nothing here knows, through a filer
// with a clock of its own, and a write here is stored before the event of that
// name arrives. The handle gets the name and keeps its write, unless the
// event's content was written later. A later write of the peer through the name
// reaches the handle as any does.
func TestLateLinkEventOnAnotherClock(t *testing.T) {
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprintf("written later %v", later), func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			event := linkByPeer(fake, "tmp", "moved", 5)[1]
			if code := rewriteAndFlush(t, wfs, fh, 9); code != fuse.OK {
				t.Fatalf("flush before the event: %v", code)
			}
			fh.entryVersionSignature.Store(7)
			want := uint64(9)
			if later {
				want = 8
				linked := event.EventNotification.NewEntry
				linked.Chunks, linked.Attributes.Mtime = []*filer_pb.FileChunk{linkHandleChunk(want, 0)}, 9
			}
			deliverPeerDelete(t, wfs, event)
			wantInodeAt(t, wfs, "/moved", inode)
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), want)

			before := event.EventNotification.NewEntry
			written := proto.Clone(before).(*filer_pb.Entry)
			written.Chunks = append(written.Chunks, linkHandleChunk(10, 100))
			deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: event.TsNs + 1, EventNotification: &filer_pb.EventNotification{
				OldEntry: before, NewEntry: written, NewParentPath: "/", Signatures: []int32{5}}})
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), chunkFileKeys(written)...)
		})
	}
}

// Another mount renamed /other over /file, the new name was opened here, and a
// later file at /other is in the listing here already: that file keeps its
// inode.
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
