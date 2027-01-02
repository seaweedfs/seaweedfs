//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// peerMoveOrRemove renames a file without hard links to another name as another
// mount does, or removes it if to is "". It returns the event, which has not
// reached this mount.
func peerMoveOrRemove(fake *hardLinkFiler, from, to string) *filer_pb.SubscribeMetadataResponse {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	change := &filer_pb.EventNotification{OldEntry: fake.resolve(from), Signatures: []int32{99}}
	delete(fake.records, from)
	fake.stamp++
	if to != "" {
		moved := proto.Clone(change.OldEntry).(*filer_pb.Entry)
		moved.Name = to
		change.NewEntry, change.NewParentPath = fake.store(moved), "/"
	}
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, MutationTsNs: fake.stamp, EventNotification: change}
}

// smallFile is a file of one chunk.
func smallFile(name string, inode, chunk uint64) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Chunks: []*filer_pb.FileChunk{linkHandleChunk(chunk, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 1000, Gid: 20, Crtime: 5, Mtime: 5, FileSize: 100}}
}

// writeChunk appends a chunk to the open file, which has whole chunks only.
func writeChunk(fh *FileHandle, key uint64) {
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(key, int64(len(e.Chunks))*100))
		e.Attributes.FileSize = uint64(len(e.Chunks)) * 100
	})
	fh.dirtyMetadata.Store(true)
}

// knowNames has this mount look the names up and list their directory, which it
// goes by until an event comes.
func knowNames(t *testing.T, wfs *WFS, fake *hardLinkFiler, names ...string) {
	t.Helper()
	for _, name := range names {
		header := rootCaller()
		if code := wfs.Lookup(make(chan struct{}), &header, name, &fuse.EntryOut{}); code != fuse.OK {
			t.Fatalf("lookup %s: %v", name, code)
		}
		cacheStored(t, wfs, fake, name)
	}
	wfs.inodeToPath.MarkChildrenCached("/")
}

// takeNameHere has this mount take /tmp from the file it is known by here.
func takeNameHere(t *testing.T, wfs *WFS, how string) (newer *FileHandle) {
	t.Helper()
	switch how {
	case "unlinked":
		unlinkInRoot(t, wfs, "tmp")
	case "renamed over":
		in := &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}
		if code := wfs.Rename(make(chan struct{}), in, "next", "tmp"); code != fuse.OK {
			t.Fatalf("rename: %v", code)
		}
	case "created":
		newer, _ = createInRoot(t, wfs, "tmp")
	default:
		var code fuse.Status
		out, header := &fuse.EntryOut{}, rootCaller()
		switch how {
		case "made a node":
			code = wfs.Mknod(make(chan struct{}), &fuse.MknodIn{InHeader: header, Mode: fuse.S_IFREG | 0o600}, "tmp", out)
		case "made a directory":
			code = wfs.Mkdir(make(chan struct{}), &fuse.MkdirIn{InHeader: header, Mode: 0o700}, "tmp", out)
		case "made a symlink":
			code = wfs.Symlink(make(chan struct{}), &header, "next", "tmp", out)
		}
		if code != fuse.OK {
			t.Fatalf("%s: %v", how, code)
		}
	}
	return newer
}

// Another client renames or removes a file that is open here, and before the
// event of that comes, this mount takes the name as well. What is written to the
// open file from then on goes to the renamed file. It does not go to what has the
// name now, nor is it dropped as that of a file this mount has removed.
func TestNameTakenHereAfterAnotherClientTookIt(t *testing.T) {
	for _, how := range []string{"unlinked", "renamed over", "created", "made a node", "made a directory", "made a symlink"} {
		for _, movedTo := range []string{"moved", ""} {
			for _, refilled := range []bool{false, true} {
				if refilled && how != "unlinked" && how != "renamed over" {
					continue // the name is not free then
				}
				for _, flushedFirst := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s here, moved to %q, another file there %v, flushed before the event %v", how, movedTo, refilled, flushedFirst), func(t *testing.T) {
						wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
						fake.mu.Lock()
						fake.store(smallFile("next", 43, 50))
						fake.mu.Unlock()
						if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
							t.Fatalf("flush: %v", code)
						}
						if how == "unlinked" || how == "renamed over" {
							knowNames(t, wfs, fake, "tmp", "next")
						}
						event := peerMoveOrRemove(fake, "tmp", movedTo)
						if refilled {
							fake.mu.Lock()
							fake.store(smallFile("tmp", 44, 60))
							fake.mu.Unlock()
						}

						newer := takeNameHere(t, wfs, how)
						if newer == fh {
							t.Fatalf("the new file has the handle of the earlier one")
						}
						if now, found := wfs.inodeToPath.GetInode("/tmp"); found && now == inode {
							t.Errorf("the name still leads to the earlier file")
						}
						if newer != nil {
							if code := appendAndFlush(t, wfs, newer, 7); code != fuse.OK {
								t.Fatalf("flush of the new file: %v", code)
							}
						}
						here := fake.stored("tmp")

						deliver := func() {
							if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
								t.Errorf("apply the event: %v", err)
							}
						}
						delivered := make(chan struct{})
						if flushedFirst {
							go func() {
								defer close(delivered)
								time.Sleep(50 * time.Millisecond)
								deliver()
							}()
						} else {
							deliver()
							wfs.metaCache.WaitForEntryInvalidations()
							close(delivered)
						}
						writeChunk(fh, 3)
						code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false)
						<-delivered
						if code != fuse.OK {
							t.Errorf("flush of the open file: %v", code)
						}
						if movedTo != "" {
							wantChunks(t, "the renamed file", fake.stored(movedTo), 1, 2, 3)
						}
						if now := fake.stored("tmp"); !proto.Equal(now, here) {
							t.Errorf("the write changed what has the name now: %v, was %v", now, here)
						}
						if stays := movedTo != ""; fh.isDeleted == stays {
							t.Errorf("the open file counts as deleted: %v", fh.isDeleted)
						}
					})
				}
			}
		}
	}
}

// The other client does so again with the file made here since, open as well, and
// this mount takes the name once more, all before an event comes. Each of the two
// open files is found by its own.
func TestNameTakenHereFromOneFileAfterTheOther(t *testing.T) {
	for _, how := range []string{"unlinked", "renamed over", "created", "made a node", "made a directory", "made a symlink"} {
		for _, movedTo := range [][2]string{{"a", "b"}, {"a", ""}, {"", "b"}} {
			for _, flushedFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s here, moved to %q, flushed before the events %v", how, movedTo, flushedFirst), func(t *testing.T) {
					wfs, fake, first, _ := openPeerUnlinkTestFile(t)
					fake.mu.Lock()
					fake.store(smallFile("next", 43, 50))
					fake.mu.Unlock()
					if code := appendAndFlush(t, wfs, first, 2); code != fuse.OK {
						t.Fatalf("flush: %v", code)
					}
					events := []*filer_pb.SubscribeMetadataResponse{peerMoveOrRemove(fake, "tmp", movedTo[0])}
					second, _ := createInRoot(t, wfs, "tmp")
					if code := appendAndFlush(t, wfs, second, 7); code != fuse.OK || second == first {
						t.Fatalf("flush of the second file: %v", code)
					}
					if how == "unlinked" || how == "renamed over" {
						knowNames(t, wfs, fake, "tmp", "next")
					}
					events = append(events, peerMoveOrRemove(fake, "tmp", movedTo[1]))
					takeNameHere(t, wfs, how)
					here := fake.stored("tmp")

					deliver := func() {
						for _, event := range events {
							if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
								t.Errorf("apply an event: %v", err)
							}
						}
					}
					delivered := make(chan struct{})
					if flushedFirst {
						go func() {
							defer close(delivered)
							time.Sleep(50 * time.Millisecond)
							deliver()
						}()
					} else {
						deliver()
						wfs.metaCache.WaitForEntryInvalidations()
						close(delivered)
					}
					for i, fh := range []*FileHandle{first, second} {
						writeChunk(fh, uint64(3+5*i))
						if code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false); code != fuse.OK {
							t.Errorf("flush of open file %d: %v", i, code)
						}
					}
					<-delivered
					for i, chunks := range [][]uint64{{1, 2, 3}, {7, 8}} {
						if movedTo[i] != "" {
							wantChunks(t, "renamed file", fake.stored(movedTo[i]), chunks...)
						}
					}
					if first.isDeleted != (movedTo[0] == "") || second.isDeleted != (movedTo[1] == "") {
						t.Errorf("the open files count as deleted: %v, %v", first.isDeleted, second.isDeleted)
					}
					if now := fake.stored("tmp"); !proto.Equal(now, here) {
						t.Errorf("a write changed what has the name now: %v, was %v", now, here)
					}
				})
			}
		}
	}
}

// The same with a file that has a hard link id, and no other name known here. A
// flush before the event asks whether the file has any name left.
func TestHardLinkNameTakenHereAfterAnotherClientTookIt(t *testing.T) {
	for _, how := range []string{"created", "renamed over"} {
		for _, movedTo := range []string{"moved", ""} {
			for _, flushedFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s here, moved to %q, flushed before the event %v", how, movedTo, flushedFirst), func(t *testing.T) {
					wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
					fake.mu.Lock()
					fake.store(smallFile("next", 43, 50))
					fake.mu.Unlock()
					linkInRoot(t, wfs, inode, "other")
					unlinkInRoot(t, wfs, "other")
					if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
						t.Fatalf("flush: %v", code)
					}
					if how == "renamed over" {
						knowNames(t, wfs, fake, "tmp", "next")
					}
					var event *filer_pb.SubscribeMetadataResponse
					if movedTo != "" {
						event = peerRename(fake, "tmp", movedTo, 99)
					} else {
						event = peerDelete(t, fake, "tmp")
					}
					newer := takeNameHere(t, wfs, how)
					if newer == fh {
						t.Fatalf("the new file has the handle of the earlier one")
					}
					if newer != nil {
						if code := appendAndFlush(t, wfs, newer, 7); code != fuse.OK {
							t.Fatalf("flush of the new file: %v", code)
						}
					}
					here := fake.stored("tmp")
					writeChunk(fh, 3)
					if flushedFirst {
						want, start := fuse.OK, time.Now()
						if movedTo != "" {
							want = fuse.EIO // no name to go by yet
						}
						code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false)
						if took := time.Since(start); code != want || code == fuse.OK && took >= lostNameWait {
							t.Errorf("flush of the open file before the event: %v after %v, want %v", code, took, want)
						}
					}
					applyPeerEvent(t, wfs, event)
					if code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false); code != fuse.OK {
						t.Errorf("flush of the open file: %v", code)
					}
					if movedTo != "" {
						wantChunks(t, "the renamed file", fake.stored(movedTo), 1, 2, 3)
					}
					if now := fake.stored("tmp"); !proto.Equal(now, here) {
						t.Errorf("the write changed what has the name now: %v, was %v", now, here)
					}
				})
			}
		}
	}
}

// Control: a file that this mount has removed or replaced itself is gone, and what
// is written to it from then on goes nowhere. So it is when the answer to the
// delete got lost and the one to the second send names no file, and with a filer
// that never says what it removed.
func TestNameTakenHereFromItsFile(t *testing.T) {
	for _, c := range []struct {
		name, how string
		prepare   func(fake *hardLinkFiler)
	}{
		{"unlinked", "unlinked", nil},
		{"renamed over", "renamed over", nil},
		{"unlinked, the answer lost", "unlinked", func(fake *hardLinkFiler) { fake.loseDeleteAnswer = true }},
		{"unlinked, a filer that does not tell", "unlinked", func(fake *hardLinkFiler) { fake.noDeleteEvents = true }},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs, fake, fh, _ := openPeerUnlinkTestFile(t)
			fake.mu.Lock()
			fake.store(smallFile("next", 43, 50))
			fake.mu.Unlock()
			if fakeTells := c.name != "unlinked, a filer that does not tell"; fakeTells {
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
					t.Fatalf("flush: %v", code)
				}
			}
			if c.prepare != nil {
				c.prepare(fake)
			}
			takeNameHere(t, wfs, c.how)
			here := fake.stored("tmp")
			start := time.Now()
			writeChunk(fh, 3)
			if code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false); code != fuse.OK || time.Since(start) >= lostNameWait {
				t.Errorf("flush of the removed file: %v after %v", code, time.Since(start))
			}
			if now := fake.stored("tmp"); !fh.isDeleted || !proto.Equal(now, here) {
				t.Errorf("deleted: %v, the name has %v, was %v", fh.isDeleted, now, here)
			}
		})
	}
}

// So is one created here that the filer does not have yet.
func TestNameTakenHereFromAFileNotStoredYet(t *testing.T) {
	for _, how := range []string{"unlinked", "renamed over"} {
		t.Run(how, func(t *testing.T) {
			wfs, fake, earlier, _ := openPeerUnlinkTestFile(t)
			fake.mu.Lock()
			fake.store(smallFile("next", 43, 50))
			fake.mu.Unlock()
			if code := appendAndFlush(t, wfs, earlier, 2); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
			unlinkInRoot(t, wfs, "tmp")
			fh, _ := createInRoot(t, wfs, "tmp")
			if fh.baseEntry.Load() != nil || fake.stored("tmp") != nil {
				t.Fatalf("the new file is on the filer already")
			}
			takeNameHere(t, wfs, how)
			here := fake.stored("tmp")
			start := time.Now()
			writeChunk(fh, 3)
			if code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false); code != fuse.OK || time.Since(start) >= lostNameWait {
				t.Errorf("flush of the removed file: %v after %v", code, time.Since(start))
			}
			if now := fake.stored("tmp"); !fh.isDeleted || !proto.Equal(now, here) {
				t.Errorf("deleted: %v, the name has %v, was %v", fh.isDeleted, now, here)
			}
		})
	}
}

// A file made here that the filer does not have yet keeps its name.
func TestReleaseDeletedNameOfAFileNotStoredYet(t *testing.T) {
	wfs, _, fh, inode := openPeerUnlinkTestFile(t)
	fh.baseEntry.Store(nil)
	wfs.releaseDeletedName("/tmp")
	if at, _ := wfs.inodeToPath.GetInode("/tmp"); at != inode || wfs.fhMap.NotedAt("/tmp") != nil {
		t.Errorf("/tmp has inode %d, want %d; noted %v", at, inode, fh.followedRename)
	}
}

// storeWithout has the handle's base stored without an inode or without a
// creation time, by which no event finds it.
func storeWithout(fh *FileHandle, inode, crtime bool) {
	if !inode && !crtime {
		return
	}
	base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	if inode {
		base.Attributes.Inode = 0
	}
	if crtime {
		base.Attributes.Crtime = 0
	}
	fh.baseEntry.Store(base)
}

// A file stored without an inode or a creation time is marked deleted, since no
// event finds it by a note.
func TestReleaseDeletedNameOfAFileStoredWithoutAnInode(t *testing.T) {
	for _, crtime := range []bool{false, true} {
		wfs, _, fh, inode := openPeerUnlinkTestFile(t)
		storeWithout(fh, !crtime, crtime)
		wfs.releaseDeletedName("/tmp")
		if at, found := wfs.inodeToPath.GetInode("/tmp"); found && at == inode {
			t.Errorf("without crtime %v: /tmp still has inode %d", crtime, inode)
		}
		if !fh.isDeleted || wfs.fhMap.NotedAt("/tmp") != nil {
			t.Errorf("without crtime %v: deleted: %v, noted: %v", crtime, fh.isDeleted, wfs.fhMap.NotedAt("/tmp"))
		}
	}
}

// What the answer to a delete tells about the file that is open here.
func TestRemovedAnother(t *testing.T) {
	removed := func(entry *filer_pb.Entry) *filer_pb.DeleteEntryResponse {
		return &filer_pb.DeleteEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{OldEntry: entry}}}
	}
	file, another, none := removed(smallFile("tmp", 42, 1)), removed(smallFile("tmp", 44, 1)), &filer_pb.DeleteEntryResponse{}
	for _, c := range []struct {
		name                                                     string
		resp                                                     *filer_pb.DeleteEntryResponse
		older, answerLost, deleted, notStored, noInode, noCrtime bool
		want                                                     bool
	}{
		{name: "the file", resp: file},
		{name: "another file", resp: another, want: true},
		{name: "none", resp: none, want: true},
		{name: "none, but the filer never tells", resp: none, older: true},
		{name: "none, after a lost answer", resp: none, answerLost: true},
		{name: "another file, after a lost answer", resp: another, answerLost: true},
		{name: "none, for a deleted file", resp: none, deleted: true},
		{name: "none, for a file not stored yet", resp: none, notStored: true},
		{name: "none, for a file stored without an inode", resp: none, noInode: true},
		{name: "none, for a file stored without a creation time", resp: none, noCrtime: true},
	} {
		wfs, _, fh, _ := openPeerUnlinkTestFile(t)
		wfs.answersTell.Store(!c.older)
		fh.isDeleted = c.deleted
		if c.notStored {
			fh.baseEntry.Store(nil)
		}
		storeWithout(fh, c.noInode, c.noCrtime)
		if got := wfs.removedAnother(fh, c.resp, c.answerLost); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	wfs, _, _, _ := openPeerUnlinkTestFile(t)
	if wfs.removedAnother(nil, another, false) {
		t.Errorf("no file is open")
	}
}

// The answer to an exclusive create tells as well whether a filer's answers carry
// events.
func TestAnswerToAnExclusiveCreateTells(t *testing.T) {
	wfs, _, _, _ := openPeerUnlinkTestFile(t)
	if wfs.answersTell.Load() {
		t.Fatal("the filer has answered nothing yet")
	}
	if code := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "mine", &fuse.CreateOut{}); code != fuse.OK {
		t.Fatalf("create: %v", code)
	}
	if !wfs.answersTell.Load() {
		t.Error("the answer carried an event")
	}
}

// The answer to a delete tells it as well.
func TestAnswerToADeleteTells(t *testing.T) {
	wfs, _, _, _ := openPeerUnlinkTestFile(t)
	if wfs.answersTell.Load() {
		t.Fatal("the filer has answered nothing yet")
	}
	unlinkInRoot(t, wfs, "tmp")
	if !wfs.answersTell.Load() {
		t.Error("the answer carried an event")
	}
}

// What the filer has at a name that a rename is about to replace tells whether
// another client took it from the file that is open here. When the filer cannot
// say, the rename goes by what is known here.
func TestLeftBeforeRename(t *testing.T) {
	for _, c := range []struct {
		name              string
		at                *filer_pb.Entry
		fail              bool
		noInode, noCrtime bool
		want              bool
	}{
		{name: "the file", at: smallFile("tmp", 42, 1)},
		{name: "another file", at: smallFile("tmp", 44, 1), want: true},
		{name: "none", want: true},
		{name: "the filer cannot say", fail: true},
		{name: "none, for a file stored without an inode", noInode: true},
		{name: "none, for a file stored without a creation time", noCrtime: true},
	} {
		wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
		storeWithout(fh, c.noInode, c.noCrtime)
		fake.mu.Lock()
		delete(fake.records, "tmp")
		if c.at != nil {
			fake.store(c.at)
		}
		if c.fail {
			fake.deleted, fake.failName, fake.failLookups = true, "tmp", 1000
		}
		fake.mu.Unlock()
		if got := wfs.leftBeforeRename(context.Background(), inode, "/tmp"); got != c.want || slices.Contains(wfs.fhMap.NotedAt("/tmp"), fh) != c.want {
			t.Errorf("%s: %v, noted %v, want %v", c.name, got, fh.followedRename, c.want)
		}
	}
}

// A noted handle goes by the name that was taken from it, whatever it was opened
// or followed as, until its event comes. One that has followed it by then stays
// where it is.
func TestNoteTakenName(t *testing.T) {
	wfs, _, fh, inode := openPeerUnlinkTestFile(t)
	fh.RememberPath("/renamed directory/tmp")
	wfs.noteTakenName(fh, "/tmp")
	wfs.inodeToPath.RemovePathOf(inode, "/tmp")
	if fh.FullPath() != "/tmp" || !slices.Equal(wfs.fhMap.NotedAt("/tmp"), []*FileHandle{fh}) || !wfs.followedOnlyTo(fh, "/tmp", 1) {
		t.Errorf("the handle is at %s, noted %v", fh.FullPath(), fh.followedRename)
	}

	wfs, _, fh, inode = openPeerUnlinkTestFile(t)
	wfs.inodeToPath.RemovePathOf(inode, "/tmp")
	wfs.inodeToPath.AddAlias(inode, "/moved")
	wfs.followRename(fh, "/moved", 7)
	followed := fh.followedRename
	wfs.noteTakenName(fh, "/tmp")
	if wfs.fhMap.NotedAt("/tmp") != nil || fh.followedRename != followed || fh.lastKnownPath() != "/moved" {
		t.Errorf("the handle at /moved is noted at /tmp: %v, saved as %s", fh.followedRename, fh.lastKnownPath())
	}
}

// A create of that name waits for this lease.
func TestNoteTakenNameGivesUpNameLease(t *testing.T) {
	wfs, _, fh, _ := openPeerUnlinkTestFile(t)
	wfs.option.SSES3CSIWrite = true
	fh.dlmLock.Store(cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0]).
		StartLongLivedLock("/tmp", "the open file", nil, time.Second))
	wfs.noteTakenName(fh, "/tmp")
	if fh.dlmLock.Load() != nil {
		t.Error("the handle kept the lease of the name it lost")
	}
}

// A closed file is noted no more.
func TestNotedAt(t *testing.T) {
	wfs, _, first, _ := openPeerUnlinkTestFile(t)
	second, _ := createInRoot(t, wfs, "second")
	wfs.fhMap.NoteLeft("/tmp", first)
	wfs.fhMap.NoteLeft("/tmp", second)
	if noted := wfs.fhMap.NotedAt("/tmp"); !slices.Equal(noted, []*FileHandle{first, second}) || wfs.fhMap.FindRenamedTo("/tmp") != nil {
		t.Fatalf("noted: %v", noted)
	}
	wfs.fhMap.SetRenamedTo("/moved", first, 1, nil)
	if noted := wfs.fhMap.NotedAt("/tmp"); !slices.Equal(noted, []*FileHandle{second}) || !wfs.fhMap.IsRenamedTo(first) || !wfs.fhMap.IsRenamedTo(second) {
		t.Fatalf("noted after the first has moved on: %v", noted)
	}
	wfs.ReleaseHandle(second.fh)
	if noted := wfs.fhMap.NotedAt("/tmp"); noted != nil || wfs.fhMap.IsRenamedTo(second) || len(wfs.fhMap.leftName) != 0 {
		t.Fatalf("noted after the second is closed: %v", noted)
	}
}

// A rename that puts another file at the name later, here or by another client,
// does not tell that the file is gone which had left the name before this mount
// took it. The filer sends a mount the events of its own changes as well.
func TestRenameToATakenNameSparesTheFileThatLeft(t *testing.T) {
	for _, here := range []bool{true, false} {
		for _, broughtHere := range []bool{false, true} {
			t.Run(fmt.Sprintf("renamed here %v, the open file came by a rename %v", here, broughtHere), func(t *testing.T) {
				wfs, fake, fh, _ := openPeerUnlinkTestFile(t)
				fake.mu.Lock()
				fake.store(smallFile("next", 43, 50))
				fake.mu.Unlock()
				knowNames(t, wfs, fake, "tmp", "next")
				apply := func(event *filer_pb.SubscribeMetadataResponse) {
					t.Helper()
					if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
						t.Fatalf("apply an event: %v", err)
					}
					wfs.metaCache.WaitForEntryInvalidations()
				}
				name := "tmp"
				if broughtHere {
					apply(peerMoveOrRemove(fake, "tmp", "log"))
					name = "log"
				}
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
					t.Fatalf("flush: %v", code)
				}
				moved := peerMoveOrRemove(fake, name, "moved")
				unlinkInRoot(t, wfs, name)
				var renamed *filer_pb.SubscribeMetadataResponse
				if here {
					next := fake.stored("next")
					in := &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}
					if code := wfs.Rename(make(chan struct{}), in, "next", name); code != fuse.OK {
						t.Fatalf("rename: %v", code)
					}
					now := fake.stored(name)
					renamed = &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: now.CommitTsNs, MutationTsNs: now.CommitTsNs,
						EventNotification: &filer_pb.EventNotification{OldEntry: next, NewEntry: now, NewParentPath: "/", Signatures: []int32{wfs.signature}}}
				} else {
					renamed = peerMoveOrRemove(fake, "next", name)
				}
				apply(renamed)
				apply(moved)

				writeChunk(fh, 3)
				if code := wfs.flushAndFollow(fh, fh.fh, 1000, 20, false); code != fuse.OK {
					t.Errorf("flush of the open file: %v", code)
				}
				wantChunks(t, "the renamed file", fake.stored("moved"), 1, 2, 3)
				wantChunks(t, "the file at the name", fake.stored(name), 50)
			})
		}
	}
}
