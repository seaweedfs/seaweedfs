//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Another mount had a file at /tmp, which is gone. Then /tmp is created here with
// O_EXCL, so that the filer has it at once and its handle is clean, or a new file
// there is opened here, or one that is open here is renamed there. The events of the
// earlier file are still on their way, from another filer than the one that stored
// the new file.

// createExclusive opens a file as open(O_WRONLY|O_CREAT|O_EXCL) does.
func createExclusive(t *testing.T, wfs *WFS, name string) *FileHandle {
	t.Helper()
	out := &fuse.CreateOut{}
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
	if code := wfs.Create(make(chan struct{}), in, name, out); code != fuse.OK {
		t.Fatalf("create: %v", code)
	}
	t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	return wfs.GetHandle(FileHandleId(out.Fh))
}

// openStored opens /tmp for writing after another mount has put a new file there.
func openStored(t *testing.T, wfs *WFS, fake *hardLinkFiler) *FileHandle {
	t.Helper()
	fake.mu.Lock()
	fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 8, FileMode: 0o600, Crtime: 2, Mtime: 2}})
	fake.mu.Unlock()
	fh, openFh, code := wfs.AcquireHandle(context.Background(), wfs.inodeToPath.Lookup("/tmp", 2, false, false, 8, true), syscall.O_WRONLY, 0, 0)
	if code != fuse.OK {
		t.Fatalf("open: %v", code)
	}
	fh.RememberPath("/tmp")
	t.Cleanup(func() { wfs.ReleaseHandle(openFh) })
	return fh
}

// newNameGoneOnTheFiler returns a mount whose filer has no file at /tmp any more.
func newNameGoneOnTheFiler(t *testing.T) (*WFS, *hardLinkFiler) {
	t.Helper()
	wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
	wfs.ReleaseHandle(fh.fh)
	wfs.Forget(inode, 1)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	delete(fake.records, "tmp")
	fake.stamp++
	return wfs, fake
}

func TestEventsOfAnEarlierFileSpareTheOneOpenedSince(t *testing.T) {
	entry := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Chunks: []*filer_pb.FileChunk{linkHandleChunk(3, 0)},
			Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1}}
	}
	for what, change := range map[string]*filer_pb.EventNotification{
		"created":                        {NewEntry: entry("tmp", 7)},
		"changed":                        {OldEntry: entry("tmp", 7), NewEntry: entry("tmp", 7)},
		"renamed to the name":            {OldEntry: entry("other", 7), NewEntry: entry("tmp", 7)},
		"renamed to the name, open here": {OldEntry: entry("other", 7), NewEntry: entry("tmp", 7)},
		"without a number, created":      {NewEntry: entry("tmp", 0)},
		"without a number, removed":      {OldEntry: entry("tmp", 0)},
		"without a number, renamed":      {OldEntry: entry("tmp", 0), NewEntry: entry("other", 0)},
		"without a number, to the name":  {OldEntry: entry("other", 0), NewEntry: entry("tmp", 0)},
	} {
		for _, c := range []struct {
			since   string
			written bool
			cached  bool
			// The filers set no commit stamps, and the handle's position is of
			// another one than the event's.
			unordered bool
		}{{"created", false, false, false}, {"created", true, false, false}, {"created", false, true, false}, {"opened", false, false, false}, {"opened", true, false, false}, {"renamed", false, false, false}, {"renamed", true, false, false},
			{"created", false, false, true}, {"created", true, false, true}, {"opened", false, false, true}, {"opened", true, false, true}, {"renamed", false, false, true}, {"renamed", true, false, true}} {
			if c.unordered && strings.HasPrefix(what, "without a number") {
				continue // nothing tells it from the open file
			}
			t.Run(fmt.Sprintf("%s, the new file %s here, written before it %v, directory cached %v, unordered %v", what, c.since, c.written, c.cached, c.unordered), func(t *testing.T) {
				wfs, fake := newNameGoneOnTheFiler(t)
				fake.noStamps = c.unordered
				change := proto.Clone(change).(*filer_pb.EventNotification)
				change.Signatures = []int32{77}
				if change.NewEntry != nil {
					change.NewParentPath = "/"
				}
				if c.cached {
					wfs.inodeToPath.MarkChildrenCached("/")
				}
				if change.OldEntry.GetName() == "other" {
					inode := wfs.inodeToPath.Lookup("/other", 1, false, false, 7, true)
					if strings.HasSuffix(what, "open here") {
						wfs.fhMap.AcquireFileHandle(wfs, inode, entry("other", 7), 0, 0)
					}
				}
				removed := fake.stamp
				var fh *FileHandle
				switch c.since {
				case "created":
					fh = createExclusive(t, wfs, "tmp")
				case "opened":
					fh = openStored(t, wfs, fake)
				case "renamed":
					fh = createExclusive(t, wfs, "made")
					fake.mu.Lock()
					fake.stamp += 2 // the earlier file was changed and removed after that
					removed = fake.stamp
					fake.mu.Unlock()
					if code := wfs.Rename(make(chan struct{}), &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}, "made", "tmp"); code != fuse.OK {
						t.Fatalf("rename: %v", code)
					}
				}
				write := func() {
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks, e.Attributes.FileSize = append(e.Chunks, linkHandleChunk(9, 0)), 100
					})
					fh.dirtyMetadata.Store(true)
				}
				if c.written {
					write()
				}

				// The filers' merged log was past the event's place already.
				event := &filer_pb.SubscribeMetadataResponse{Directory: "/", MutationTsNs: removed - 1, TsNs: fake.stamp + 1, EventNotification: change}
				if c.unordered {
					event.MutationTsNs = 0
					fh.entryVersionSignature.Store(5)
				}
				applyPeerEvent(t, wfs, event)

				if fh.isDeleted || fh.takenName.Load() == util.FullPath("/tmp") {
					t.Errorf("the new file's handle was marked deleted (%v) or off its name (%v)", fh.isDeleted, fh.takenName.Load())
				}
				if inode, _ := wfs.inodeToPath.GetInode("/tmp"); inode != fh.inode || fh.FullPath() != "/tmp" {
					t.Errorf("/tmp leads to inode %d and the handle of %d publishes at %q", inode, fh.inode, fh.FullPath())
				}
				if !c.written {
					write()
				}
				if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
					t.Fatalf("flush: %v", code)
				}
				if keys := chunkFileKeys(fake.stored("tmp")); fmt.Sprint(keys) != "[9]" {
					t.Errorf("the filer has chunks %v at /tmp, want what was written to the new file, [9]", keys)
				}
			})
		}
	}
}

// A filer from before there was a commit stamp in its events has it in the
// position alone.
func TestEventWithoutACommitStampGoesByItsPosition(t *testing.T) {
	wfs, fake := newNameGoneOnTheFiler(t)
	before := fake.stamp - 1
	fh := createExclusive(t, wfs, "tmp")
	applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: before, EventNotification: &filer_pb.EventNotification{
		NewEntry: &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 7, Crtime: 1}}, NewParentPath: "/", Signatures: []int32{77}}})
	if fh.isDeleted {
		t.Error("the new file's handle was marked deleted")
	}
}

// Control: what happened to the name since the file was stored takes it from the
// handle. So does the removal of the very file when the clock of the filer that
// removed it is far behind, and of a file without a number, which it may be. Where
// nothing orders the two, a change that names the file as the one that left does.
func TestLaterEventsTakeTheNameFromAnOpenFile(t *testing.T) {
	for _, c := range []struct {
		name         string
		held, number uint64 // of the open file, and of the one the event is about
		put          bool   // the event puts that file there, else it removes it
		over         uint64 // the file that one was written over, as the event has it
		behind       bool
		unordered    bool
	}{
		{name: "another file there", held: 8, number: 7, put: true},
		{name: "removed", held: 8, number: 8},
		{name: "removed by a filer behind", held: 8, number: 8, behind: true},
		{name: "removed by a filer behind, without a number here", number: 8, behind: true},
		{name: "another file written over it, unordered", held: 8, number: 7, put: true, over: 8, unordered: true},
		{name: "removed, unordered", held: 8, number: 8, unordered: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs, fake := newNameGoneOnTheFiler(t)
			fake.noStamps = c.unordered
			fh := openStored(t, wfs, fake)
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.Inode = c.held })
			at := fake.stamp + 1
			if c.behind {
				at = fake.stamp - 1
			}
			entry := &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: c.number, FileMode: 0o600, Crtime: 2}}
			change := &filer_pb.EventNotification{OldEntry: entry, Signatures: []int32{77}}
			if c.put {
				change = &filer_pb.EventNotification{NewEntry: entry, NewParentPath: "/", Signatures: []int32{77}}
			}
			if c.over != 0 {
				change.OldEntry = &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: c.over, FileMode: 0o600, Crtime: 2}}
			}
			// The handle's position is of another filer than the event's.
			fh.entryVersionSignature.Store(5)
			event := &filer_pb.SubscribeMetadataResponse{Directory: "/", MutationTsNs: at, TsNs: at, EventNotification: change}
			if c.unordered {
				event.MutationTsNs = 0
			}
			applyPeerEvent(t, wfs, event)
			if _, found := wfs.inodeToPath.GetInode("/tmp"); found || !fh.isDeleted {
				t.Errorf("the name still leads to an inode (%v), the handle is marked deleted: %v", found, fh.isDeleted)
			}
		})
	}
}

// The event of a flush comes after the answer to a later one, which another filer
// gave. The handle keeps the later version, and what is written next goes after it.
func TestLateEventOfAnEarlierVersion(t *testing.T) {
	for _, c := range []struct {
		name     string
		noStamps bool
		signedBy int32 // 1 is this mount
		written  bool  // before the event comes
		setBack  bool  // the time of the last write, by the later change
	}{
		{name: "of this mount", signedBy: 1},
		{name: "of this mount, written since", signedBy: 1, written: true},
		{name: "of another mount", signedBy: 99},
		{name: "of another mount, written since", signedBy: 99, written: true},
		{name: "of this mount, without commit stamps", signedBy: 1, noStamps: true},
		{name: "of this mount, without commit stamps, written since", signedBy: 1, noStamps: true, written: true},
		{name: "of this mount, without commit stamps, mtime set back since", signedBy: 1, noStamps: true, setBack: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs, fake, fh, _ := openPeerUnlinkTestFile(t)
			fake.noStamps = c.noStamps
			appendAt := func(key uint64) {
				fh.UpdateEntry(func(e *filer_pb.Entry) {
					e.Attributes.Mtime, e.Attributes.Ctime = int64(key), int64(key)
					if c.setBack && key == 3 {
						e.Attributes.Mtime = 1
					}
				})
				if code := appendAndFlush(t, wfs, fh, key); code != fuse.OK {
					t.Fatalf("flush of chunk %d: %v", key, code)
				}
			}
			appendAt(2)
			earlier := fake.stored("tmp")
			appendAt(3)
			fh.entryVersionSignature.Store(7)
			if c.written {
				fh.UpdateEntry(func(e *filer_pb.Entry) {
					e.Chunks, e.Attributes.FileSize = append(e.Chunks, linkHandleChunk(4, 300)), 400
					e.Attributes.Mtime, e.Attributes.Ctime = 4, 4
				})
				fh.dirtyMetadata.Store(true)
			}

			applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", MutationTsNs: earlier.CommitTsNs, TsNs: fake.stamp + 1, EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 42, Crtime: 1}}, NewEntry: earlier, NewParentPath: "/", Signatures: []int32{c.signedBy, 5}}})

			if !c.written {
				wantChunks(t, "the handle", fh.GetEntry().GetEntry(), 1, 2, 3)
				appendAt(4)
			} else if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
				t.Fatalf("flush after the event: %v", code)
			}
			wantChunks(t, "the filer", fake.stored("tmp"), 1, 2, 3, 4)
		})
	}
}

// Control: a version that a filer committed later does reach the handle, also from
// a filer with a clock of its own, and from one without commit stamps. For what
// this mount changed itself (a truncate by name, say) the time of the change counts
// where the logs do not order the two.
func TestEventOfALaterVersionReachesTheHandle(t *testing.T) {
	for _, c := range []struct {
		name     string
		noStamps bool
		signedBy int32 // 1 is this mount
		ordered  bool  // the event is of the filer that answered the handle's flush
		mtime    int64 // of the later version; the handle's has 9
		ctime    int64 // the same
	}{
		{name: "of another mount whose clock is behind", signedBy: 99, mtime: 3, ctime: 3},
		{name: "of another mount, without commit stamps", signedBy: 99, noStamps: true, mtime: 3, ctime: 3},
		{name: "of this mount, without commit stamps", signedBy: 1, noStamps: true, mtime: 10, ctime: 10},
		{name: "of this mount, without commit stamps, mtime set back", signedBy: 1, noStamps: true, mtime: 3, ctime: 10},
		{name: "of this mount, without commit stamps, in the same log", signedBy: 1, noStamps: true, ordered: true, mtime: 3, ctime: 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs, fake, fh, _ := openPeerUnlinkTestFile(t)
			fake.noStamps = c.noStamps
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.Mtime, e.Attributes.Ctime = 9, 9 })
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
			at := int64(1)
			fh.entryVersionSignature.Store(7)
			if c.ordered {
				at = fh.entryVersionTsNs.Load() + 1
				fh.entryVersionSignature.Store(5)
			}
			later := fake.stored("tmp")
			later.Chunks, later.Attributes.FileSize = append(later.Chunks, linkHandleChunk(3, 200)), 300
			later.Attributes.Mtime, later.Attributes.Ctime = c.mtime, c.ctime
			fake.mu.Lock()
			stored := fake.store(later)
			fake.mu.Unlock()
			applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", MutationTsNs: stored.CommitTsNs, TsNs: at, EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 42, Crtime: 1}}, NewEntry: stored, NewParentPath: "/", Signatures: []int32{c.signedBy, 5}}})
			wantChunks(t, "the handle", fh.GetEntry().GetEntry(), 1, 2, 3)
		})
	}
}

// A file can get its handle just after the event of a rename to its name has looked
// for one. It is not marked deleted either if it was stored after that rename.
func TestLateRenameDoesNotMarkAFileOpenedMeanwhile(t *testing.T) {
	for _, stored := range []int64{1499, 1501} {
		wfs := newInvalidateTestWFS(t)
		fh, inode := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), nil)
		fh.baseEntry.Store(&filer_pb.Entry{Name: "file", CommitTsNs: stored, Attributes: &filer_pb.FuseAttributes{Inode: inode}})
		wfs.markHandleReplaced(inode, meta_cache.EntryInvalidation{Path: "/dir/other", RenamedTo: "/dir/file", TsNs: 1500, MutationTsNs: 1500, Inode: 77, Signatures: []int32{5}})
		if want := stored < 1500; fh.isDeleted != want {
			t.Errorf("stored at %d, renamed over at 1500: marked deleted %v, want %v", stored, fh.isDeleted, want)
		}
	}
}

func TestStoredAfter(t *testing.T) {
	for _, c := range []struct {
		name            string
		stored, changed int64
		link            string
		want            bool
	}{
		{name: "stored since", stored: 1501, changed: 1500, want: true},
		{name: "stored with the change", stored: 1500, changed: 1500},
		{name: "stored before", stored: 1499, changed: 1500},
		{name: "a hard link, maybe by another name", stored: 1501, changed: 1500, link: "id"},
		{name: "a file without a stamp", changed: 1500},
		{name: "a change without a stamp", stored: 1501},
	} {
		wfs := newInvalidateTestWFS(t)
		fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), nil)
		fh.baseEntry.Store(&filer_pb.Entry{Name: "file", CommitTsNs: c.stored, HardLinkId: []byte(c.link), Attributes: &filer_pb.FuseAttributes{}})
		if got := fh.storedAfter(meta_cache.EntryInvalidation{MutationTsNs: c.changed}); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// A rename leaves alone what another file has open at the old name by now.
func TestRenameStampsTheRenamedFileAlone(t *testing.T) {
	for _, renamed := range []uint64{0, 1} { // 1: the source had the inode after the open file's
		wfs := newInvalidateTestWFS(t)
		fh, inode := openUnpublishedCreate(t, wfs, util.FullPath("/dir/old"), nil)
		if renamed != 0 {
			renamed += inode
		}
		wfs.moveRenamedLocally("/dir/old", "/dir/new", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "new", CommitTsNs: 1500}}, renamed, "/dir/new", nil, 1500)
		want := map[bool]int64{true: 1500}[renamed == 0]
		if got := fh.renamedTsNs.Load(); got != want {
			t.Errorf("the file at the old name has inode %d, the renamed one %d: stamp %d, want %d", inode, renamed, got, want)
		}
	}
}
