//go:build linux

package mount

import (
	"context"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Programs on several machines save through one temporary name: each writes tmp
// and renames it.

// lookup asks for tmp as the kernel does and returns the size it is told.
func (r *lostNameRun) lookup(want fuse.Status) uint64 {
	r.Helper()
	header, out := r.header(1), &fuse.EntryOut{}
	header.NodeId = 1
	if code := r.wfs.Lookup(make(chan struct{}), &header, "tmp", out); code != want {
		r.Fatalf("lookup of tmp: %v, want %v", code, want)
	}
	return out.Attr.Size
}

// lookups counts what the filer has been asked for.
func (r *lostNameRun) lookups() int {
	r.fake.mu.Lock()
	defer r.fake.mu.Unlock()
	return r.fake.lookups
}

// renameHere renames a file on this mount.
func (r *lostNameRun) renameHere(from, to string, want fuse.Status) {
	r.Helper()
	header := r.header(1)
	header.NodeId = 1
	if code := r.wfs.Rename(make(chan struct{}), &fuse.RenameIn{InHeader: header, Newdir: 1}, from, to); code != want {
		r.Fatalf("rename of %s: %v, want %v", from, code, want)
	}
}

// createAndClose makes an empty file here.
func (r *lostNameRun) createAndClose(name string) {
	r.Helper()
	header, out := r.header(2), &fuse.CreateOut{}
	header.NodeId = 1
	if code := r.wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: header, Flags: uint32(os.O_WRONLY | os.O_CREATE), Mode: 0o644}, name, out); code != fuse.OK {
		r.Fatalf("create of %s: %v", name, code)
	}
	header.NodeId = out.NodeId
	if code := r.wfs.Flush(nil, &fuse.FlushIn{InHeader: header, Fh: out.Fh}); code != fuse.OK {
		r.Fatalf("close of %s: %v", name, code)
	}
	r.wfs.ReleaseHandle(FileHandleId(out.Fh))
}

// The event of the next file at the name is here, the one of its rename is not:
// the cache has a file that has gone. A name that another client has just renamed a
// file away from is looked up on the filer, so the kernel does not open what it cannot
// write to.
func TestLookupOfANameThatChangesAgain(t *testing.T) {
	for _, known := range []bool{true, false} {
		t.Run(map[bool]string{true: "known", false: "unknown"}[known], func(t *testing.T) { testLookupOfANameThatChangesAgain(t, known) })
	}
}

func testLookupOfANameThatChangesAgain(t *testing.T, known bool) {
	r := newLostNameRun(t)
	if !known { // nothing here has had the name when it changes first
		r.wfs.inodeToPath.RemovePathOf(r.inode, "/tmp")
	}
	r.rename("tmp", "first", 77)
	deliverPeerDelete(t, r.wfs, r.replaceOnFiler())
	if size := r.lookup(fuse.OK); size != 100 {
		t.Fatalf("the next file has %d bytes, want 100", size)
	}
	r.renameOnFiler("tmp", "second", 77)
	r.lookup(fuse.ENOENT)
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 44, FileSize: 300, Crtime: 3}, Chunks: []*filer_pb.FileChunk{linkHandleChunk(9, 0)}})
	r.fake.mu.Unlock()
	if size := r.lookup(fuse.OK); size != 300 {
		t.Fatalf("the file there now has %d bytes, want 300", size)
	}
}

// This mount knows what its own renames leave at a name: the cache answers for it, also
// after many others, when it no longer knows the event for one that it has applied.
func TestLookupOfANameThatWasRenamedHere(t *testing.T) {
	r := newLostNameRun(t)
	r.renameHere("tmp", "final", fuse.OK)
	moved := r.fake.stored("final")
	r.createAndClose("tmp")
	r.wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/final", TsNs: moved.CommitTsNs, Inode: r.inode, Crtime: moved.Attributes.Crtime, Signatures: []int32{r.wfs.signature}})
	asked := r.lookups()
	r.lookup(fuse.OK)
	if r.lookups() != asked {
		t.Error("the filer was asked")
	}
}

// The file that has left the name is still written to here. A new one at the name
// is another file, and what is written to the first follows it.
func TestCreateAtANameWhoseFileIsWrittenElsewhere(t *testing.T) {
	r := newLostNameRun(t)
	_, flush := r.openForAWhile("fsync")
	r.wfs.inodeToPath.NoteChanged("/tmp")
	away := r.renameOnFiler("tmp", "final", 77)
	r.lookup(fuse.ENOENT)
	r.create(2, 1, "tmp", fuse.OK)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, away) })
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync of the first file: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)
}

// The file leaves the name just before a program here opens it to write it anew. The
// program gets a new file, or the one that is there by now, as on a local disk. An open
// that came too late is none: what another program here has written to the first file
// goes where that went.
func TestCreateOverAFileThatHasLeftTheName(t *testing.T) {
	for _, next := range []bool{false, true} {
		r := newLostNameRun(t)
		_, flush := r.openForAWhile("fsync")
		events := []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("tmp", "final", 77)}
		if next {
			events = append(events, r.replaceOnFiler())
		}
		overwrite := func(want fuse.Status) {
			header, out := r.header(2), &fuse.CreateOut{}
			header.NodeId = 1
			in := &fuse.CreateIn{InHeader: header, Flags: uint32(os.O_WRONLY | os.O_CREATE | os.O_TRUNC), Mode: 0o644}
			if code := r.wfs.Create(make(chan struct{}), in, "tmp", out); code != want {
				t.Fatalf("create, another file at the name %v: %v, want %v", next, code, want)
			}
			if want == fuse.OK {
				r.wfs.ReleaseHandle(FileHandleId(out.Fh))
			}
		}
		overwrite(staleHandle)
		if next {
			asked := r.lookups()
			r.lookup(fuse.OK)
			if r.lookups() == asked {
				t.Fatal("the cache answered, which still has the first file")
			}
		} else {
			r.lookup(fuse.ENOENT)
			overwrite(fuse.OK)
		}
		told := make(chan struct{})
		time.AfterFunc(20*time.Millisecond, func() {
			defer close(told)
			for _, event := range events {
				deliverPeerDelete(t, r.wfs, event)
			}
		})
		code := flush()
		<-told
		if code != fuse.OK {
			t.Fatalf("fsync, another file at the name %v: %v", next, code)
		}
		wantStored(t, r.fake, "final", 2, 0)
	}
}

// A second program opens the file for writing just before another client renames
// it. The first one's writes go where the file goes all the same.
func TestFlushFollowsARenameAfterASecondOpen(t *testing.T) {
	for _, call := range []string{"open", "create"} {
		t.Run(call, func(t *testing.T) {
			r := newLostNameRun(t)
			fh, flush := r.openForAWhile("fsync")
			fh.openedToWrite.Store(time.Now().UnixNano())
			r.wfs.inodeToPath.NoteChanged("/tmp")
			if call == "open" {
				r.open(2, os.O_WRONLY, fuse.OK)
			} else {
				r.create(2, 1, "tmp", fuse.OK)
			}
			away := r.renameOnFiler("tmp", "final", 77)
			time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, away) })
			if code := flush(); code != fuse.OK {
				t.Fatalf("fsync: %v", code)
			}
			wantStored(t, r.fake, "final", 2, 0)
		})
	}
}

// The file has left the name, and the event is still to come: the open starts over.
func TestOpenOfANameWhoseFileWasRenamed(t *testing.T) {
	r := newLostNameRun(t)
	r.openForAWhile("fsync")
	r.wfs.inodeToPath.NoteChanged("/tmp")
	away := r.renameOnFiler("tmp", "final", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, away) })
	r.open(2, os.O_WRONLY, staleHandle)
}

// applyBehind applies the events to the cache, and only then the first of them to the
// open file.
func (r *lostNameRun) applyBehind(fh *FileHandle, events ...*filer_pb.SubscribeMetadataResponse) {
	r.Helper()
	lock := r.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
	for _, event := range events {
		if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			r.Fatal(err)
		}
	}
	r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	r.wfs.metaCache.WaitForEntryInvalidations()
}

// Another client's file replaces the one written to here. The filer tells of that
// with two events. The cache can have both before the handle hears of the first,
// which says that its file is gone: no name is left to store the writes at. Those of
// a program that opened the name around that time may have been meant for the next one.
// Either way the next open is of that one.
func TestFlushOfAReplacedFile(t *testing.T) {
	for name, tc := range map[string]struct {
		opened  time.Duration // before now, 0 for an open that the filer has confirmed
		changed time.Duration // when the other client replaced the file, before now
		unnamed bool          // the event has no number of the file
		want    fuse.Status
	}{
		"stored since the open":   {want: fuse.OK},
		"opened just now":         {opened: time.Millisecond, want: fuse.EIO},
		"opened long before":      {opened: 2 * lostNameWait, want: fuse.OK},
		"opened after, told late": {opened: 2 * lostNameWait, changed: 3 * lostNameWait, want: fuse.EIO},
		"by an unknown number":    {unnamed: true, want: fuse.EIO},
	} {
		t.Run(name, func(t *testing.T) {
			r := newLostNameRun(t)
			r.fake.mu.Lock()
			r.fake.stamp = time.Now().Add(-tc.changed).UnixNano()
			r.fake.mu.Unlock()
			fh, flush := r.openForAWhile("close")
			fh.openedToWrite.Store(0)
			if tc.opened > 0 {
				fh.openedToWrite.Store(time.Now().Add(-tc.opened).UnixNano())
			}
			removed := peerDelete(t, r.fake, "tmp")
			if tc.unnamed {
				removed.EventNotification.OldEntry.Attributes.Inode = 0
			}
			r.applyBehind(fh, removed, r.replaceOnFiler())
			if !tc.unnamed {
				if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found && inode == r.inode {
					t.Error("the next open is of the file that is gone")
				}
			}
			if code := flush(); code != tc.want {
				t.Fatalf("close: %v, want %v", code, tc.want)
			}
			wantStored(t, r.fake, "tmp", 1, 0)
		})
	}
}

// The filer cannot say whether the file is there yet, and the event that it was replaced
// comes while it is asked, or right after. In the first case the open starts over, and
// what others have written ends with the file. In the second, what the program writes may
// have been meant for the next file: its close says that it is not stored.
func TestFlushOfAFileReplacedDuringTheOpen(t *testing.T) {
	for _, during := range []bool{true, false} {
		t.Run(map[bool]string{true: "during", false: "after"}[during], func(t *testing.T) {
			r := newLostNameRun(t)
			fh, flush := r.openForAWhile("close")
			fh.openedToWrite.Store(0)
			r.wfs.inodeToPath.NoteChanged("/tmp")
			removed := peerDelete(t, r.fake, "tmp")
			events := []*filer_pb.SubscribeMetadataResponse{removed, r.replaceOnFiler()}
			r.fake.mu.Lock()
			r.fake.deleted, r.fake.failName, r.fake.failLookups = true, "tmp", 1000
			r.fake.mu.Unlock()
			var once sync.Once
			if during {
				r.fake.onLookup(func(context.Context, string) { once.Do(func() { r.applyBehind(fh, events...) }) })
			}
			// The event took the name before the open was answered, which starts over.
			r.open(2, os.O_WRONLY, map[bool]fuse.Status{true: fuse.Status(syscall.ESTALE), false: fuse.OK}[during])
			r.fake.onLookup(nil)
			once.Do(func() { r.applyBehind(fh, events...) })
			r.fake.mu.Lock()
			r.fake.failLookups = 0
			r.fake.mu.Unlock()
			if code, want := flush(), map[bool]fuse.Status{true: fuse.OK, false: fuse.EIO}[during]; code != want {
				t.Fatalf("close: %v, want %v", code, want)
			}
			wantStored(t, r.fake, "tmp", 1, 0)
		})
	}
}

// An event of the file itself, behind the cache in the same way: the file is there
// yet, under the name that the next event has.
func TestFlushOfAFileThatAnotherOneFollows(t *testing.T) {
	r := newLostNameRun(t)
	fh, flush := r.openForAWhile("fsync")
	fh.openedToWrite.Store(0)
	r.fake.mu.Lock()
	was := r.fake.resolve("tmp")
	now := proto.Clone(was).(*filer_pb.Entry)
	now.Attributes.FileMode ^= 0o011
	changed := &filer_pb.SubscribeMetadataResponse{Directory: "/", EventNotification: &filer_pb.EventNotification{OldEntry: was, NewEntry: r.fake.store(now), NewParentPath: "/", Signatures: []int32{77}}}
	changed.TsNs = r.fake.stamp
	r.fake.mu.Unlock()
	r.applyBehind(fh, changed, r.renameOnFiler("tmp", "final", 77), r.replaceOnFiler())
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)
}

// The event that the file was replaced has been here, and the writes to it still keep
// the name: a filer that tells of the rename alone. Nothing more is to come, so another
// open does not wait for it.
func TestOpenOfANameWhoseFileWasReplaced(t *testing.T) {
	r := newLostNameRun(t)
	_, flush := r.openForAWhile("close")
	deliverPeerDelete(t, r.wfs, r.replaceOnFiler())
	r.wfs.inodeToPath.NoteChanged("/tmp")
	r.open(2, os.O_WRONLY, staleHandle) // the thread is told once
	start := time.Now()
	r.open(2, os.O_WRONLY, fuse.OK)
	if took := time.Since(start); took > lostNameWait/2 {
		t.Errorf("the open took %v", took)
	}
	if code := flush(); code != fuse.EIO {
		t.Errorf("close: %v, want EIO", code)
	}
}

// Another client has renamed the file that is to be renamed here, and this mount
// has not heard of it: there is no such file, as on a local disk. The writes that a
// rename stores first go where the file went.
func TestRenameOfAFileThatHasLeftTheName(t *testing.T) {
	r := newLostNameRun(t)
	r.renameOnFiler("tmp", "final", 77)
	r.renameHere("tmp", "mine", fuse.ENOENT)
	r.lookup(fuse.ENOENT)

	for _, next := range []bool{false, true} {
		r := newLostNameRun(t)
		_, flush := r.openForAWhile("fsync")
		events := []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("tmp", "final", 77)}
		if next {
			events = append(events, r.replaceOnFiler())
		}
		r.renameHere("tmp", "mine", fuse.ENOENT)
		if r.fake.stored("mine") != nil {
			t.Fatal("the rename moved another client's file")
		}
		if !next {
			r.lookup(fuse.ENOENT)
		}
		for _, event := range events {
			deliverPeerDelete(t, r.wfs, event)
		}
		if code := flush(); code != fuse.OK {
			t.Fatalf("fsync, another file at the name %v: %v", next, code)
		}
		wantStored(t, r.fake, "final", 2, 0)
	}
}

// The filer does not say that the file has left the name: the rename does not either.
func TestRenameOfAFileThatCannotBeStored(t *testing.T) {
	r := newLostNameRun(t)
	r.openForAWhile("fsync")
	r.renameOnFiler("tmp", "final", 77)
	r.fake.mu.Lock()
	r.fake.deleted, r.fake.failName, r.fake.failLookups = true, "tmp", 1000
	r.fake.mu.Unlock()
	r.renameHere("tmp", "mine", fuse.EIO)
}

// Another client renames the file to final, and a program here puts the next one there
// before the event has come, one it has made at the same name or at another. The event
// does not bring the first file back to final: a read there would find its content. Its
// close waits for the event that tells what became of it.
func TestFlushOfAFileThatIsReplacedHere(t *testing.T) {
	for _, from := range []string{"tmp", "new"} {
		t.Run(from, func(t *testing.T) {
			r := newLostNameRun(t)
			_, flush := r.openForAWhile("close")
			away := r.renameOnFiler("tmp", "final", 77)
			if from == "new" {
				r.putNew()
			} else {
				r.wfs.inodeToPath.NoteChanged("/tmp")
				r.lookup(fuse.ENOENT)
				r.createAndClose("tmp")
			}
			first := r.fake.stored("final")
			r.renameHere(from, "final", fuse.OK)
			next, chunks := r.fake.stored("final"), len(r.fake.stored("final").Chunks)
			deliverPeerDelete(t, r.wfs, away)
			if inode, _ := r.wfs.inodeToPath.GetInode("/final"); inode != next.Attributes.Inode {
				t.Errorf("final is inode %d, want %d", inode, next.Attributes.Inode)
			}
			replaced := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: next.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: first, Signatures: []int32{r.wfs.signature}}}
			told := make(chan struct{})
			time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, replaced); close(told) })
			code := flush()
			<-told
			if code != fuse.OK {
				t.Fatalf("close: %v", code)
			}
			wantStored(t, r.fake, "final", chunks, 0)
		})
	}
}

// The event of a rename finds a file at the new name that is not open here. It stays
// there if the cache has it since after the rename, and it is not the renamed file.
func TestLaterFileAtTheNewName(t *testing.T) {
	for name, tc := range map[string]struct {
		here, renamed uint64 // inodes; the cache has 42 at the name
		at            int64  // the time of the rename
		want          bool
	}{
		"made since":                     {here: 42, renamed: 43, at: 1, want: true},
		"there before":                   {here: 42, renamed: 43, at: 1 << 62},
		"not the one the cache has":      {here: 44, renamed: 43, at: 1},
		"the renamed one, written since": {here: 42, renamed: 42, at: 1},
		"a rename without a number":      {here: 42, at: 1},
	} {
		r := newLostNameRun(t)
		if tc.here != r.inode {
			r.wfs.inodeToPath.RemovePathOf(r.inode, "/tmp")
			r.wfs.inodeToPath.Lookup("/tmp", 2, false, false, tc.here, true)
		}
		rename := meta_cache.EntryInvalidation{Path: "/new", RenamedTo: "/tmp", Inode: tc.renamed, TsNs: tc.at}
		if later := r.wfs.holdsLaterFileAt("/tmp", rename); later != tc.want {
			t.Errorf("%s: a later file %v, want %v", name, later, tc.want)
		}
	}
}

// The inode of the file here is not the number it is stored with, as another file had
// that one. The event of an earlier rename leaves it at the name all the same.
func TestLaterFileWithAnInodeOfItsOwn(t *testing.T) {
	r := newLostNameRun(t)
	r.wfs.inodeToPath.Lookup("/other", 2, false, false, 43, true)
	_, flush := r.openForAWhile("fsync")
	away := r.renameOnFiler("tmp", "final", 77)
	r.putNew()
	here, _ := r.wfs.inodeToPath.GetInode("/new")
	if here == 43 {
		t.Fatal("the file has the number it is stored with")
	}
	r.renameHere("new", "final", fuse.OK)
	deliverPeerDelete(t, r.wfs, away)
	if inode, _ := r.wfs.inodeToPath.GetInode("/final"); inode != here {
		t.Errorf("final is inode %d, want %d", inode, here)
	}
	r.fake.mu.Lock()
	delete(r.fake.records, "final")
	r.fake.mu.Unlock()
	deliverPeerDelete(t, r.wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp, EventNotification: &filer_pb.EventNotification{OldEntry: away.EventNotification.NewEntry, Signatures: []int32{r.wfs.signature}}})
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync of the file that was replaced: %v", code)
	}
}

// A file open here gives its name up to the next file also when no note can lead the
// event to it: one stored without a creation time, or with hard links.
func TestCreateFindsTheFileAfterOneWithoutANote(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*filer_pb.Entry)
		flush  fuse.Status
	}{
		"no creation time": {func(e *filer_pb.Entry) { e.Attributes.Crtime = 0 }, fuse.EIO},
		"hard link":        {func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte("link"), 2 }, fuse.OK},
	} {
		t.Run(name, func(t *testing.T) {
			r := newLostNameRun(t)
			r.fake.mu.Lock()
			stored := r.fake.resolve("tmp")
			c.change(stored)
			r.fake.store(stored)
			r.fake.mu.Unlock()
			r.cache("tmp")
			_, flush := r.openForAWhile("fsync")
			r.wfs.inodeToPath.NoteChanged("/tmp")
			events := []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("tmp", "final", 77)}
			r.lookup(fuse.ENOENT)
			next := r.replaceOnFiler()
			r.fake.mu.Lock()
			r.fake.records["tmp"].Attributes.FileMode = 0o666
			next.EventNotification.NewEntry = r.fake.resolve("tmp")
			r.fake.mu.Unlock()
			events = append(events, next)
			header, out := r.header(2), &fuse.CreateOut{}
			header.NodeId = 1
			if code := r.wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: header, Flags: uint32(os.O_WRONLY | os.O_CREATE), Mode: 0o644}, "tmp", out); code != fuse.OK {
				t.Fatalf("create: %v", code)
			}
			fh := r.wfs.GetHandle(FileHandleId(out.Fh))
			defer r.wfs.ReleaseHandle(fh.fh)
			if number, _, _ := fh.fileIdentity(); number != 43 || out.NodeId == r.inode {
				t.Fatalf("the program has the file %d as inode %d", number, out.NodeId)
			}
			for _, event := range events {
				deliverPeerDelete(t, r.wfs, event)
			}
			if code := flush(); code != c.flush {
				t.Errorf("fsync of the first file: %v, want %v", code, c.flush)
			}
			wantStored(t, r.fake, "tmp", 1, 0)
			if inode, _ := r.wfs.inodeToPath.GetInode("/tmp"); inode != out.NodeId || r.wfs.handleDeleted(fh) {
				t.Errorf("tmp is inode %d, want %d; deleted: %v", inode, out.NodeId, r.wfs.handleDeleted(fh))
			}
		})
	}
}

// The filer cannot say whether a file still has its name, and the event that takes it
// comes meanwhile: the open is not of the file that has gone, whose writes are dropped.
func TestOpenOfAFileThatGoesMeanwhile(t *testing.T) {
	for name, replaced := range map[string]bool{"replaced": true, "removed": false} {
		t.Run(name, func(t *testing.T) {
			r := newLostNameRun(t)
			fh := r.wfs.GetHandle(r.open(1, os.O_RDONLY, fuse.OK))
			r.wfs.inodeToPath.NoteChanged("/tmp")
			events := []*filer_pb.SubscribeMetadataResponse{peerDelete(t, r.fake, "tmp")}
			if replaced {
				events = append(events, r.replaceOnFiler())
			}
			r.fake.mu.Lock()
			r.fake.failName, r.fake.failLookups = "tmp", 1000
			r.fake.mu.Unlock()
			var once sync.Once
			r.fake.onLookup(func(context.Context, string) { once.Do(func() { r.applyBehind(fh, events...) }) })
			r.open(2, os.O_WRONLY, fuse.Status(syscall.ESTALE))
			if !r.wfs.handleDeleted(fh) {
				t.Error("the handle of the first program is not marked deleted")
			}
		})
	}
}

// The kernel found nothing at the name, and by the time it asks for a file there another
// client has put the next one there. The program gets that one, and not the file that
// another program here still writes to.
func TestCreateFindsTheNextFile(t *testing.T) {
	for name, flags := range map[string]int{"write": os.O_WRONLY, "cut": os.O_WRONLY | os.O_TRUNC, "read": os.O_RDONLY} {
		t.Run(name, func(t *testing.T) {
			r := newLostNameRun(t)
			_, flush := r.openForAWhile("fsync")
			r.wfs.inodeToPath.NoteChanged("/tmp")
			events := []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("tmp", "final", 77)}
			r.lookup(fuse.ENOENT)
			next := r.replaceOnFiler()
			r.fake.mu.Lock()
			r.fake.records["tmp"].Attributes.FileMode = 0o666
			next.EventNotification.NewEntry = r.fake.resolve("tmp")
			r.fake.mu.Unlock()
			events = append(events, next)
			header, out := r.header(2), &fuse.CreateOut{}
			header.NodeId = 1
			if code := r.wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: header, Flags: uint32(flags | os.O_CREATE), Mode: 0o644}, "tmp", out); code != fuse.OK {
				t.Fatalf("create: %v", code)
			}
			fh := r.wfs.GetHandle(FileHandleId(out.Fh))
			defer r.wfs.ReleaseHandle(fh.fh)
			if number, _, _ := fh.fileIdentity(); number != 43 || out.NodeId == r.inode {
				t.Fatalf("the program has the file %d as inode %d", number, out.NodeId)
			}
			told := make(chan struct{})
			time.AfterFunc(20*time.Millisecond, func() {
				defer close(told)
				for _, event := range events {
					deliverPeerDelete(t, r.wfs, event)
				}
			})
			code := flush()
			<-told
			if code != fuse.OK {
				t.Fatalf("fsync of the first file: %v", code)
			}
			wantStored(t, r.fake, "final", 2, 0)
			if inode, _ := r.wfs.inodeToPath.GetInode("/tmp"); inode != out.NodeId || r.wfs.handleDeleted(fh) {
				t.Errorf("tmp is inode %d, want %d; deleted: %v", inode, out.NodeId, r.wfs.handleDeleted(fh))
			}
		})
	}
}

// With writeback the filer has a file that was made here only after a moment. It is
// there all the same, also at a name that another client has just changed.
func TestFileThatIsBeingStoredAtTheName(t *testing.T) {
	r := newLostNameRun(t)
	r.wfs.option.WritebackCache = true
	r.rename("tmp", "final", 77)
	tried := make(chan struct{})
	r.fake.mu.Lock()
	r.fake.afterCreate = func() error { // the first attempt fails, and is made again
		delete(r.fake.records, "tmp")
		close(tried)
		return status.Error(codes.Unavailable, "not now")
	}
	r.fake.mu.Unlock()
	header, out := r.header(1), &fuse.EntryOut{}
	header.NodeId = 1
	if code := r.wfs.Mknod(nil, &fuse.MknodIn{InHeader: header, Mode: 0o100644}, "tmp", out); code != fuse.OK {
		t.Fatalf("mknod: %v", code)
	}
	<-tried
	r.lookup(fuse.OK)
	r.inode = out.NodeId
	r.open(1, os.O_WRONLY, fuse.OK)
	r.open(1, os.O_WRONLY, fuse.OK) // by the handle of the first
	if r.fake.stored("tmp") != nil {
		t.Fatal("the filer has the file already")
	}
	for deadline := time.Now().Add(10 * time.Second); r.wfs.asyncCreates.Load() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the file is not stored")
		}
	}
}

// The note ends after a while, and is dropped with the next one.
func TestChangedLatelyEnds(t *testing.T) {
	table := NewInodeToPath("/", 0)
	table.NoteChanged("/tmp")
	if !table.ChangedLately("/tmp") || table.ChangedLately("/other") {
		t.Fatalf("/tmp changed lately: %v, /other: %v", table.ChangedLately("/tmp"), table.ChangedLately("/other"))
	}
	table.changedNames["/tmp"] = time.Now().Add(-2 * lostNameWait)
	if table.ChangedLately("/tmp") {
		t.Error("the change is still a late one")
	}
	table.changedNamesSwept = time.Time{}
	table.NoteChanged("/other")
	if len(table.changedNames) != 1 || !table.ChangedLately("/other") {
		t.Errorf("noted: %v", table.changedNames)
	}
}
