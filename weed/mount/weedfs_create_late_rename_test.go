//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// Another mount renames /tmp to /tmp.1, and /tmp is created here before the
// rename's event comes. The event is about the earlier file: the new one keeps
// the name, whatever the event finds of it. These tests apply the event at each
// point of the create, in a directory whose listing is not cached.

// lateRename is /tmp renamed away on the filer, with the event still to come.
type lateRename struct {
	*testing.T
	wfs   *WFS
	fake  *hardLinkFiler
	inode uint64 // of the earlier file here
	event *filer_pb.SubscribeMetadataResponse
}

func newLateRename(t *testing.T, known bool) *lateRename {
	t.Helper()
	wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
	wfs.ReleaseHandle(fh.fh)
	if !known {
		wfs.Forget(inode, 1)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	entry := fake.resolve("tmp")
	delete(fake.records, "tmp")
	moved := fake.store(&filer_pb.Entry{Name: "tmp.1", Chunks: entry.Chunks, Attributes: entry.Attributes})
	return &lateRename{T: t, wfs: wfs, fake: fake, inode: inode, event: &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: moved, NewParentPath: "/", Signatures: []int32{77}}}}
}

func (r *lateRename) deliver() {
	r.Helper()
	deliverPeerDelete(r.T, r.wfs, r.event)
}

// at has the hook run then, once.
func at[F any](t *testing.T, hook *F, wrap func(run func()) F, then func()) {
	t.Helper()
	previous := *hook
	var once sync.Once
	*hook = wrap(func() { once.Do(then) })
	t.Cleanup(func() { *hook = previous })
}

func (r *lateRename) whenNamed(then func()) {
	r.Helper()
	at(r.T, &createNamed, func(run func()) func(uint64) { return func(uint64) { run() } }, then)
}

func (r *lateRename) whenVisible(then func()) {
	r.Helper()
	at(r.T, &createHandleVisible, func(run func()) func(*FileHandle) { return func(*FileHandle) { run() } }, then)
}

// duringTheEvent applies the event and runs then when it has found nothing open
// at the old name, before it moves the name.
func (r *lateRename) duringTheEvent(then func()) {
	r.Helper()
	at(r.T, &renameUnhandled, func(run func()) func() { return run }, then)
	r.wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/tmp.1", TsNs: r.event.TsNs, Inode: 42, Crtime: 1, Signatures: []int32{77}})
}

// wantAtTheName checks that fh is the new file's handle and publishes it at
// /tmp, and that the renamed file stays as it is.
func (r *lateRename) wantAtTheName(fh *FileHandle) {
	r.Helper()
	if got := fh.FullPath(); got != "/tmp" {
		r.Errorf("the new file's handle publishes at %q, want /tmp", got)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); !found || inode != fh.inode {
		r.Errorf("/tmp leads to inode %d (%v), want the new file's, %d", inode, found, fh.inode)
	}
	if code := appendAndFlush(r.T, r.wfs, fh, 9); code != fuse.OK {
		r.Fatalf("flush of the new file: %v", code)
	}
	if keys := chunkFileKeys(r.fake.stored("tmp")); fmt.Sprint(keys) != "[9]" {
		r.Errorf("/tmp at the filer has chunks %v, want the new file's, [9]", keys)
	}
	if keys := chunkFileKeys(r.fake.stored("tmp.1")); fmt.Sprint(keys) != "[1]" {
		r.Errorf("/tmp.1 at the filer has chunks %v, want the renamed file's, [1]", keys)
	}
}

// create opens /tmp as open(O_WRONLY|O_CREAT|O_TRUNC) does once the kernel's
// lookup found nothing.
func (r *lateRename) create(flags uint32) *FileHandle {
	r.Helper()
	out := &fuse.CreateOut{}
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | flags, Mode: 0o600}
	if code := r.wfs.Create(make(chan struct{}), in, "tmp", out); code != fuse.OK {
		r.Fatalf("create: %v", code)
	}
	fh := r.wfs.GetHandle(FileHandleId(out.Fh))
	if fh == nil {
		r.Fatal("the create's handle is gone")
	}
	r.Cleanup(func() { r.wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	if out.NodeId != fh.inode {
		r.Errorf("the kernel got inode %d, the handle has %d", out.NodeId, fh.inode)
	}
	return fh
}

func eachCreate(t *testing.T, run func(t *testing.T, r *lateRename, flags uint32, known bool)) {
	for _, known := range []bool{false, true} {
		for what, flags := range map[string]uint32{"deferred": syscall.O_TRUNC, "exclusive": syscall.O_EXCL} {
			t.Run(fmt.Sprintf("%s, the earlier file known %v", what, known), func(t *testing.T) {
				run(t, newLateRename(t, known), flags, known)
			})
		}
	}
}

// wantReferences checks that the table counts the one reference the kernel got
// with the create, and what it had of the earlier file, now at its new name.
func (r *lateRename) wantReferences(fh *FileHandle, known bool) {
	r.Helper()
	want := map[string]uint64{"/": 1, "/tmp": 1}
	if known {
		want["/tmp.1"] = 1
	}
	got := map[string]uint64{}
	r.wfs.inodeToPath.RLock()
	defer r.wfs.inodeToPath.RUnlock()
	for _, entry := range r.wfs.inodeToPath.inode2path {
		got[string(entry.path)] += entry.nlookup
	}
	if !maps.Equal(got, want) {
		r.Errorf("references by name: %v, want %v", got, want)
	}
}

// The event comes when the name leads to the new file's inode, and nothing is
// open yet.
func TestLateRenameEventBeforeACreateHasItsHandle(t *testing.T) {
	eachCreate(t, func(t *testing.T, r *lateRename, flags uint32, known bool) {
		r.whenNamed(r.deliver)
		fh := r.create(flags)
		r.wantReferences(fh, known)
		r.wantAtTheName(fh)
	})
}

// The event has looked for a handle at the name, and moves the name when the
// create is done.
func TestCreateWhileALateRenameEventIsApplied(t *testing.T) {
	eachCreate(t, func(t *testing.T, r *lateRename, flags uint32, _ bool) {
		var fh *FileHandle
		r.duringTheEvent(func() { fh = r.create(flags) })
		r.wantAtTheName(fh)
	})
}

// The earlier file is still open here, so the new one comes to a handle that is
// there already. The event moves that handle before the create has it.
func TestLateRenameEventMovesTheHandleACreateFound(t *testing.T) {
	r := newLateRename(t, true)
	stored := r.fake.stored("tmp.1")
	stored.Name = "tmp"
	r.wfs.mapPbIdFromFilerToLocal(stored)
	earlier, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, r.inode, stored, r.event.TsNs-1, 0)
	earlier.RememberPath("/tmp")
	t.Cleanup(func() { r.wfs.ReleaseHandle(earlier.fh) })
	r.whenVisible(r.deliver)
	fh := r.create(syscall.O_TRUNC)
	if fh == earlier {
		t.Fatal("the new file has the handle of the renamed one")
	}
	if got := earlier.FullPath(); got != "/tmp.1" || fmt.Sprint(chunkFileKeys(earlier.GetEntry().GetEntry())) != "[1]" {
		t.Errorf("the renamed file's handle is at %q with chunks %v, want /tmp.1 and [1]", got, chunkFileKeys(earlier.GetEntry().GetEntry()))
	}
	r.wantAtTheName(fh)
}

// Another client has made a file at the name since the rename, so the create
// opens that one.
func TestLateRenameEventWhileACreateOpensTheNextFile(t *testing.T) {
	for _, flags := range []uint32{0, syscall.O_TRUNC} {
		for _, known := range []bool{false, true} {
			t.Run(fmt.Sprintf("flags %#x, the earlier file known %v", flags, known), func(t *testing.T) {
				r := newLateRename(t, known)
				r.fake.mu.Lock()
				r.fake.store(&filer_pb.Entry{Name: "tmp", Chunks: []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
					Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2}})
				r.fake.mu.Unlock()
				r.whenNamed(r.deliver)
				fh := r.create(flags)
				r.wantReferences(fh, known)
				if got := fh.FullPath(); got != "/tmp" {
					t.Errorf("the handle is at %q, want /tmp", got)
				}
				if code := appendAndFlush(t, r.wfs, fh, 9); code != fuse.OK {
					t.Fatalf("flush: %v", code)
				}
				want := "[5 9]"
				if flags != 0 {
					want = "[9]"
				}
				if keys := chunkFileKeys(r.fake.stored("tmp")); fmt.Sprint(keys) != want {
					t.Errorf("/tmp at the filer has chunks %v, want %s", keys, want)
				}
				if keys := chunkFileKeys(r.fake.stored("tmp.1")); fmt.Sprint(keys) != "[1]" {
					t.Errorf("/tmp.1 at the filer has chunks %v, want the renamed file's, [1]", keys)
				}
			})
		}
	}
}

// renameAgain has another mount rename what the filer has at /tmp by now, and
// applies the event of that.
func (r *lateRename) renameAgain(name string) {
	r.Helper()
	r.fake.mu.Lock()
	entry := r.fake.resolve("tmp")
	delete(r.fake.records, "tmp")
	moved := r.fake.store(&filer_pb.Entry{Name: name, Chunks: entry.Chunks, Attributes: entry.Attributes})
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: moved, NewParentPath: "/", Signatures: []int32{77}}}
	r.fake.mu.Unlock()
	deliverPeerDelete(r.T, r.wfs, event)
}

// The rename is of the very file that is being created, or opened by a create:
// it is opened at its new name.
func TestCreateFollowsItsFileRenamedMeanwhile(t *testing.T) {
	for _, c := range []struct {
		what   string
		flags  uint32
		exists bool
		want   string
	}{
		{"created", syscall.O_EXCL, false, "[9]"},
		{"opened", 0, true, "[5 9]"},
		{"opened and truncated", syscall.O_TRUNC, true, "[9]"},
	} {
		for _, known := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, the earlier file known %v", c.what, known), func(t *testing.T) {
				r := newLateRename(t, known)
				r.deliver()
				if c.exists {
					r.fake.mu.Lock()
					r.fake.store(&filer_pb.Entry{Name: "tmp", Chunks: []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
						Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2}})
					r.fake.mu.Unlock()
				}
				r.whenNamed(func() { r.renameAgain("tmp.2") })
				fh := r.create(c.flags)
				if got := fh.FullPath(); got != "/tmp.2" {
					t.Errorf("the handle is at %q, want /tmp.2", got)
				}
				if got := fh.lastKnownPath(); got != "/tmp.2" {
					t.Errorf("the handle remembers %q, want /tmp.2", got)
				}
				if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
					t.Errorf("/tmp leads to inode %d, want none", inode)
				}
				r.wfs.inodeToPath.RLock()
				references := r.wfs.inodeToPath.inode2path[fh.inode].nlookup
				r.wfs.inodeToPath.RUnlock()
				if references != 1 {
					t.Errorf("the table counts %d references to the file's inode, want the kernel's one", references)
				}
				if code := appendAndFlush(t, r.wfs, fh, 9); code != fuse.OK {
					t.Fatalf("flush: %v", code)
				}
				if keys := chunkFileKeys(r.fake.stored("tmp.2")); fmt.Sprint(keys) != c.want {
					t.Errorf("/tmp.2 at the filer has chunks %v, want %s", keys, c.want)
				}
				if entry := r.fake.stored("tmp"); entry != nil {
					t.Errorf("the filer has a file at /tmp again: %v", entry)
				}
			})
		}
	}
}

// The file is renamed again before the create has looked for it, and the event
// of that is still to come: the create cannot tell where the file is, and does
// not open it at the name it left.
func TestCreateOfItsFileRenamedTwiceMeanwhile(t *testing.T) {
	r := newLateRename(t, false)
	r.deliver()
	r.whenNamed(func() {
		r.renameAgain("tmp.2")
		r.fake.mu.Lock()
		entry := r.fake.resolve("tmp.2")
		delete(r.fake.records, "tmp.2")
		r.fake.store(&filer_pb.Entry{Name: "tmp.3", Chunks: entry.Chunks, Attributes: entry.Attributes})
		r.fake.mu.Unlock()
	})
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
	if code := r.wfs.Create(make(chan struct{}), in, "tmp", &fuse.CreateOut{}); code != fuse.EIO {
		t.Fatalf("create: %v, want EIO", code)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
		t.Errorf("/tmp leads to inode %d, which nobody refers to", inode)
	}
}

// The file is renamed before the create has opened it, and is open here at its
// new name when the event of that comes, which takes the name off the create's
// inode: the create does not open the file at the name it left.
func TestCreateOfItsFileOpenAtItsNewName(t *testing.T) {
	r := newLateRename(t, false)
	r.deliver()
	r.whenNamed(func() {
		r.fake.mu.Lock()
		entry := r.fake.resolve("tmp")
		delete(r.fake.records, "tmp")
		moved := r.fake.store(&filer_pb.Entry{Name: "tmp.2", Chunks: entry.Chunks, Attributes: entry.Attributes})
		event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp,
			EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: moved, NewParentPath: "/", Signatures: []int32{77}}}
		stored := proto.Clone(moved).(*filer_pb.Entry)
		r.fake.mu.Unlock()
		inode := r.wfs.inodeToPath.Lookup("/tmp.2", stored.Attributes.Crtime, false, false, stored.Attributes.Inode, true)
		opened, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, inode, stored, event.TsNs, 0)
		opened.RememberPath("/tmp.2")
		r.Cleanup(func() { r.wfs.ReleaseHandle(opened.fh) })
		deliverPeerDelete(r.T, r.wfs, event)
	})
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
	if code := r.wfs.Create(make(chan struct{}), in, "tmp", &fuse.CreateOut{}); code != fuse.EIO {
		t.Fatalf("create: %v, want EIO", code)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
		t.Errorf("/tmp leads to inode %d, which nobody refers to", inode)
	}
}

// The create finds its file renamed, and before it opens the file at the new
// name, the file moves on again and another one is looked up there, or opened:
// the create leaves that one alone.
func TestCreateOfItsFileRenamedAgainBeforeItOpensIt(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprintf("the other file open %v", open), func(t *testing.T) {
			r := newLateRename(t, false)
			r.deliver()
			var other uint64
			var otherFh *FileHandle
			r.whenNamed(func() {
				r.renameAgain("tmp.2")
				var once sync.Once
				r.fake.lookupAnswered = func(name string) {
					if name != "tmp.2" {
						return
					}
					once.Do(func() {
						r.fake.mu.Lock()
						entry := r.fake.resolve("tmp.2")
						delete(r.fake.records, "tmp.2")
						moved := r.fake.store(&filer_pb.Entry{Name: "tmp.3", Chunks: entry.Chunks, Attributes: entry.Attributes})
						event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp,
							EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: moved, NewParentPath: "/", Signatures: []int32{77}}}
						r.fake.mu.Unlock()
						deliverPeerDelete(r.T, r.wfs, event)
						next := &filer_pb.Entry{Name: "tmp.2", Chunks: []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
							Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2}}
						peerCreate(r.T, r.wfs, r.fake, next)
						stored := r.fake.stored("tmp.2")
						other = r.wfs.inodeToPath.Lookup("/tmp.2", stored.Attributes.Crtime, false, false, stored.Attributes.Inode, true)
						if open {
							otherFh, _, _, _ = r.wfs.fhMap.AcquireFileHandle(r.wfs, other, stored, stored.CommitTsNs, 0)
							otherFh.RememberPath("/tmp.2")
							r.Cleanup(func() { r.wfs.ReleaseHandle(otherFh.fh) })
						}
					})
				}
			})
			in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
			if code := r.wfs.Create(make(chan struct{}), in, "tmp", &fuse.CreateOut{}); code != fuse.EIO {
				t.Errorf("create: %v, want EIO", code)
			}
			if other == 0 {
				t.Fatal("the create did not look for its file at /tmp.2")
			}
			wantInodeAt(t, r.wfs, "/tmp.2", other)
			if fh, found := r.wfs.fhMap.FindFileHandle(other); found != open {
				t.Errorf("the other file has a handle %v, want %v", found, open)
			} else if open {
				if number, _, _ := fh.fileIdentity(); number != 43 {
					t.Errorf("the handle open at /tmp.2 holds file %d, want its own, 43", number)
				}
			}
		})
	}
}

// The file is renamed on here while its truncate is stored, and another file is
// open at the name by the time that is answered: the truncate resets the
// handle it was given, and the other file's handle keeps what it holds.
func TestTruncateOfAFileRenamedMeanwhile(t *testing.T) {
	r := newLateRename(t, false)
	truncated := r.fake.stored("tmp.1")
	r.wfs.mapPbIdFromFilerToLocal(truncated)
	inode := r.wfs.inodeToPath.Lookup("/tmp.1", truncated.Attributes.Crtime, false, false, 42, true)
	fh, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, inode, proto.Clone(truncated).(*filer_pb.Entry), r.event.TsNs, 0)
	fh.RememberPath("/tmp.1")
	t.Cleanup(func() { r.wfs.ReleaseHandle(fh.fh) })
	writeUnstored(fh)
	other := &filer_pb.Entry{Name: "tmp.1", Chunks: []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2}}
	var otherFh *FileHandle
	r.fake.beforeUpdate = func() {
		r.fake.beforeUpdate = nil
		r.wfs.inodeToPath.MovePath("/tmp.1", "/tmp.2", 0)
		otherInode := r.wfs.inodeToPath.Lookup("/tmp.1", 2, false, false, 43, true)
		otherFh, _, _, _ = r.wfs.fhMap.AcquireFileHandle(r.wfs, otherInode, other, r.event.TsNs, 0)
		otherFh.RememberPath("/tmp.1")
		writeUnstored(otherFh)
	}
	if code := r.wfs.truncateEntry(context.Background(), "/tmp.1", truncated, fh); code != fuse.OK {
		t.Fatalf("truncate: %v", code)
	}
	t.Cleanup(func() { r.wfs.ReleaseHandle(otherFh.fh) })
	if size := fh.GetEntry().GetEntry().GetAttributes().GetFileSize(); size != 0 {
		t.Errorf("the truncated file's handle holds %d bytes, want 0", size)
	}
	if fh.dirtyMetadata.Load() {
		t.Error("the truncated file's handle still has the write from before")
	}
	held := otherFh.GetEntry().GetEntry()
	if number := held.GetAttributes().GetInode(); number != 43 {
		t.Errorf("the other handle holds file %d, want its own, 43", number)
	}
	if size := held.GetAttributes().GetFileSize(); size != 200 {
		t.Errorf("the other handle holds %d bytes, want the 200 written", size)
	}
}

// An eager create with writeback is sent to the filer in the background, and
// the event can come before the filer has the file: it is not about that file.
func TestLateRenameEventBeforeTheFilerHasAnEagerCreate(t *testing.T) {
	r := newLateRename(t, false)
	r.wfs.option.EagerFilerCreate = true
	r.wfs.option.WritebackCache = true
	arrived, release := make(chan struct{}), make(chan struct{})
	r.fake.beforeCreate = func() {
		close(arrived)
		r.fake.mu.Unlock()
		<-release
		r.fake.mu.Lock()
	}
	r.whenNamed(func() {
		<-arrived
		r.deliver()
	})
	fh := r.create(syscall.O_EXCL)
	close(release)
	for r.wfs.asyncCreates.Load() != 0 {
		time.Sleep(time.Millisecond)
	}
	if got := fh.FullPath(); got != "/tmp" {
		t.Errorf("the handle is at %q, want /tmp", got)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); !found || inode != fh.inode {
		t.Errorf("/tmp leads to inode %d (%v), want the new file's, %d", inode, found, fh.inode)
	}
	if r.fake.stored("tmp") == nil {
		t.Error("the filer has no file at /tmp")
	}
}

// With writeback the filer has the file by the time another mount renames it
// twice, before the create opened it: the create cannot tell where it is.
func TestCreateOfItsPublishedFileRenamedTwiceMeanwhile(t *testing.T) {
	r := newLateRename(t, false)
	r.wfs.option.EagerFilerCreate = true
	r.wfs.option.WritebackCache = true
	r.deliver()
	r.whenNamed(func() {
		for r.wfs.asyncCreates.Load() != 0 {
			time.Sleep(time.Millisecond)
		}
		r.renameAgain("tmp.2")
		r.fake.mu.Lock()
		entry := r.fake.resolve("tmp.2")
		delete(r.fake.records, "tmp.2")
		r.fake.store(&filer_pb.Entry{Name: "tmp.3", Chunks: entry.Chunks, Attributes: entry.Attributes})
		r.fake.mu.Unlock()
	})
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
	if code := r.wfs.Create(make(chan struct{}), in, "tmp", &fuse.CreateOut{}); code != fuse.EIO {
		t.Fatalf("create: %v, want EIO", code)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
		t.Errorf("/tmp leads to inode %d, which nobody refers to", inode)
	}
}

// The background create of the file reaches the filer while the create looks
// for it, and another mount renames it twice before that lookup: the create
// looks again rather than take it for one still on its way.
func TestCreateOfAFileSentAndRenamedWhileLookedFor(t *testing.T) {
	r := newLateRename(t, false)
	r.wfs.option.EagerFilerCreate = true
	r.wfs.option.WritebackCache = true
	arrived, release := make(chan struct{}), make(chan struct{})
	r.fake.beforeCreate = func() {
		close(arrived)
		r.fake.mu.Unlock()
		<-release
		r.fake.mu.Lock()
	}
	var named atomic.Bool
	r.whenNamed(func() {
		<-arrived
		r.deliver()
		named.Store(true)
	})
	var once sync.Once
	r.fake.onLookup(func(_ context.Context, name string) {
		if name != "tmp" || !named.Load() {
			return
		}
		once.Do(func() {
			close(release)
			for r.wfs.asyncCreates.Load() != 0 {
				time.Sleep(time.Millisecond)
			}
			r.fake.mu.Lock()
			defer r.fake.mu.Unlock()
			entry := r.fake.resolve("tmp")
			delete(r.fake.records, "tmp")
			r.fake.store(&filer_pb.Entry{Name: "tmp.3", Chunks: entry.Chunks, Attributes: entry.Attributes})
		})
	})
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}
	if code := r.wfs.Create(make(chan struct{}), in, "tmp", &fuse.CreateOut{}); code != fuse.EIO {
		t.Fatalf("create: %v, want EIO", code)
	}
	if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
		t.Errorf("/tmp leads to inode %d, which nobody refers to", inode)
	}
}

// A create that lost the name to the event is over when its caller gave up.
func TestInterruptedCreateDoesNotTryAgain(t *testing.T) {
	endInterrupted(t, 0)
	for what, flags := range map[string]uint32{"deferred": syscall.O_TRUNC, "exclusive": syscall.O_EXCL} {
		t.Run(what, func(t *testing.T) {
			r := newLateRename(t, false)
			cancel := make(chan struct{})
			r.whenNamed(func() {
				r.deliver()
				close(cancel)
				time.Sleep(20 * time.Millisecond) // for the context to follow
			})
			in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | flags, Mode: 0o600}
			if code := r.wfs.Create(cancel, in, "tmp", &fuse.CreateOut{}); code != fuse.EINTR {
				t.Fatalf("create: %v, want EINTR", code)
			}
			if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
				t.Errorf("/tmp still leads to inode %d, which nobody refers to", inode)
			}
		})
	}
}

// An SSE-S3 create given up on once an event took its name rolls its placeholder
// back, so that the name can be created again.
func TestInterruptedCSISSES3CreateRollsBack(t *testing.T) {
	endInterrupted(t, 0)
	wfs, filer, _ := newCSISSES3TestMount(t)
	const path = util.FullPath("/buckets/b/pvc1/ghost.txt")
	cancel := make(chan struct{})
	var named uint64
	at(t, &createNamed, func(run func()) func(uint64) {
		return func(inode uint64) { named = inode; run() }
	}, func() {
		wfs.inodeToPath.MovePathOf(named, path, path+".1")
		close(cancel)
		time.Sleep(20 * time.Millisecond) // for the context to follow
	})
	if code := wfs.Create(cancel, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "ghost.txt", &fuse.CreateOut{}); code != fuse.EINTR {
		t.Fatalf("create: %v, want EINTR", code)
	}
	if stored := filer.stored(path); stored != nil {
		t.Fatalf("the placeholder stays on the filer: %+v", stored)
	}
	var out fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "ghost.txt", &out); code != fuse.OK {
		t.Fatalf("create again: %v, want OK", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
}

// An open by the old name has read it before the rename, and has its handle when
// the event has looked for one: that handle goes with the file.
func TestOpenWhileALateRenameEventIsApplied(t *testing.T) {
	r := newLateRename(t, true)
	stored := r.fake.stored("tmp.1")
	stored.Name = "tmp"
	r.wfs.mapPbIdFromFilerToLocal(stored)
	var opened *FileHandle
	r.duringTheEvent(func() {
		opened, _, _, _ = r.wfs.fhMap.AcquireFileHandle(r.wfs, r.inode, stored, r.event.TsNs-1, 0)
		opened.RememberPath("/tmp")
	})
	t.Cleanup(func() { r.wfs.ReleaseHandle(opened.fh) })
	if got := opened.FullPath(); got != "/tmp.1" || opened.isDeleted {
		t.Errorf("the renamed file's handle is at %q, marked deleted %v, want it at /tmp.1", got, opened.isDeleted)
	}
}

// An event ends also when the file open at the old name leaves it meanwhile, by
// a rename or an unlink here, and when this mount's own rename moved a file that
// is open under yet another name by now. Nothing is left to move then.
func TestLateRenameEventOfAnOpenFileThatLeftTheName(t *testing.T) {
	leave := map[string]func(r *lateRename){
		"renamed here":  func(r *lateRename) { r.wfs.inodeToPath.MovePath("/tmp", "/other", 0) },
		"unlinked here": func(r *lateRename) { r.wfs.inodeToPath.RemovePath("/tmp", nil) },
		"its own rename, late": func(r *lateRename) {
			r.wfs.inodeToPath.MovePath("/tmp", "/other", 0)
			r.wfs.inodeToPath.Lookup("/tmp", 2, false, false, 43, true)
		},
	}
	for what, leaves := range leave {
		t.Run(what, func(t *testing.T) {
			r := newLateRename(t, true)
			own := what == "its own rename, late"
			signature := int32(77)
			open := func() {
				stored := r.fake.stored("tmp.1")
				stored.Name = "tmp"
				opened, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, r.inode, stored, r.event.TsNs-1, 0)
				opened.RememberPath("/tmp")
				r.Cleanup(func() { r.wfs.ReleaseHandle(opened.fh) })
				leaves(r)
			}
			if own {
				signature = r.wfs.signature
				open()
			} else {
				at(t, &renameUnhandled, func(run func()) func() { return run }, open)
			}
			applied := make(chan struct{})
			go func() {
				defer close(applied)
				r.wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/tmp.1", TsNs: r.event.TsNs, Inode: r.inode, Crtime: 1, Signatures: []int32{signature}})
			}()
			select {
			case <-applied:
			case <-time.After(10 * time.Second):
				t.Fatal("the event is applied without end")
			}
			want := util.FullPath("/other")
			if what == "unlinked here" {
				want = ""
			}
			if got, _ := r.wfs.inodeToPath.GetPath(r.inode); got != want {
				t.Errorf("the open file is at %q, want %q", got, want)
			}
			if own {
				wantInodeAt(t, r.wfs, "/tmp", 43)
			}
		})
	}
}

// The kernel looks up the next file at the name while the event is applied. An
// open by that inode must not reach the renamed file.
func TestLookupWhileALateRenameEventIsApplied(t *testing.T) {
	r := newLateRename(t, false)
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
	r.fake.mu.Unlock()
	var next uint64
	r.duringTheEvent(func() { next = lookupInRoot(t, r.wfs, "tmp") })
	wantInodeAt(t, r.wfs, "/tmp", next)
}

// The same when the renamed file is open by its new name already: that name is
// left as it is, and only the old one is taken off its inode.
func TestLookupWhileALateRenameEventFindsTheNewNameOpen(t *testing.T) {
	r := newLateRename(t, false)
	moved := r.wfs.inodeToPath.Lookup("/tmp.1", 1, false, false, 42, true)
	opened, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, moved, r.fake.stored("tmp.1"), r.event.TsNs, 0)
	opened.RememberPath("/tmp.1")
	t.Cleanup(func() { r.wfs.ReleaseHandle(opened.fh) })
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
	r.fake.mu.Unlock()
	var next uint64
	r.duringTheEvent(func() { next = lookupInRoot(t, r.wfs, "tmp") })
	wantInodeAt(t, r.wfs, "/tmp", next)
	wantInodeAt(t, r.wfs, "/tmp.1", moved)
}

// Another mount renamed a directory from /dir/old to /dir/new and then away, and
// files without a number are open here at both names since. Both keep their names.
func TestLateRenameEventOfADirectoryWithFilesOpenAtBothNames(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	open := func(name string, inode uint64, storedTsNs int64) *FileHandle {
		path := util.FullPath("/dir").Child(name)
		wfs.inodeToPath.Lookup(path, 1, false, false, inode, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Crtime: 1}}, storedTsNs, 0)
		fh.RememberPath(path)
		return fh
	}
	atOld, atNew := open("old", 50, 0), open("new", 51, 1600)
	applied := make(chan struct{})
	go func() {
		defer close(applied)
		wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/dir/old", RenamedTo: "/dir/new", WasDirectory: true, TsNs: 1500, Signatures: []int32{77}})
	}()
	select {
	case <-applied:
	case <-time.After(10 * time.Second):
		t.Fatal("the event is applied without end")
	}
	for path, fh := range map[util.FullPath]*FileHandle{"/dir/old": atOld, "/dir/new": atNew} {
		if inode, _ := wfs.inodeToPath.GetInode(path); inode != fh.inode || fh.isDeleted {
			t.Errorf("%s leads to inode %d, want %d; the handle is marked deleted: %v", path, inode, fh.inode, fh.isDeleted)
		}
	}
}

// A directory was renamed away, and a file is created at its name. If this mount
// knew the directory, the file gets its inode.
func TestLateRenameEventOfADirectoryAtACreate(t *testing.T) {
	for _, known := range []bool{false, true} {
		for what, meet := range map[string]func(r *lateRename, apply func(), create func()){
			"before the handle": func(r *lateRename, apply, create func()) { r.whenNamed(apply); create() },
			"during the event": func(r *lateRename, apply, create func()) {
				at(r.T, &renameUnhandled, func(run func()) func() { return run }, create)
				apply()
			},
		} {
			t.Run(fmt.Sprintf("%s, known %v", what, known), func(t *testing.T) {
				r := newLateRename(t, false)
				if known {
					r.wfs.inodeToPath.Lookup("/tmp", 1, true, false, 50, true)
				}
				var fh *FileHandle
				meet(r, func() {
					r.wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp", RenamedTo: "/tmp.old", WasDirectory: true, Inode: 50, TsNs: time.Now().Add(-time.Second).UnixNano(), Signatures: []int32{77}})
				}, func() { fh = r.create(syscall.O_TRUNC) })
				r.wantAtTheName(fh)
			})
		}
	}
}

// The table moves a name only off the inode the event found there. One that has
// the name since keeps it, also when nothing had it then.
func TestMoveLeavesALaterInodeAtTheName(t *testing.T) {
	const has = 42
	for _, directory := range []bool{false, true} {
		for _, found := range []uint64{0, 41, has} {
			table := NewInodeToPath("/", 0)
			table.Lookup("/tmp", 1, directory, false, has, true)
			if directory {
				table.MoveDirectory(found, "/tmp", "/tmp.1", has, time.Now().UnixNano(), 0)
			} else {
				table.MoveSeenPath(found, "/tmp", "/tmp.1")
			}
			want := util.FullPath("/tmp")
			if found == has {
				want = "/tmp.1"
			}
			if got, _ := table.GetPath(has); got != want {
				t.Errorf("directory %v, the event found inode %d: the inode is at %s, want %s", directory, found, got, want)
			}
		}
	}
}

// Creates and the late events of renames away from their names at the same
// time, many times over, for the race detector. The earlier file, or directory,
// is known here in most rounds, and the new file gets its inode if that still
// has the name.
func TestCreatesAmongLateRenameEvents(t *testing.T) {
	wfs, srv := newCreateTestWFS(t)
	srv.lookupEntry = func(*filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
		return nil, filer_pb.ErrNotFound
	}
	const rounds = 500
	for i := 0; i < rounds; i++ {
		name := fmt.Sprintf("f-%d", i%7)
		path := util.FullPath("/").Child(name)
		event := meta_cache.EntryInvalidation{Path: path, RenamedTo: util.FullPath(fmt.Sprintf("%s.%d", path, i)), TsNs: 1, Inode: 1000 + uint64(i), Crtime: 1, Signatures: []int32{77}, WasDirectory: i%3 == 0}
		if i%4 != 0 {
			wfs.inodeToPath.Lookup(path, 1, event.WasDirectory, false, event.Inode, true)
		}
		var stop atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				wfs.onEntryInvalidation(event)
			}
		}()
		fh := createForWrite(t, wfs, name)
		stop.Store(true)
		wg.Wait()
		if inode, found := wfs.inodeToPath.GetInode(path); !found || inode != fh.inode || fh.FullPath() != path {
			t.Fatalf("round %d: %s leads to inode %d (%v), the new file's is %d and publishes at %q", i, path, inode, found, fh.inode, fh.FullPath())
		}
		wfs.ReleaseHandle(fh.fh)
		wfs.Forget(fh.inode, 1)
		if err := wfs.metaCache.DeleteEntry(context.Background(), path); err != nil {
			t.Fatal(err)
		}
	}
}
