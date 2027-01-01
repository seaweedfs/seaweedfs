//go:build linux

package mount

import (
	"context"
	"fmt"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// lostNameRun is /tmp, looked up here and with no handle open, in a directory
// this mount has listed.
type lostNameRun struct {
	*testing.T
	wfs   *WFS
	fake  *hardLinkFiler
	inode uint64
}

func newLostNameRun(t *testing.T) *lostNameRun {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	wfs.option.MountMode = os.ModeDir | 0o777
	wfs.ReleaseHandle(fh.fh)
	r := &lostNameRun{T: t, wfs: wfs, fake: fake, inode: inode}
	fake.mu.Lock()
	fake.stamp = time.Now().UnixNano()
	fake.mu.Unlock()
	wfs.inodeToPath.MarkChildrenCached("/")
	r.cache("tmp")
	return r
}

// cache puts what the filer has at name into this mount's listing.
func (r *lostNameRun) cache(name string) {
	r.Helper()
	entry := r.fake.stored(name)
	r.wfs.mapPbIdFromFilerToLocal(entry)
	if err := r.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), entry.CommitTsNs); err != nil {
		r.Fatal(err)
	}
}

// rename moves from to to on the filer and delivers the event, signed by the
// mount that did it.
func (r *lostNameRun) rename(from, to string, signature int32) {
	r.Helper()
	deliverPeerDelete(r.T, r.wfs, r.renameOnFiler(from, to, signature))
}

// renameOnFiler returns the event, which this mount has not received yet.
func (r *lostNameRun) renameOnFiler(from, to string, signature int32) *filer_pb.SubscribeMetadataResponse {
	r.fake.mu.Lock()
	defer r.fake.mu.Unlock()
	entry := r.fake.resolve(from)
	delete(r.fake.records, from)
	moved := r.fake.store(&filer_pb.Entry{Name: to, Chunks: entry.Chunks, Attributes: entry.Attributes, HardLinkId: entry.HardLinkId, HardLinkCounter: entry.HardLinkCounter})
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp, EventNotification: &filer_pb.EventNotification{
		OldEntry: entry, NewEntry: moved, NewParentPath: "/", Signatures: []int32{signature},
	}}
}

// putNew stores another file at the name new, which this mount has looked up.
func (r *lostNameRun) putNew() {
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "new", Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0), linkHandleChunk(8, 100)}, Attributes: &filer_pb.FuseAttributes{Inode: 43, FileSize: 200, Crtime: 2}})
	r.fake.mu.Unlock()
	r.cache("new")
	r.wfs.inodeToPath.Lookup("/new", 2, false, false, 43, true)
}

func (r *lostNameRun) header(pid uint32) fuse.InHeader {
	return fuse.InHeader{NodeId: r.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}, Pid: pid}}
}

func (r *lostNameRun) open(pid uint32, flags int, want fuse.Status) FileHandleId {
	r.Helper()
	out := &fuse.OpenOut{}
	if code := r.wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: r.header(pid), Flags: uint32(flags)}, out); code != want {
		r.Fatalf("open by thread %d: %v, want %v", pid, code, want)
	}
	if want == fuse.OK {
		r.Cleanup(func() { r.wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	}
	return FileHandleId(out.Fh)
}

// truncate cuts the file to nothing and sets its mtime, as the kernel's does.
func (r *lostNameRun) truncate(pid uint32, fh FileHandleId, want fuse.Status) {
	r.Helper()
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: r.header(pid), Valid: fuse.FATTR_SIZE | fuse.FATTR_MTIME, Mtime: 1}}
	if fh != 0 {
		in.Valid |= fuse.FATTR_FH
		in.Fh = uint64(fh)
	}
	if code := r.wfs.SetAttr(make(chan struct{}), in, &fuse.AttrOut{}); code != want {
		r.Fatalf("truncate by thread %d: %v, want %v", pid, code, want)
	}
}

const staleHandle = fuse.Status(syscall.ESTALE)

// Another mount renames tmp to final. The kernel here still has tmp's inode
// from a lookup, and what a caller writes to a new tmp must not reach final:
// the kernel drops that lookup, and an open that had used it before is told to
// look the name up again.
func TestPeerRenameKeepsWritesToTheOldNameOffTheFile(t *testing.T) {
	r := newLostNameRun(t)
	dropped := recordKernelDrops(t, r.wfs)
	r.rename("tmp", "final", 77)
	if !slices.Contains(dropped(), "tmp") {
		t.Fatalf("kernel lookups dropped: %v, want tmp", dropped())
	}
	r.open(1, os.O_WRONLY, staleHandle)
	r.open(2, os.O_RDWR, staleHandle)
	if _, open := r.wfs.fhMap.FindFileHandle(r.inode); open {
		t.Fatal("a refused open left its handle")
	}
	// The names moved after the truncate had asked for a note.
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: r.header(1), Valid: fuse.FATTR_SIZE}}
	if code := r.wfs.setAttr(make(chan struct{}), in, &fuse.AttrOut{}, "/tmp"); code != nameLost {
		t.Fatalf("truncate of /tmp, which leads to /final by now: %v", code)
	}
	r.open(3, os.O_RDONLY, fuse.OK)
	r.truncate(4, 0, staleHandle)
	wantStored(t, r.fake, "final", 1, 0)

	// A lookup of the file's new name leads to it.
	r.wfs.inodeToPath.Lookup("/final", 1, false, false, 42, true)
	r.open(1, os.O_WRONLY, fuse.OK)
	r.open(5, os.O_WRONLY, fuse.OK)
}

// The rename comes between an open with O_TRUNC and the truncate the kernel
// sends for it. A truncate through an open file goes to the file.
func TestPeerRenameBetweenAnOpenAndItsTruncate(t *testing.T) {
	r := newLostNameRun(t)
	fh := r.open(1, os.O_WRONLY, fuse.OK)
	r.rename("tmp", "final", 77)
	r.truncate(1, 0, staleHandle)
	wantStored(t, r.fake, "final", 1, 0)
	r.truncate(2, fh, fuse.OK)
	wantStored(t, r.fake, "final", 0, 0)

	r = newLostNameRun(t)
	r.putNew()
	r.open(1, os.O_WRONLY, fuse.OK)
	r.rename("new", "tmp", 77)
	r.truncate(1, 0, staleHandle)
	wantStored(t, r.fake, "tmp", 2, 0)
}

// Another mount took the name, and this one has not heard of it when a truncate
// by path arrives. The truncate is told to look the path up again once the
// event is here, and leaves the file alone: a handle still shows its content
// and its close stores nothing.
func TestTruncateOfANameTheFilerGaveAway(t *testing.T) {
	for _, tc := range []struct {
		what   string
		take   func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse
		stored string // where the file is afterwards
	}{
		{"rename", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return r.renameOnFiler("tmp", "final", 77) }, "final"},
		{"unlink", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return peerDelete(r.T, r.fake, "tmp") }, ""},
		{"rename over it", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			r.putNew()
			return r.renameOnFiler("new", "tmp", 77)
		}, ""},
		{"unlink of one of two names", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			linkInRoot(r.T, r.wfs, r.inode, "final")
			return peerDelete(r.T, r.fake, "tmp")
		}, "final"},
	} {
		for _, open := range []bool{true, false} {
			t.Run(tc.what+map[bool]string{true: ", open", false: ""}[open], func(t *testing.T) {
				r := newLostNameRun(t)
				var fh *FileHandle
				if open {
					fh = r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
				}
				event := tc.take(r)
				links := int32(0)
				if tc.stored != "" {
					links = r.fake.stored(tc.stored).HardLinkCounter
				}
				start, delivered := time.Now(), make(chan struct{})
				time.AfterFunc(50*time.Millisecond, func() {
					defer close(delivered)
					deliverPeerDelete(t, r.wfs, event)
				})
				r.truncate(1, 0, staleHandle)
				if !r.wfs.inodeToPath.LostNameSince(r.inode, "/tmp", start) {
					t.Fatal("told to look the path up before the event was here")
				}
				<-delivered
				if open {
					if size := fh.GetEntry().GetEntry().Attributes.FileSize; size != 100 || fh.dirtyMetadata.Load() {
						t.Fatalf("the handle shows %d bytes, unstored changes %v; want the file's 100 and none", size, fh.dirtyMetadata.Load())
					}
					if code := r.wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
						t.Fatalf("flush on close: %v", code)
					}
				}
				if tc.stored != "" {
					wantStored(t, r.fake, tc.stored, 1, links)
				}
				if tc.what == "rename over it" {
					wantStored(t, r.fake, "tmp", 2, 0)
				} else if r.fake.stored("tmp") != nil {
					t.Fatal("tmp is back")
				}
			})
		}
	}
}

// The event reaches the handle after it was cut and before the cut is stored.
// A write or a chmod that comes in meanwhile keeps the cut with it.
func TestPeerRenameBetweenATruncateAndItsFlush(t *testing.T) {
	for _, change := range []string{"", "write", "chmod", "touch"} {
		written := change != ""
		r := newLostNameRun(t)
		fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
		event := r.renameOnFiler("tmp", "final", 77)
		unlock := r.wfs.lockMetadataPublication("/tmp") // the flush waits for it
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.truncate(1, 0, staleHandle)
		}()
		for size := uint64(100); size != 0; time.Sleep(time.Millisecond) {
			fh.entry.RLock()
			size = fh.entry.Attributes.FileSize
			fh.entry.RUnlock()
		}
		switch change {
		case "write":
			fh.pageWrites.Add(1)
		case "chmod", "touch":
			bit := uint32(fuse.FATTR_MODE)
			if change == "touch" {
				bit = fuse.FATTR_MTIME // the truncate set it too
			}
			lock := r.wfs.fhLockTable.AcquireLock(change, fh.fh, util.ExclusiveLock)
			fh.entryLock.Lock()
			fh.pendingAttrs |= bit
			fh.attrChanges++
			fh.entryLock.Unlock()
			r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		}
		deliverPeerDelete(t, r.wfs, event)
		unlock()
		<-done
		wantStored(t, r.fake, "final", 1, 0)
		if fh.dirtyMetadata.Load() != written {
			t.Fatalf("%q came after the cut, and the handle has something to store: %v", change, fh.dirtyMetadata.Load())
		}
		if name := fh.GetEntry().GetEntry().Name; name != "final" {
			t.Fatalf("the handle's entry goes by %s", name)
		}
		if written {
			continue
		}
		if code := appendAndFlush(t, r.wfs, fh, 2); code != fuse.OK {
			t.Fatalf("flush of a later write: %v", code)
		}
		wantStored(t, r.fake, "final", 2, 0)
	}

	r := newLostNameRun(t)
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	fh.dirtyMetadata.Store(true)
	fh.isDeleted = true
	if code := r.wfs.doFlush(withFlushName(context.Background(), "/tmp", nil), fh, 1000, 20, false, 0); code != nameLost {
		t.Fatalf("flush to the name of a removed file: %v", code)
	}
}

// The same for the only name known here of a hard-linked file, which another
// mount removes: the truncate does not reach the name the file has besides.
func TestPeerUnlinkBetweenATruncateAndItsFlush(t *testing.T) {
	r := newLostNameRun(t)
	linkInRoot(t, r.wfs, r.inode, "final")
	r.wfs.inodeToPath.RemovePath("/final", nil)
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	event := peerDelete(t, r.fake, "tmp")
	unlock := r.wfs.lockMetadataPublication("/tmp") // the flush waits for it
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.truncate(1, 0, staleHandle)
	}()
	for size := uint64(100); size != 0; time.Sleep(time.Millisecond) {
		fh.entry.RLock()
		size = fh.entry.Attributes.FileSize
		fh.entry.RUnlock()
	}
	deliverPeerDelete(t, r.wfs, event)
	unlock()
	<-done
	if fh.dirtyMetadata.Load() {
		t.Error("the handle still has the truncate to store")
	}
	r.wfs.inodeToPath.InvalidateChildrenCache("/")
	if got := lookupInRoot(t, r.wfs, "final"); got != r.inode {
		t.Fatalf("/final is inode %d, want %d", got, r.inode)
	}
	if code := r.wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	wantStored(t, r.fake, "final", 1, 1)
}

// The filer refuses the cut and then cannot say why. It is undone all the
// same, and does not go to a name the file has besides.
func TestTruncateOfALostNameTheFilerCannotLookUp(t *testing.T) {
	r := newLostNameRun(t)
	linkInRoot(t, r.wfs, r.inode, "final")
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	peerDelete(t, r.fake, "tmp")
	lookups := 0
	r.fake.onLookup(func(_ context.Context, name string) {
		if name != "tmp" {
			return
		}
		if lookups++; lookups == 2 {
			r.fake.mu.Lock()
			r.fake.failName, r.fake.failLookups = name, 1
			r.fake.mu.Unlock()
		}
	})
	r.truncate(1, 0, staleHandle)
	if lookups != 2 || fh.dirtyMetadata.Load() {
		t.Fatalf("%d lookups of the name, and unstored changes: %v; want 2 and none", lookups, fh.dirtyMetadata.Load())
	}
	wantStored(t, r.fake, "final", 1, 1)
}

// A send stores the cut and its answer is lost, then the rename takes the name
// and the next send is refused. The renamed file may have the cut, so the
// handle keeps it.
func TestTruncateOfALostNameWhoseAnswerWasLost(t *testing.T) {
	r := newLostNameRun(t)
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	r.fake.afterCreate = func() error {
		r.fake.records["final"] = r.fake.records["tmp"]
		delete(r.fake.records, "tmp")
		return status.Error(codes.Unavailable, "the answer was lost")
	}
	r.truncate(1, 0, fuse.EIO)
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle dropped a cut the filer may have stored")
	}

	// The rename comes between the flush's attempts.
	r = newLostNameRun(t)
	fh = r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	r.fake.afterCreate = func() error { return status.Error(codes.Internal, "the answer was lost") }
	sleep := metadataFlushSleep
	t.Cleanup(func() { metadataFlushSleep = sleep })
	metadataFlushSleep = func(context.Context, time.Duration) {
		metadataFlushSleep = func(context.Context, time.Duration) {}
		r.rename("tmp", "final", 77)
	}
	r.truncate(1, 0, fuse.EIO)
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle dropped a cut the filer may have stored before the rename")
	}
	wantStored(t, r.fake, "final", 0, 0)
}

// What a handle still has to store is not lost with the truncate: it goes to
// the file once the event is here.
func TestTruncateOfALostNameKeepsAnUnstoredWrite(t *testing.T) {
	r := newLostNameRun(t)
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	writeUnstored(fh)
	event := r.renameOnFiler("tmp", "final", 77)
	time.AfterFunc(50*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, event) })
	r.truncate(1, 0, staleHandle)
	if code := r.wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("flush on close: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)

	// A write comes in after the handle was flushed for the truncate, and the
	// rename after that: the truncate stays with the write.
	r = newLostNameRun(t)
	fh = r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	writeUnstored(fh)
	r.fake.beforeCreate = func() {
		fh.pageWrites.Add(1)
		r.fake.beforeCreate = func() {
			r.fake.records["final"] = r.fake.records["tmp"]
			delete(r.fake.records, "tmp")
		}
	}
	r.truncate(1, 0, fuse.EIO)
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle has nothing left to store")
	}
}

// Another mount took the name of a file open for a while, and this one has not
// heard of it at an fsync or a close. These wait for the event and store what was
// written where the file is by then, or nowhere when it is gone.
func TestFlushOfANameAPeerTook(t *testing.T) {
	for _, tc := range []struct {
		what   string
		take   func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse
		stored string // where the file is afterwards
	}{
		{"rename", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return r.renameOnFiler("tmp", "final", 77) }, "final"},
		{"unlink", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return peerDelete(r.T, r.fake, "tmp") }, ""},
		{"rename over it", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			r.putNew()
			return r.renameOnFiler("new", "tmp", 77)
		}, ""},
	} {
		for _, call := range []string{"fsync", "close"} {
			t.Run(tc.what+", "+call, func(t *testing.T) {
				r := newLostNameRun(t)
				fh, flush := r.openForAWhile(call)
				event := tc.take(r)
				delivered := make(chan struct{})
				time.AfterFunc(50*time.Millisecond, func() {
					defer close(delivered)
					deliverPeerDelete(t, r.wfs, event)
				})
				if code := flush(); code != fuse.OK {
					t.Fatalf("%s: %v", call, code)
				}
				<-delivered
				if tc.stored != "" {
					if size := fh.GetEntry().GetEntry().Attributes.FileSize; size != 200 || fh.dirtyMetadata.Load() {
						t.Fatalf("the handle shows %d bytes, unstored changes %v; want 200 and none", size, fh.dirtyMetadata.Load())
					}
					wantStored(t, r.fake, tc.stored, 2, 0)
				}
				if tc.what == "rename over it" {
					wantStored(t, r.fake, "tmp", 2, 0)
					if inode := r.fake.stored("tmp").Attributes.Inode; inode != 43 {
						t.Fatalf("tmp has the file of inode %d, want the one renamed over it", inode)
					}
				} else if r.fake.stored("tmp") != nil {
					t.Fatal("tmp is back")
				}
			})
		}
	}
}

// An open with O_TRUNC has the filer empty the file at its name, so the file had
// the name then: a flush follows a rename that comes a moment later, too.
func TestFlushFollowsARenameRightAfterAnOpenWithTruncate(t *testing.T) {
	for what, open := range map[string]func(r *lostNameRun) FileHandleId{
		"open": func(r *lostNameRun) FileHandleId {
			id := r.open(1, os.O_WRONLY, fuse.OK)
			r.truncate(1, 0, fuse.OK)
			return id
		},
		// The kernel does not know yet that the file is there.
		"create": func(r *lostNameRun) FileHandleId {
			header, out := r.header(1), &fuse.CreateOut{}
			header.NodeId = 1
			if code := r.wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: header, Flags: uint32(os.O_WRONLY | os.O_CREATE | os.O_TRUNC), Mode: 0o644}, "tmp", out); code != fuse.OK {
				r.Fatalf("create: %v", code)
			}
			r.Cleanup(func() { r.wfs.ReleaseHandle(FileHandleId(out.Fh)) })
			return FileHandleId(out.Fh)
		},
	} {
		t.Run(what, func(t *testing.T) {
			r := newLostNameRun(t)
			id := open(r)
			writeUnstored(r.wfs.GetHandle(id))
			event, delivered := r.renameOnFiler("tmp", "final", 77), make(chan struct{})
			time.AfterFunc(50*time.Millisecond, func() {
				defer close(delivered)
				deliverPeerDelete(t, r.wfs, event)
			})
			code := r.wfs.Flush(nil, &fuse.FlushIn{InHeader: r.header(1), Fh: uint64(id)})
			<-delivered
			if code != fuse.OK {
				t.Fatalf("close: %v", code)
			}
			wantStored(t, r.fake, "final", 1, 0)
			if r.fake.stored("tmp") != nil {
				t.Fatal("tmp is back")
			}
		})
	}
}

// openForAWhile opens tmp for writing as if a while ago, leaves a write in the
// handle and returns the call that stores it.
func (r *lostNameRun) openForAWhile(call string) (*FileHandle, func() fuse.Status) {
	id := r.open(1, os.O_WRONLY, fuse.OK)
	fh := r.wfs.GetHandle(id)
	fh.openedToWrite.Store(time.Now().Add(-2 * lostNameWait).UnixNano())
	writeUnstored(fh)
	return fh, func() fuse.Status {
		if call == "close" {
			return r.wfs.Flush(nil, &fuse.FlushIn{InHeader: r.header(1), Fh: uint64(id)})
		}
		return r.wfs.Fsync(nil, &fuse.FsyncIn{InHeader: r.header(1), Fh: uint64(id)})
	}
}

// replaceOnFiler puts a file this mount does not know at tmp. It returns the
// event.
func (r *lostNameRun) replaceOnFiler() *filer_pb.SubscribeMetadataResponse {
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "unknown here", Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 43, FileSize: 100, Crtime: 2}})
	r.fake.mu.Unlock()
	return r.renameOnFiler("unknown here", "tmp", 77)
}

// The file moves on while the flush waits: it follows once more.
func TestFlushFollowsASecondRename(t *testing.T) {
	r := newLostNameRun(t)
	_, flush := r.openForAWhile("fsync")
	first := r.renameOnFiler("tmp", "next", 77)
	second := r.renameOnFiler("next", "final", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, first) })
	time.AfterFunc(80*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, second) })
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)
}

// The file comes back to the name another file took from it, then moves on:
// the name taken before does not end the wait.
func TestFlushFollowsTheFileBackToANameTakenBefore(t *testing.T) {
	r := newLostNameRun(t)
	fh, flush := r.openForAWhile("fsync")
	away := r.renameOnFiler("tmp", "final", 77)
	deliverPeerDelete(t, r.wfs, r.replaceOnFiler())
	deliverPeerDelete(t, r.wfs, away)
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	deliverPeerDelete(t, r.wfs, r.renameOnFiler("final", "tmp", 77))
	if name := fh.FullPath(); name != "/tmp" {
		t.Fatalf("the handle is at %s, want /tmp", name)
	}
	fh.dirtyMetadata.Store(true)
	on := r.renameOnFiler("tmp", "last", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, on) })
	if code := flush(); code != fuse.OK || r.fake.stored("last") == nil {
		t.Fatalf("fsync after the file moved on: %v", code)
	}
}

// A flush in parallel gives the handle's pages up while the fsync waits for the
// rename: a flush to the new name would find nothing left to store.
func TestFlushAfterTheWaitOfPagesGivenUpMeanwhile(t *testing.T) {
	r := newLostNameRun(t)
	fh, flush := r.openForAWhile("fsync")
	event := r.renameOnFiler("tmp", "final", 77)
	time.AfterFunc(50*time.Millisecond, func() {
		lock := r.wfs.fhLockTable.AcquireLock("test reset", fh.fh, util.ExclusiveLock)
		fh.givenUp.Add(1)
		fh.ResetDirtyPages()
		r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		deliverPeerDelete(t, r.wfs, event)
	})
	if code := flush(); code != fuse.EIO {
		t.Fatalf("fsync: %v, want %v", code, fuse.EIO)
	}
}

// The event of another client's chmod is here, the one of its rename is not. The
// first does not end the wait for the second.
func TestFlushFollowsARenameAfterAChmod(t *testing.T) {
	r := newLostNameRun(t)
	_, flush := r.openForAWhile("fsync")
	r.fake.mu.Lock()
	old := r.fake.resolve("tmp")
	changed := r.fake.resolve("tmp")
	changed.Attributes.FileMode = 0o640
	changed = r.fake.store(changed)
	r.fake.mu.Unlock()
	deliverPeerDelete(t, r.wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp, EventNotification: &filer_pb.EventNotification{
		OldEntry: old, NewEntry: changed, NewParentPath: "/", Signatures: []int32{77},
	}})
	away := r.renameOnFiler("tmp", "final", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, away) })
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)
	if mode := r.fake.stored("final").Attributes.FileMode; mode != 0o640 {
		t.Fatalf("final has mode %o, want the other client's 0640", mode)
	}
}

// The event of the file that took the name is here before the one of the
// rename away. The handle still goes where its file went, and from there on.
func TestFlushFollowsARenameHeardOfLate(t *testing.T) {
	r := newLostNameRun(t)
	fh, flush := r.openForAWhile("fsync")
	away := r.renameOnFiler("tmp", "final", 77)
	deliverPeerDelete(t, r.wfs, r.replaceOnFiler())
	deliverPeerDelete(t, r.wfs, away)
	if code := flush(); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	wantStored(t, r.fake, "final", 2, 0)
	wantStored(t, r.fake, "tmp", 1, 0)
	fh.dirtyMetadata.Store(true)
	on := r.renameOnFiler("final", "last", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, on) })
	if code := flush(); code != fuse.OK || r.fake.stored("last") == nil {
		t.Fatalf("fsync after the second rename: %v", code)
	}
}

// A hard-linked file loses the one name known here. The flush follows a rename.
// After a removal the file lives on under its other name, so the flush must not
// pass for one of a file that is gone.
func TestFlushOfALinkNameAPeerTook(t *testing.T) {
	for _, removed := range []bool{false, true} {
		r := newLostNameRun(t)
		r.fake.mu.Lock()
		for _, name := range []string{"other", "tmp"} {
			linked := r.fake.resolve("tmp")
			linked.Name, linked.HardLinkId, linked.HardLinkCounter = name, []byte("id of a hard link"), 2
			r.fake.store(linked)
		}
		r.fake.mu.Unlock()
		r.cache("tmp")
		_, flush := r.openForAWhile("fsync")
		var event *filer_pb.SubscribeMetadataResponse
		want, chunks, links := fuse.OK, 2, int32(2)
		if removed {
			event = peerDelete(t, r.fake, "tmp")
			want, chunks, links = fuse.EIO, 1, 1
		} else {
			event = r.renameOnFiler("tmp", "final", 77)
		}
		time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, event) })
		if code := flush(); code != want {
			t.Fatalf("fsync, name removed %v: %v, want %v", removed, code, want)
		}
		wantStored(t, r.fake, "other", chunks, links)
	}
}

// The other name of the file, not known here, moves over one a file was seen at
// before, and the known name goes. The flush waits for those events as well.
func TestFlushOfALinkThatMovedOverAFileSeenBefore(t *testing.T) {
	for _, call := range []string{"fsync", "close"} {
		r := newLostNameRun(t)
		r.fake.mu.Lock()
		for _, name := range []string{"other", "tmp"} {
			linked := r.fake.resolve("tmp")
			linked.Name, linked.HardLinkId, linked.HardLinkCounter = name, []byte("id of a hard link"), 2
			r.fake.store(linked)
		}
		r.fake.mu.Unlock()
		r.wfs.inodeToPath.InvalidateChildrenCache("/")
		r.wfs.inodeToPath.Lookup("/final", 1, false, false, 43, true)
		fh, flush := r.openForAWhile(call)
		events := []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("other", "final", 77), peerDelete(t, r.fake, "tmp")}
		time.AfterFunc(20*time.Millisecond, func() {
			for _, event := range events {
				deliverPeerDelete(t, r.wfs, event)
			}
		})
		if code := flush(); code != fuse.OK {
			t.Fatalf("%s: %v", call, code)
		}
		wantStored(t, r.fake, "final", 2, 1)
		// It moves on. The table has the other file at the name that this flush
		// is refused at, which does not say that the event has come.
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Chunks = append(e.Chunks, linkHandleChunk(3, 200))
			e.Attributes.FileSize = 300
		})
		fh.dirtyMetadata.Store(true)
		moved := r.renameOnFiler("final", "last", 77)
		time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, moved) })
		if code := flush(); code != fuse.OK {
			t.Fatalf("%s after the second rename: %v", call, code)
		}
		wantStored(t, r.fake, "last", 3, 1)
	}
}

// sends counts the creates and updates the filer got.
func (r *lostNameRun) sends() int {
	r.fake.mu.Lock()
	defer r.fake.mu.Unlock()
	return r.fake.creates + r.fake.updates
}

// Another client takes one name of a hard-linked file and renames the other, and
// a flush runs before the events are here. The handle must not go to the name
// that is gone from the filer as well: the flush would fail there, and the event
// of the rename would not find it.
func TestFlushOfALinkThatLostBothNames(t *testing.T) {
	remove := func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return peerDelete(r.T, r.fake, "other") }
	replace := func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
		r.putNew()
		return r.renameOnFiler("new", "other", 77)
	}
	for _, tc := range []struct {
		what  string
		names []string
		take  func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse
		flush bool // between the two changes
		lag   bool // the mount's filer has not applied the take
	}{
		{"removed", []string{"other", "tmp"}, remove, false, false},
		{"removed before a flush", []string{"other", "tmp"}, remove, true, false},
		{"replaced before a flush", []string{"other", "tmp"}, replace, true, false},
		{"removed, with a third name", []string{"other", "third", "tmp"}, remove, true, false},
		{"removed, behind a lagging filer", []string{"other", "tmp"}, remove, false, true},
	} {
		t.Run(tc.what, func(t *testing.T) {
			r := newLostNameRun(t)
			links := int32(len(tc.names))
			r.fake.mu.Lock()
			for _, name := range tc.names {
				linked := r.fake.resolve("tmp")
				linked.Name, linked.HardLinkId, linked.HardLinkCounter = name, []byte("id of a hard link"), links
				r.fake.store(linked)
			}
			r.fake.mu.Unlock()
			for _, name := range tc.names {
				r.cache(name)
				r.wfs.inodeToPath.Lookup(util.FullPath("/"+name), 1, false, true, r.inode, true)
			}
			fh, flush := r.openForAWhile("fsync")
			if tc.lag {
				owner := r.wfs.option.FilerAddresses[0]
				startFakeFiler(t, r.wfs, &laggingLinkFiler{hardLinkFiler: r.fake, stale: map[string]*filer_pb.Entry{"other": r.fake.stored("other")}})
				r.wfs.lockClient = cluster.NewLockClient(nil, r.wfs.option.FilerAddresses[0])
				r.wfs.lockClient.SetRing([]pb.ServerAddress{owner}, 1)
			}
			taken := tc.take(r)
			chunks := 2
			if tc.flush {
				if code := flush(); code != fuse.OK {
					t.Fatalf("the first fsync: %v", code)
				}
				chunks++
				fh.UpdateEntry(func(e *filer_pb.Entry) {
					e.Chunks = append(e.Chunks, linkHandleChunk(3, 200))
					e.Attributes.FileSize = 300
				})
				fh.dirtyMetadata.Store(true)
			}
			renamed := r.renameOnFiler("tmp", "final", 77)
			delivered := make(chan struct{})
			time.AfterFunc(20*time.Millisecond, func() {
				defer close(delivered)
				deliverPeerDelete(t, r.wfs, taken)
				deliverPeerDelete(t, r.wfs, renamed)
			})
			sent := r.sends()
			code := flush()
			<-delivered
			// Refused at tmp, then stored at final, where the link count changed.
			if sent = r.sends() - sent; code != fuse.OK || sent > 3 {
				t.Fatalf("fsync after the rename: %v with %d sends, want OK with 3", code, sent)
			}
			wantStored(t, r.fake, "final", chunks, links-1)
			names := r.wfs.inodeToPath.GetAllPaths(r.inode)
			if len(names) != len(tc.names)-1 || !slices.Contains(names, "/final") || slices.Contains(names, "/other") {
				t.Fatalf("the file has the names %v here", names)
			}
		})
	}
}

// laggingLinkFiler has not applied the owner's changes to the names in stale.
// It passes every other call to the owner.
type laggingLinkFiler struct {
	*hardLinkFiler
	stale map[string]*filer_pb.Entry
}

func (s *laggingLinkFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if entry := s.stale[r.Name]; entry != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
	}
	return s.hardLinkFiler.LookupDirectoryEntry(ctx, r)
}

// Controls: the flush fails as before, and at once unless an event may explain
// it. What was written stays in the handle.
func TestFlushThatHasNoEventToWaitFor(t *testing.T) {
	const atOnce = lostNameWait / 2
	for _, tc := range []struct {
		what    string
		prepare func(r *lostNameRun)
		waits   bool
	}{
		{"the event does not come", func(r *lostNameRun) { r.renameOnFiler("tmp", "final", 77) }, true},
		{"opened again a moment ago", func(r *lostNameRun) {
			r.open(2, os.O_WRONLY, fuse.OK)
			r.renameOnFiler("tmp", "final", 77)
		}, false},
		{"opened again while the filer stored it", func(r *lostNameRun) {
			fh, _ := r.wfs.fhMap.FindFileHandle(r.inode)
			var reopen func()
			reopen = func() {
				fh.openedToWrite.Store(time.Now().UnixNano())
				r.fake.beforeCreate = reopen // the truncate may store more than once
			}
			r.fake.beforeCreate = reopen
			r.truncate(1, 0, fuse.OK)
			r.fake.beforeCreate = nil
			writeUnstored(fh)
			r.renameOnFiler("tmp", "final", 77)
		}, false},
		{"opened again by a create a moment ago", func(r *lostNameRun) {
			r.create(2, 1, "tmp", fuse.OK)
			r.renameOnFiler("tmp", "final", 77)
		}, false},
		{"another file came to the name", func(r *lostNameRun) {
			event := r.replaceOnFiler()
			time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(r.T, r.wfs, event) })
		}, false},
		{"another client wrote to the file", func(r *lostNameRun) {
			r.fake.mu.Lock()
			defer r.fake.mu.Unlock()
			old := r.fake.resolve("tmp")
			r.fake.store(&filer_pb.Entry{Name: "tmp", Chunks: append(old.Chunks, linkHandleChunk(9, 100)), Attributes: old.Attributes})
		}, false},
	} {
		t.Run(tc.what, func(t *testing.T) {
			r := newLostNameRun(t)
			fh, flush := r.openForAWhile("fsync")
			tc.prepare(r)
			for range 2 {
				start := time.Now()
				if code := flush(); code != fuse.EIO {
					t.Fatalf("fsync: %v, want EIO", code)
				}
				if took := time.Since(start); tc.waits != (took > atOnce) || took > 3*lostNameWait {
					t.Fatalf("fsync took %v", took)
				}
				if !fh.dirtyMetadata.Load() {
					t.Fatal("the handle has nothing left to store")
				}
			}
		})
	}
}

// A filer that does not answer delays the failure by no more than the event may.
func TestAwaitTakenNameOfASilentFiler(t *testing.T) {
	r := newLostNameRun(t)
	fh, _ := r.openForAWhile("fsync")
	r.fake.onLookup(func(ctx context.Context, _ string) { <-ctx.Done() })
	start := time.Now()
	if r.wfs.awaitTakenName(fh, "/tmp") || time.Since(start) > 3*lostNameWait {
		t.Fatalf("the event came, or it took %v", time.Since(start))
	}
}

// The table shows the name moved late in the wait, and the event's change to
// the handle is held up: the wait still ends within lostNameWait.
func TestAwaitTakenNameOfAHeldUpEvent(t *testing.T) {
	r := newLostNameRun(t)
	fh, _ := r.openForAWhile("fsync")
	r.renameOnFiler("tmp", "final", 77)
	// The event of another open file waits for that handle's lock.
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o644, Crtime: 2}})
	r.fake.mu.Unlock()
	r.cache("other")
	header := r.header(2)
	header.NodeId = r.wfs.inodeToPath.Lookup("/other", 2, false, false, 43, true)
	out := &fuse.OpenOut{}
	if code := r.wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: header, Flags: uint32(os.O_RDONLY)}, out); code != fuse.OK {
		t.Fatalf("open other: %v", code)
	}
	other := r.wfs.GetHandle(FileHandleId(out.Fh))
	held := r.wfs.fhLockTable.AcquireLock("test", other.fh, util.ExclusiveLock)
	t.Cleanup(func() {
		r.wfs.fhLockTable.ReleaseLock(other.fh, held)
		r.wfs.metaCache.WaitForEntryInvalidations()
		r.wfs.ReleaseHandle(FileHandleId(out.Fh))
	})
	if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), peerDelete(t, r.fake, "other"), meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	moved := time.AfterFunc(lostNameWait*7/10, func() { r.wfs.inodeToPath.MovePath("/tmp", "/final", r.inode) })
	defer moved.Stop()
	start := time.Now()
	if r.wfs.awaitTakenName(fh, "/tmp") {
		t.Fatal("the event came")
	}
	if took := time.Since(start); took > lostNameWait*13/10 {
		t.Fatalf("the wait took %v", took)
	}
}

// The unstored write is an append, which goes through the filer. Another client
// took the name: the handle keeps the write for the file's new name.
func TestTruncateOfALostNameKeepsAnUnstoredAppend(t *testing.T) {
	for what, there := range map[string]*filer_pb.Entry{
		"no file":      nil,
		"another file": {Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: appendFileInode + 1}},
	} {
		t.Run(what, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, true)
			swap := func(entry *filer_pb.Entry) (was *filer_pb.Entry) {
				fake.mu.Lock()
				defer fake.mu.Unlock()
				was, fake.stored = fake.stored, entry
				return was
			}
			moved := swap(there)
			if code := wfs.doFlush(withFlushName(context.Background(), "/dir/file", nil), fh, 0, 0, false, metadataFlushTimeout); code != nameLost {
				t.Fatalf("flush before the truncate: %v", code)
			}
			swap(moved)
			if code := flushAppendHandle(wfs, fh); code != fuse.OK {
				t.Fatalf("flush on close: %v", code)
			}
			wantFileOfThreeRecords(t, fh, fake)
		})
	}
}

// An append goes to the filer in another way than what else a flush stores. It
// says as well that the file is at the name since the open: the next one waits
// for the event of a rename.
func TestAppendFollowsARenameAfterTheOpen(t *testing.T) {
	for _, tc := range []struct {
		what    string
		opened  func(fh *FileHandle)
		follows bool
	}{
		{"opened before the append", func(*FileHandle) {}, true},
		{"opened again since", func(fh *FileHandle) { fh.openedToWrite.Store(time.Now().UnixNano()) }, false},
	} {
		t.Run(tc.what, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, true)
			fh.openedToWrite.Store(time.Now().UnixNano())
			fake.afterAppend = func() { tc.opened(fh) }
			if code := flushAppendHandle(wfs, fh); code != fuse.OK {
				t.Fatalf("flush of the first append: %v", code)
			}
			writeRecordAt(t, fh, int64(fh.GetEntry().GetEntry().Attributes.FileSize), laterRecord)

			// Another client renames the file, and the event comes after this one
			// has found nothing at the name.
			fake.mu.Lock()
			file := fake.stored
			fake.stored = nil
			fake.mu.Unlock()
			if !tc.follows {
				if code := flushAppendHandle(wfs, fh); code != fuse.EIO {
					t.Fatalf("flush right after an open that may have been meant for another file: %v, want EIO", code)
				}
				return
			}
			told := make(chan struct{})
			fake.afterLookup = func() {
				go func() {
					defer close(told)
					fake.mu.Lock()
					fake.stored = proto.Clone(file).(*filer_pb.Entry)
					fake.stored.Name = "moved"
					event := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 6000, EventNotification: &filer_pb.EventNotification{
						OldEntry: file, NewEntry: proto.Clone(fake.stored).(*filer_pb.Entry), NewParentPath: "/dir", Signatures: []int32{77},
					}}
					fake.mu.Unlock()
					deliverPeerDelete(t, wfs, event)
				}()
			}
			code := flushAppendHandle(wfs, fh)
			select {
			case <-told:
			case <-time.After(5 * time.Second):
				t.Fatalf("flush after the rename: %v, without a look at the name", code)
			}
			if code != fuse.OK || fake.lastAppend.EntryName != "moved" {
				t.Fatalf("flush after the rename: %v, the last append went to %s; want OK and moved", code, fake.lastAppend.EntryName)
			}
			if n := len(fake.entry().Chunks); n != 4 {
				t.Fatalf("%d records are stored, want 4", n)
			}
		})
	}
}

// The caller looks the path up as soon as it is told to: not before the names
// have moved here.
func TestLostNameWaitsForTheTable(t *testing.T) {
	for _, call := range []string{"truncate", "open", "open after an unlink"} {
		t.Run(call, func(t *testing.T) {
			r := newLostNameRun(t)
			fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
			var event *filer_pb.SubscribeMetadataResponse
			if call == "open after an unlink" {
				event = peerDelete(t, r.fake, "tmp")
				event.EventNotification.OldEntry.Attributes.Inode = 0 // stored without a number
			} else {
				event = r.renameOnFiler("tmp", "final", 77)
			}
			done := make(chan struct{})
			told := func(ask func()) {
				defer close(done)
				ask()
			}
			if call == "truncate" {
				go told(func() { r.truncate(1, 0, staleHandle) })
				time.Sleep(50 * time.Millisecond)
			}
			lock := r.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock) // the event waits for it
			if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			if call != "truncate" {
				for !r.wfs.inodeToPath.LostNameSince(r.inode, "/tmp", time.Time{}) {
					time.Sleep(time.Millisecond)
				}
				go told(func() { r.open(2, os.O_WRONLY, staleHandle) })
			}
			select {
			case <-done:
				t.Error("told to look the path up while it leads to the same file")
			case <-time.After(50 * time.Millisecond):
			}
			r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
			<-done
			if _, found := r.wfs.inodeToPath.GetInode("/tmp"); found {
				t.Error("the path still leads to the file")
			}
			if call == "open" {
				r.open(2, os.O_WRONLY, fuse.OK) // told once: a reopen through /proc
			}
		})
	}
}

// The event does not come. The path is looked up again all the same: in a
// directory that is not cached the filer tells what it leads to.
func TestTruncateOfALostNameWithoutTheEvent(t *testing.T) {
	r := newLostNameRun(t)
	r.renameOnFiler("tmp", "final", 77)
	r.open(1, os.O_WRONLY, fuse.OK)
	r.truncate(1, 0, staleHandle)
	wantStored(t, r.fake, "final", 1, 0)
}

// A thread that comes back without a lookup has no path to look up: it reopens
// a file it has open, through /proc. One in another pid namespace cannot be
// told, and waits until no open by the old name can be on its way.
func TestReopenOfARenamedFileThroughProc(t *testing.T) {
	r := newLostNameRun(t)
	r.rename("tmp", "final", 77)
	r.open(1, os.O_WRONLY, staleHandle)
	r.open(1, os.O_WRONLY, fuse.OK)
	r.open(0, os.O_WRONLY, staleHandle)
	r.open(0, os.O_WRONLY, staleHandle)
	lost := r.wfs.inodeToPath.lostNames[r.inode]
	lost.at = lost.at.Add(-2 * lostNameWait)
	r.wfs.inodeToPath.lostNames[r.inode] = lost
	r.open(0, os.O_WRONLY, fuse.OK)

	// Told by a truncate that waited for the event.
	r = newLostNameRun(t)
	event := r.renameOnFiler("tmp", "final", 77)
	time.AfterFunc(20*time.Millisecond, func() { deliverPeerDelete(t, r.wfs, event) })
	r.truncate(1, 0, staleHandle)
	r.open(1, os.O_WRONLY, fuse.OK)
}

// create makes name in the directory dir.
func (r *lostNameRun) create(pid uint32, dir uint64, name string, want fuse.Status) {
	r.Helper()
	header := r.header(pid)
	header.NodeId = dir
	out := &fuse.CreateOut{}
	if code := r.wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: header, Flags: uint32(os.O_WRONLY | os.O_CREATE), Mode: 0o644}, name, out); code != want {
		r.Fatalf("create of %s by thread %d: %v, want %v", name, pid, code, want)
	}
	if want == fuse.OK {
		r.Cleanup(func() {
			// Nobody waits for the kernel to be told of a file that was never
			// stored, and recordKernelDrops is about to end.
			if r.wfs.fuseServer != nil {
				r.wfs.fuseServer = nil
			}
			r.wfs.ReleaseHandle(FileHandleId(out.Fh))
		})
	}
}

// Another mount renames the directory dir to dir.old. A walk that had come to
// it by the old name goes on in it, and finds or makes files of dir.old. The
// thread is told to look its path up again, once: if it comes back, the
// directory is its current one. One in another pid namespace is told once for
// each name.
func TestPeerRenamesTheDirectoryOfAFile(t *testing.T) {
	r := newLostNameRun(t)
	dropped := recordKernelDrops(t, r.wfs)
	table := r.wfs.inodeToPath
	dir := table.Lookup("/dir", 1, true, false, 50, true)
	table.MovePath("/tmp", "/dir/tmp", 0)
	attributes := &filer_pb.FuseAttributes{Inode: dir, FileMode: uint32(os.ModeDir | 0o777), Crtime: 1}
	deliverPeerDelete(t, r.wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: attributes},
		NewEntry: &filer_pb.Entry{Name: "dir.old", IsDirectory: true, Attributes: attributes}, NewParentPath: "/", Signatures: []int32{77},
	}})
	if !slices.Contains(dropped(), "dir") {
		t.Fatalf("kernel lookups dropped: %v, want dir", dropped())
	}
	table.MovePath("/dir/tmp", "/dir.old/tmp", 0)
	for _, pid := range []uint32{1, 0} {
		r.open(pid, os.O_WRONLY, staleHandle)
		r.open(pid, os.O_WRONLY, fuse.OK)
	}
	r.truncate(2, 0, staleHandle)
	r.create(2, dir, "a", fuse.OK)
	r.create(3, dir, "b", staleHandle)
	r.create(3, dir, "b", fuse.OK)
	r.create(0, dir, "c", staleHandle)
	r.create(0, dir, "c", fuse.OK)

	// Both names are new to the thread, and it is told once.
	table.LoseName(dir, r.inode)
	r.open(4, os.O_WRONLY, staleHandle)
	table.Lookup("/dir.old/tmp", 1, false, false, 42, true)
	r.open(4, os.O_WRONLY, fuse.OK)
}

// The kernel looks the file up while the event waits for a handle. That lookup
// still finds it by the name it is about to lose, so it settles nothing.
func TestLookupBeforeThePeersEventIsApplied(t *testing.T) {
	for _, tc := range []struct {
		what, looked string
		take         func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse
	}{
		{"rename", "/tmp", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return r.renameOnFiler("tmp", "final", 77) }},
		{"unlink", "/tmp", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return peerDelete(r.T, r.fake, "tmp") }},
		{"unlink of one of two names", "/final", func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			linkInRoot(r.T, r.wfs, r.inode, "final")
			return peerDelete(r.T, r.fake, "tmp")
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			r := newLostNameRun(t)
			fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
			event := tc.take(r)
			lock := r.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
			if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			for !r.wfs.inodeToPath.LostNameSince(r.inode, "/tmp", time.Time{}) {
				time.Sleep(time.Millisecond)
			}
			r.wfs.inodeToPath.Lookup(util.FullPath(tc.looked), 1, false, false, 42, true)
			r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
			r.wfs.metaCache.WaitForEntryInvalidations()
			r.truncate(1, 0, staleHandle)
		})
	}
}

// The kernel follows a rename made on this mount itself. An NFS server opens
// files by their handles.
func TestLostNameIsAnotherClients(t *testing.T) {
	r := newLostNameRun(t)
	dropped := recordKernelDrops(t, r.wfs)
	r.rename("tmp", "final", r.wfs.signature)
	if names := dropped(); len(names) != 0 {
		t.Fatalf("kernel lookups dropped after this mount's own rename: %v", names)
	}
	r.open(1, os.O_WRONLY, fuse.OK)

	// Another client that writes to the file takes no name from it.
	r = newLostNameRun(t)
	r.fake.mu.Lock()
	old := r.fake.resolve("tmp")
	written := r.fake.store(&filer_pb.Entry{Name: "tmp", Chunks: append(old.Chunks, linkHandleChunk(2, 100)), Attributes: old.Attributes})
	r.fake.mu.Unlock()
	deliverPeerDelete(t, r.wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: r.fake.stamp, EventNotification: &filer_pb.EventNotification{
		OldEntry: old, NewEntry: written, NewParentPath: "/", Signatures: []int32{77},
	}})
	r.open(1, os.O_WRONLY, fuse.OK)

	r = newLostNameRun(t)
	r.wfs.exportedHandles = newExportedHandlesForTest(&fakeKv{values: map[string][]byte{}}, 1, time.Minute)
	dir := r.wfs.inodeToPath.Lookup("/dir", 1, true, false, 50, true)
	r.rename("tmp", "final", 77)
	r.wfs.inodeToPath.LoseName(dir)
	r.open(1, os.O_WRONLY, fuse.OK)
	if header := r.header(1); r.wfs.resolvedLostDir(&fuse.InHeader{NodeId: dir, Caller: header.Caller}, "a") {
		t.Fatal("told to look the directory up again")
	}
}

// A removed name of a hard-linked file, and one another file was renamed over.
func TestPeerTakesANameOfAHardLink(t *testing.T) {
	for _, tc := range []struct {
		what string
		take func(r *lostNameRun)
	}{
		{"unlink", func(r *lostNameRun) { peerUnlink(r.T, r.wfs, r.fake, "tmp") }},
		{"rename over it", func(r *lostNameRun) {
			r.putNew()
			r.rename("new", "tmp", 77)
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			r := newLostNameRun(t)
			linkInRoot(t, r.wfs, r.inode, "final")
			tc.take(r)
			r.open(1, os.O_WRONLY, staleHandle)
			r.open(2, os.O_WRONLY, staleHandle)
			r.wfs.inodeToPath.Lookup("/final", 1, false, true, 42, true)
			r.open(1, os.O_WRONLY, fuse.OK)
		})
	}

	// A flush finds the name gone before the event comes.
	r := newLostNameRun(t)
	linkInRoot(t, r.wfs, r.inode, "final")
	fh := r.wfs.GetHandle(r.open(1, os.O_WRONLY, fuse.OK))
	peerDelete(t, r.fake, "tmp")
	if code := appendAndFlush(t, r.wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	r.open(1, os.O_WRONLY, staleHandle)
	r.open(1, os.O_WRONLY, fuse.OK)
}

// The file is known here by another number than it is stored with, as when that
// one was taken.
func TestPeerTakesTheNameOfARenumberedFile(t *testing.T) {
	r := newLostNameRun(t)
	event := r.renameOnFiler("tmp", "final", 77)
	event.EventNotification.OldEntry.Attributes.Inode = 4242
	deliverPeerDelete(t, r.wfs, event)
	r.open(1, os.O_WRONLY, staleHandle)

	r = newLostNameRun(t)
	linkInRoot(t, r.wfs, r.inode, "final")
	event = peerDelete(t, r.fake, "tmp")
	event.EventNotification.OldEntry.Attributes.Inode = 4242
	deliverPeerDelete(t, r.wfs, event)
	r.open(1, os.O_WRONLY, staleHandle)
}

// The event comes after a new file was made at the name here. The kernel is not
// told to look that one up again.
func TestLateEventLeavesTheNewFileAlone(t *testing.T) {
	for _, linked := range []bool{false, true} {
		for what, take := range map[string]func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse{
			"delete": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return peerDelete(r.T, r.fake, "tmp") },
			"rename": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse { return r.renameOnFiler("tmp", "tmp.2", 77) },
		} {
			t.Run(fmt.Sprintf("%s, linked %v", what, linked), func(t *testing.T) {
				r := newLostNameRun(t)
				if linked {
					linkInRoot(t, r.wfs, r.inode, "final")
				}
				event := take(r)
				r.wfs.inodeToPath.InvalidateChildrenCache("/")
				r.wfs.inodeToPath.RemovePathOf(r.inode, "/tmp")
				r.create(1, 1, "tmp", fuse.OK)
				r.inode, _ = r.wfs.inodeToPath.GetInode("/tmp")
				deliverPeerDelete(t, r.wfs, event)
				if r.wfs.resolvedLostName(&fuse.InHeader{NodeId: r.inode, Caller: fuse.Caller{Pid: 1}}) {
					t.Fatal("told to look the new file up again")
				}
			})
		}
	}
}

// Another mount removed a name, and a request here finds that out before the
// event comes. An open that was on its way by that name does not reach the file
// by the one it has left. A thread told so is not told twice.
func TestNameFoundGoneAheadOfTheEvent(t *testing.T) {
	for _, tc := range []struct {
		what string
		find func(r *lostNameRun)
	}{
		{"open for writing", func(r *lostNameRun) { r.open(1, os.O_WRONLY, staleHandle) }},
		{"open for reading", func(r *lostNameRun) {
			r.wfs.inodeToPath.InvalidateChildrenCache("/")
			r.open(2, os.O_RDONLY, staleHandle)
			r.open(1, os.O_WRONLY, staleHandle)
		}},
		{"create", func(r *lostNameRun) {
			r.wfs.inodeToPath.InvalidateChildrenCache("/")
			r.create(2, 1, "tmp", fuse.OK)
			r.open(1, os.O_WRONLY, staleHandle)
		}},
		{"link", func(r *lostNameRun) {
			in := &fuse.LinkIn{InHeader: r.header(2), Oldnodeid: r.inode}
			in.NodeId = 1
			if code := r.wfs.Link(make(chan struct{}), in, "third", &fuse.EntryOut{}); code != staleHandle {
				r.Fatalf("link: %v", code)
			}
			r.open(1, os.O_WRONLY, staleHandle)
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			r := newLostNameRun(t)
			linkInRoot(t, r.wfs, r.inode, "final")
			peerDelete(t, r.fake, "tmp")
			tc.find(r)
			r.open(3, os.O_WRONLY, staleHandle)
			r.open(1, os.O_WRONLY, fuse.OK)
			r.open(3, os.O_WRONLY, fuse.OK)
			wantStored(t, r.fake, "final", 1, 1)
		})
	}
}

// The event of another mount's rename is applied while an open by the old name
// is under way, and a handle opened since at the new name keeps the file: the
// open is told to look the name up again and leaves no handle.
func TestOpenWhileAPeerRenameOntoANameOpenedSinceIsApplied(t *testing.T) {
	r := newLostNameRun(t)
	r.fake.mu.Lock()
	r.fake.records["tmp"].Attributes.FileMode = 0o644
	r.fake.mu.Unlock()
	r.cache("tmp")
	event := r.renameOnFiler("tmp", "final", 77)
	r.wfs.inodeToPath.Lookup("/final", 1, false, false, 43, true)
	target, _, _, _ := r.wfs.fhMap.AcquireFileHandle(r.wfs, 43, r.fake.stored("final"), r.fake.stamp, 0)
	target.RememberPath("/final")
	t.Cleanup(func() { r.wfs.ReleaseHandle(target.fh) })
	oldLookup := lookupSupplementaryGroupIDs
	lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
		deliverPeerDelete(t, r.wfs, event)
		return nil, nil
	}
	clearSupplementaryGroupCache()
	t.Cleanup(func() {
		lookupSupplementaryGroupIDs = oldLookup
		clearSupplementaryGroupCache()
	})
	header := r.header(1)
	header.Owner = fuse.Owner{Uid: 2000, Gid: 2000}
	if code := r.wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: header}, &fuse.OpenOut{}); code != staleHandle {
		t.Fatalf("open: %v, want %v", code, staleHandle)
	}
	if _, open := r.wfs.fhMap.FindFileHandle(r.inode); open {
		t.Fatal("the refused open left a handle")
	}
	if got := target.FullPath(); got != "/final" || target.isDeleted {
		t.Fatalf("the handle at the new name publishes at %q, marked deleted %v", got, target.isDeleted)
	}
}

// What was noted goes once it can matter no more.
func TestLostNamesAreForgotten(t *testing.T) {
	table := NewInodeToPath("/", 0)
	a := table.Lookup("/a", 1, false, false, 0, true)
	b := table.Lookup("/b", 1, false, false, 0, true)
	c := table.Lookup("/c", 1, false, false, 0, true)
	table.LoseName(a, b)
	table.Forget(b, 1, nil, nil)
	if len(table.lostNames) != 1 {
		t.Fatalf("%d inodes noted, want only /a's", len(table.lostNames))
	}
	table.lostNames[a] = lostName{at: time.Now().Add(-2 * lostNameWait)}
	table.lostNamesSwept = time.Time{}
	table.LoseName(c)
	if _, noted := table.lostNames[c]; !noted || len(table.lostNames) != 1 {
		t.Fatalf("noted %v, want only /c's inode %d", table.lostNames, c)
	}

	// It had lost /c before, not since. Then it goes by another name, and is
	// looked up by that one.
	if table.LostNameSince(c, "/c", time.Now().Add(time.Second)) {
		t.Fatal("/c lost since a time to come")
	}
	table.MovePath("/c", "/d", 0)
	table.Lookup("/d", 1, false, false, 0, true)
	if !table.LostNameSince(c, "/c", time.Now()) {
		t.Fatal("/c is still the file's")
	}
}

// A truncate undone because the file lost its name leaves the handle with what
// the kernel may still read of the longer file.
func TestFormerContentAfterAnUndoneTruncate(t *testing.T) {
	r := newLostNameRun(t)
	fh := r.wfs.GetHandle(r.open(1, syscall.O_RDWR, fuse.OK))
	former := &formerContent{size: 300000}
	fh.former.Store(former)
	fh.kernelSize.Store(former.size + 1)
	r.renameOnFiler("tmp", "final", 77)
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: r.header(1), Valid: fuse.FATTR_SIZE}}
	if code := r.wfs.setAttr(make(chan struct{}), in, &fuse.AttrOut{}, "/tmp"); code != nameLost {
		t.Fatalf("truncate of a name the file lost: %v", code)
	}
	if got, told := fh.former.Load(), fh.kernelSize.Load(); got != former || told != kernelSizeUnsure {
		t.Fatalf("former content %p, kernel size %d, want %p, %d", got, told, former, kernelSizeUnsure)
	}
}
