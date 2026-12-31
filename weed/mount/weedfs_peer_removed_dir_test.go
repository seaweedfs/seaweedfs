//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// removedDirTest is a mount whose kernel has looked up the directory /sub and the
// file /file, and whose filer another client uses as well.
type removedDirTest struct {
	*testing.T
	wfs       *WFS
	srv       *hardLinkFiler
	sub, file uint64
}

func newRemovedDirTest(t *testing.T, cached bool) *removedDirTest {
	t.Helper()
	r := &removedDirTest{T: t, wfs: newInvalidateTestWFS(t)}
	r.srv = &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	r.srv.records["sub"] = removedDirEntryOf(5)
	r.srv.records["file"] = &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 5, Crtime: 5, Inode: 43}}
	r.wfs.dhMap = NewDirectoryHandleToInode()
	r.wfs.metaCache.SetRemovedDirFn(r.wfs.noteRemovedDir)
	r.wfs.inodeToPath.onDirectoryFound = r.wfs.foundDirAgain
	startFakeFiler(t, r.wfs, r.srv)
	if cached {
		for _, entry := range r.srv.records {
			if err := r.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), 0); err != nil {
				t.Fatal(err)
			}
		}
		r.wfs.inodeToPath.MarkChildrenCached("/")
	}
	r.srv.records[""] = &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755)}} // the root
	r.sub, r.file = r.lookup("sub"), r.lookup("file")
	return r
}

func removedDirEntryOf(mtime int64) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "sub", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{
		FileMode: uint32(os.ModeDir | 0o750), Uid: 2000, Mtime: mtime, Crtime: mtime, Inode: 42,
	}}
}

func (r *removedDirTest) lookup(name string) uint64 {
	r.Helper()
	var out fuse.EntryOut
	if code := r.wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, &out); code != fuse.OK {
		r.Fatalf("lookup of %s: %v", name, code)
	}
	return out.NodeId
}

// list returns the inode of /sub in a reply from an open listing of the root,
// which has read the directory stored with the number there.
func (r *removedDirTest) list(number uint64) uint64 {
	r.Helper()
	read := removedDirEntryOf(9)
	read.Attributes.Inode = number
	dhid, dh := r.wfs.AcquireDirectoryHandle()
	defer r.wfs.ReleaseDirectoryHandle(dhid)
	dh.entryStream = append(dh.entryStream, filer.FromPbEntry("/", read), &filer.Entry{FullPath: "/z"})
	sink := &benchSink{plus: true, takesRef: true, sinkLimit: 1}
	in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: uint64(dhid), Offset: directoryStreamBaseOffset, Size: 4096}
	if code := r.wfs.doReadDirectory(context.Background(), in, sink, true); code != fuse.OK || sink.count != 1 {
		r.Fatalf("listing: %v, %d entries", code, sink.count)
	}
	return sink.inodes[0]
}

func (r *removedDirTest) open() (fh uint64) {
	r.Helper()
	var out fuse.OpenOut
	if code := r.wfs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: r.sub}}, &out); code != fuse.OK {
		r.Fatalf("opendir: %v", code)
	}
	return out.Fh
}

func (r *removedDirTest) stat() (fuse.Attr, fuse.Status) {
	var out fuse.AttrOut
	code := r.wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: r.sub}}, &out)
	return out.Attr, code
}

// store gives the filer an entry for the name.
func (r *removedDirTest) store(name string, entry *filer_pb.Entry) {
	entry = proto.Clone(entry).(*filer_pb.Entry)
	entry.Name = name
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	r.srv.records[name] = entry
}

// removeOnFiler takes /sub off the filer, and tell delivers the event of a change.
func (r *removedDirTest) removeOnFiler() {
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	delete(r.srv.records, "sub")
}

func (r *removedDirTest) tell(change *filer_pb.EventNotification) {
	r.apply(change)
	r.wfs.metaCache.WaitForEntryInvalidations()
}

func (r *removedDirTest) apply(change *filer_pb.EventNotification) {
	if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: time.Now().UnixNano(), EventNotification: change,
	}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		r.Error(err)
	}
}

func (r *removedDirTest) remove() {
	r.removeOnFiler()
	r.tell(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), DeleteChunks: true})
}

// Two clients run rm -rf on the same tree. One removes a directory that the other
// has open, and goes through by its descriptor: before the unlink of each name the
// kernel asks for the attributes of the directory. The answer cannot be ESTALE,
// which rm reports, and leaves the directories above it for.
func TestProgramGoesOnInADirectoryAnotherClientRemoved(t *testing.T) {
	for _, cached := range []bool{true, false} {
		for _, tc := range []struct {
			name string
			call func(r *removedDirTest, in fuse.InHeader) fuse.Status
			want fuse.Status
		}{
			{"lookup", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Lookup(nil, &in, "f", &fuse.EntryOut{})
			}, fuse.ENOENT},
			{"unlink", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Unlink(nil, &in, "f")
			}, fuse.OK},
			// What is made in a removed directory fails, or the filer would make
			// the directory again.
			{"create", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				code := r.wfs.Create(nil, &fuse.CreateIn{InHeader: in, Mode: 0o644}, "f", &fuse.CreateOut{})
				if code == fuse.Status(syscall.ESTALE) { // the kernel tries once more
					code = r.wfs.Create(nil, &fuse.CreateIn{InHeader: in, Mode: 0o644}, "f", &fuse.CreateOut{})
				}
				return code
			}, fuse.ENOENT},
			{"mknod", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Mknod(nil, &fuse.MknodIn{InHeader: in, Mode: fuse.S_IFREG | 0o644}, "f", &fuse.EntryOut{})
			}, fuse.ENOENT},
			{"mkdir", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in, Mode: 0o755}, "d", &fuse.EntryOut{})
			}, fuse.ENOENT},
			{"symlink", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Symlink(nil, &in, "f", "l", &fuse.EntryOut{})
			}, fuse.ENOENT},
			{"link", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				return r.wfs.Link(nil, &fuse.LinkIn{InHeader: in, Oldnodeid: r.file}, "l", &fuse.EntryOut{})
			}, fuse.ENOENT},
			{"rename into it", func(r *removedDirTest, in fuse.InHeader) fuse.Status {
				in.NodeId = 1
				return r.wfs.Rename(nil, &fuse.RenameIn{InHeader: in, Newdir: r.sub}, "file", "g")
			}, fuse.ENOENT},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newRemovedDirTest(t, cached)
				r.srv.beforeRename = func() { t.Error("the filer was asked to rename") }
				r.open()
				r.remove()

				attr, code := r.stat()
				if code != fuse.OK {
					t.Fatalf("stat of the open directory: %v", code)
				}
				if attr.Nlink != 0 || attr.Mode&0o177777 != syscall.S_IFDIR|0o750 || attr.Uid != 1000 || attr.Mtime != 5 {
					t.Errorf("attributes %+v", attr)
				}
				if code := tc.call(r, fuse.InHeader{NodeId: r.sub}); code != tc.want {
					t.Errorf("%s = %v, want %v", tc.name, code, tc.want)
				}
				r.srv.mu.Lock()
				defer r.srv.mu.Unlock()
				if r.srv.creates+r.srv.links != 0 {
					t.Errorf("%s made something on the filer", tc.name)
				}
			})
		}
	}
}

// Whether the directory is there again can be unknown: a name made then could
// make the removed one again.
func TestNoNameIsMadeInARemovedDirectoryTheFilerCannotLookUp(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	r.srv.mu.Lock()
	r.srv.deleted, r.srv.failName, r.srv.failLookups = true, "sub", 1000
	r.srv.mu.Unlock()
	in := fuse.InHeader{NodeId: r.sub}
	for name, code := range map[string]fuse.Status{
		"mkdir":   r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in, Mode: 0o755}, "d", &fuse.EntryOut{}),
		"symlink": r.wfs.Symlink(nil, &in, "f", "l", &fuse.EntryOut{}),
		"link":    r.wfs.Link(nil, &fuse.LinkIn{InHeader: in, Oldnodeid: r.file}, "l", &fuse.EntryOut{}),
		"rename":  r.wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: r.sub}, "file", "g"),
	} {
		if code != fuse.EIO {
			t.Errorf("%s = %v, want EIO", name, code)
		}
	}
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	if r.srv.creates+r.srv.links != 0 {
		t.Error("something was made on the filer")
	}
}

// A file can have the name of the removed directory. The filer would make names
// below it.
func TestNoNameIsMadeInARemovedDirectoryWhoseNameAFileHas(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	r.srv.mu.Lock()
	r.srv.records["sub"] = &filer_pb.Entry{Name: "sub", Attributes: &filer_pb.FuseAttributes{FileMode: 0o777, Mtime: 9, Crtime: 9, Inode: 77}}
	r.srv.mu.Unlock()
	in := fuse.InHeader{NodeId: r.sub}
	r.wfs.Create(nil, &fuse.CreateIn{InHeader: in, Mode: 0o644}, "f", &fuse.CreateOut{}) // ESTALE: the kernel tries once more
	for name, code := range map[string]fuse.Status{
		"mkdir":   r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in, Mode: 0o755}, "d", &fuse.EntryOut{}),
		"symlink": r.wfs.Symlink(nil, &in, "f", "l", &fuse.EntryOut{}),
		"link":    r.wfs.Link(nil, &fuse.LinkIn{InHeader: in, Oldnodeid: r.file}, "l", &fuse.EntryOut{}),
		"rename":  r.wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: r.sub}, "file", "g"),
		"mknod":   r.wfs.Mknod(nil, &fuse.MknodIn{InHeader: in, Mode: fuse.S_IFREG | 0o644}, "f", &fuse.EntryOut{}),
		"create":  r.wfs.Create(nil, &fuse.CreateIn{InHeader: in, Mode: 0o644}, "f", &fuse.CreateOut{}),
	} {
		if code != fuse.ENOENT {
			t.Errorf("%s = %v, want ENOENT", name, code)
		}
	}
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	if r.srv.creates+r.srv.links != 0 {
		t.Error("something was made on the filer")
	}
}

// Only a program that has the directory open is told of the removed one. A call by
// path is to find what the name is now.
func TestDirectoryAnotherClientRemovedIsResolvedAgainByPath(t *testing.T) {
	gone := fuse.ENOENT
	if runtime.GOOS == "linux" {
		gone = fuse.Status(syscall.ESTALE)
	}
	r := newRemovedDirTest(t, true)
	fh := r.open()
	r.remove()
	if _, code := r.stat(); code != fuse.OK {
		t.Errorf("stat with the directory open: %v", code)
	}
	r.wfs.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: r.sub}, Fh: fh})
	if _, code := r.stat(); code != gone {
		t.Errorf("stat after the close = %v, want %v", code, gone)
	}
}

// Without a cached listing the filer says that the directory is gone, which can be
// before the event of its removal comes.
func TestStatOfAnOpenDirectoryWaitsForTheEventOfItsRemoval(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.removeOnFiler()
	told := make(chan struct{})
	time.AfterFunc(100*time.Millisecond, func() {
		defer close(told)
		r.remove()
	})
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat before the event: %v, %d links", code, attr.Nlink)
	}
	<-told
}

// The filer can answer a lookup before the removal, and the answer enter the
// inode here after its event.
func TestDirectoryLookedUpBeforeTheEventOfItsRemovalIsARemovedOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.wfs.Forget(r.sub, 1)
	r.remove()
	r.sub = r.wfs.inodeToPath.Lookup("/sub", 5, true, false, 42, true)
	r.open()
	start := time.Now()
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || time.Since(start) > lostNameWait/2 {
		t.Errorf("stat: %v, %d links after %v", code, attr.Nlink, time.Since(start))
	}
	if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: r.sub}, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.ENOENT {
		t.Errorf("mkdir in it: %v", code)
	}
}

// That answer can also come while the event is under way: the directory is noted as
// removed, and what the lookup tells of its number is dropped after that.
func TestDirectoryLookedUpAsTheEventOfItsRemovalCameIsARemovedOne(t *testing.T) {
	lookup := func(r *removedDirTest) uint64 {
		return r.wfs.inodeToPath.Lookup("/sub", 5, true, false, 42, true)
	}
	byHandle := func(r *removedDirTest) uint64 {
		r.wfs.inodeToPath.LookupHandle("/sub", 42, true, 0, 0)
		return 42
	}
	for name, tc := range map[string]struct {
		find  func(r *removedDirTest) uint64
		known bool
	}{
		"looked up again":               {lookup, true},
		"looked up first":               {lookup, false},
		"looked up again by its handle": {byHandle, true},
		"looked up first by its handle": {byHandle, false},
	} {
		r := newRemovedDirTest(t, false)
		if r.sub != 42 {
			t.Fatalf("inode %d", r.sub)
		}
		mtime := uint64(5)
		if !tc.known {
			r.wfs.Forget(r.sub, 1)
		}
		r.removeOnFiler()
		r.wfs.noteRemovedDir("/sub", removedDirEntryOf(5), time.Now().UnixNano())
		if tc.known {
			// a program changed it by its descriptor
			r.wfs.rememberRemovedDir(r.sub, removedDirEntryOf(7))
			mtime = 7
		}
		r.sub = tc.find(r)
		r.wfs.inodeToPath.ForgetFileInode("/sub", 42)
		r.open()
		start := time.Now()
		if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != mtime || time.Since(start) > lostNameWait/2 {
			t.Errorf("%s: stat: %v, %d links, mtime %d after %v", name, code, attr.Nlink, attr.Mtime, time.Since(start))
		}
	}
}

// So many directories can be removed before that answer comes that the name is not
// noted any more.
func TestDirectoryLookedUpAfterManyRemovalsIsARemovedOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	for n := range maxRemovedNames {
		r.wfs.noteRemovedDir(util.FullPath(fmt.Sprintf("/other%d", n)), removedDirEntryOf(5), time.Now().UnixNano())
	}
	if r.wfs.inodeToPath.removedNames.Contains("/sub") {
		t.Fatal("the name is still noted")
	}
	r.wfs.inodeToPath.Lookup("/sub", 5, true, false, 42, true)
	start := time.Now()
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != 5 || time.Since(start) > lostNameWait/2 {
		t.Errorf("stat: %v, %d links, mtime %d after %v", code, attr.Nlink, attr.Mtime, time.Since(start))
	}

	r.wfs.inodeToPath.Lookup("/sub", 5, true, false, 77, true)
	if entry := r.wfs.removedDirEntry(r.sub); entry != nil {
		t.Errorf("remembered with a later directory at the name: %v", entry)
	}
}

// What a request finds noted of a removal does not replace what is remembered by the
// time it gets to remember it: a later removal, or a change by another request.
func TestRemovedDirectoryIsNotRememberedOverALaterChange(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.removeOnFiler()
	r.wfs.inodeToPath.NoteRemoved("/sub", removedDirEntryOf(5), time.Now().UnixNano(), func(uint64) {})

	table := r.wfs.inodeToPath
	table.Lock()
	got := make(chan *filer_pb.Entry)
	go func() { got <- r.wfs.removedDirAt(r.sub, "/sub") }()
	time.Sleep(50 * time.Millisecond) // it saw nothing remembered, and waits for the table
	r.wfs.rememberRemovedDir(r.sub, removedDirEntryOf(7))
	table.Unlock()
	if entry := <-got; entry.GetAttributes().GetMtime() != 7 {
		t.Errorf("remembered: %v", entry)
	}

	called := false
	table.RemovedFrom("/sub", r.sub, func(*filer_pb.Entry) {
		called = true
		if table.TryLock() {
			table.Unlock()
			t.Error("a later directory can be found before the removed one is remembered")
		}
	})
	if !called {
		t.Error("the removal is not noted")
	}
}

// A chmod by an open descriptor changes what is remembered of that directory, not
// of a later one that was found, or found and removed, in the meantime.
func TestChangeOfARemovedDirectoryIsNotForALaterOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: r.sub}, Valid: fuse.FATTR_MODE, Mode: 0o700}}
	if code := r.wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("chmod: %v", code)
	}
	if attr, code := r.stat(); code != fuse.OK || attr.Mode&0o777 != 0o700 {
		t.Errorf("stat after the chmod: %v, mode %o", code, attr.Mode)
	}

	read := r.wfs.removedDirEntry(r.sub)
	later := removedDirEntryOf(9)
	later.Attributes.Inode = 77
	r.wfs.inodeToPath.Lookup("/sub", 9, true, false, 77, true)
	r.wfs.updateRemovedDir(r.sub, read)
	if entry := r.wfs.removedDirEntry(r.sub); entry != nil {
		t.Errorf("remembered while a later directory is there: %v", entry)
	}
	r.tell(&filer_pb.EventNotification{OldEntry: later, DeleteChunks: true})
	r.wfs.updateRemovedDir(r.sub, read)
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != 9 {
		t.Errorf("stat after the later removal: %v, %d links, mtime %d", code, attr.Nlink, attr.Mtime)
	}
}

// Nor is a change of its extended attributes. The directory has many of them, which
// has a request take a while from reading them to remembering the change.
func TestXAttrOfARemovedDirectoryIsNotForALaterOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	header := fuse.InHeader{NodeId: r.sub}
	first, later := removedDirEntryOf(5), removedDirEntryOf(9)
	later.Attributes.Inode = 77
	first.Extended = map[string][]byte{}
	for i := 0; i < 5000; i++ {
		first.Extended[fmt.Sprintf("%suser.%d", XATTR_PREFIX, i)] = []byte("a")
	}
	for name, change := range map[string]func() fuse.Status{
		"set": func() fuse.Status {
			return r.wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: header}, "user.1", []byte("b"))
		},
		"remove": func() fuse.Status { return r.wfs.RemoveXAttr(nil, &header, "user.1") },
	} {
		r.wfs.rememberRemovedDir(r.sub, first)
		start := time.Now()
		if code := change(); code != fuse.OK {
			t.Fatalf("%s: %v", name, code)
		}
		took := time.Since(start)
		const rounds = 40
		for i := 0; i < rounds; i++ {
			r.wfs.rememberRemovedDir(r.sub, first)
			done := make(chan struct{})
			go func() {
				defer close(done)
				change()
			}()
			for start := time.Now(); time.Since(start) < took*time.Duration(i)/rounds; {
				runtime.Gosched()
			}
			r.wfs.rememberRemovedDir(r.sub, later)
			<-done
			if number := r.wfs.removedDirEntry(r.sub).Attributes.Inode; number != 77 {
				t.Fatalf("%s: round %d: directory %d is remembered, not the later one", name, i, number)
			}
		}
	}
}

// This mount can remove the name as well while a stat waits for the event.
func TestStatOfAnOpenDirectorySeesItsRemovalHere(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.removeOnFiler()
	done := make(chan struct{})
	time.AfterFunc(100*time.Millisecond, func() {
		defer close(done)
		r.wfs.inodeToPath.RemovePath("/sub", func(inode uint64) { r.wfs.rememberRemovedDir(inode, removedDirEntryOf(5)) })
	})
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat: %v, %d links", code, attr.Nlink)
	}
	<-done
}

// A lookup by the handle of a directory can be answered before this mount removes
// the directory, and enter the table after that.
func TestDirectoryLookedUpByItsHandleAsItIsRemovedHere(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	if code := r.wfs.Rmdir(nil, &fuse.InHeader{NodeId: 1}, "sub"); code != fuse.OK {
		t.Fatalf("rmdir: %v", code)
	}
	if !r.wfs.inodeToPath.LookupHandle("/sub", r.sub, true, 0, 0) {
		t.Fatal("the lookup by handle was refused")
	}
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != 5 {
		t.Errorf("stat: %v, %d links, mtime %d", code, attr.Nlink, attr.Mtime)
	}
}

// The name can also be gone because another client renamed the directory. The
// program goes on in it as soon as the event says so.
func TestStatOfAnOpenDirectoryFollowsItsRename(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	moved := removedDirEntryOf(5)
	moved.Name = "moved"
	r.srv.mu.Lock()
	delete(r.srv.records, "sub")
	r.srv.records["moved"] = moved
	r.srv.mu.Unlock()
	told := make(chan struct{})
	time.AfterFunc(100*time.Millisecond, func() {
		defer close(told)
		r.tell(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), NewEntry: moved, NewParentPath: "/"})
	})
	start := time.Now()
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink == 0 || time.Since(start) > lostNameWait/2 {
		t.Errorf("stat before the event of a rename: %v, %d links after %v", code, attr.Nlink, time.Since(start))
	}
	<-told
}

// The events of the rename and of a removal after it can both be here before the
// inode has the new name.
func TestDirectoryRemovedRightAfterItsRenameIsARemovedOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.removeOnFiler()
	moved := removedDirEntryOf(5)
	moved.Name = "moved"
	applied := make(chan struct{})
	r.wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) { <-applied })
	r.apply(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), NewEntry: moved, NewParentPath: "/"})
	r.apply(&filer_pb.EventNotification{OldEntry: moved, DeleteChunks: true})
	close(applied)
	r.wfs.metaCache.WaitForEntryInvalidations()
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat of the open directory: %v, %d links", code, attr.Nlink)
	}
}

// A directory made again at the name is the one a program has open, as far as the
// inode goes: a mount that never heard of the removal cannot tell them apart.
func TestDirectoryMadeAgainIsNotARemovedOne(t *testing.T) {
	for _, cached := range []bool{true, false} {
		r := newRemovedDirTest(t, cached)
		r.open()
		r.remove()
		again := removedDirEntryOf(9)
		r.srv.mu.Lock()
		r.srv.records["sub"] = again
		r.srv.mu.Unlock()
		r.tell(&filer_pb.EventNotification{NewEntry: again, NewParentPath: "/"})

		if attr, code := r.stat(); code != fuse.OK || attr.Nlink == 0 || attr.Mtime != 9 {
			t.Errorf("cached %v: stat: %v, %+v", cached, code, attr)
		}
		if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: r.sub}, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.OK {
			t.Errorf("cached %v: mkdir in it: %v", cached, code)
		}
	}
}

// An open listing can hold an entry from before the removed directory was made.
// That one is not a later directory.
func TestOldListingLeavesTheRemovedDirectory(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	r.list(41)
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat of the removed directory: %v, %d links", code, attr.Nlink)
	}
}

// A lookup can find a later directory while a listing still asks for the one it had.
func TestListingLeavesTheDirectoryALookupFoundAfterARemoval(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.remove()
	seenNs, another := r.wfs.inodeToPath.ListedAnother("/sub", 77)
	if !another {
		t.Fatal("the listed directory is not another one")
	}
	later := removedDirEntryOf(9)
	later.Attributes.Inode = 88
	r.srv.mu.Lock()
	r.srv.records["sub"] = later
	r.srv.mu.Unlock()
	r.lookup("sub")
	if r.wfs.inodeToPath.FoundDirectory("/sub", seenNs, 77, 0, 0) {
		t.Error("the listing replaced what the lookup found")
	}
	r.removeOnFiler()
	r.tell(&filer_pb.EventNotification{OldEntry: later, DeleteChunks: true})
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat of the removed directory: %v, %d links", code, attr.Nlink)
	}
}

// The event of the removal can come while a listing asks for what has the name now.
// It tells of no later directory, so the one asked for counts.
func TestListingAfterTheEventOfTheRemovalForgetsTheRemovedDirectory(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.open()
	r.removeOnFiler()
	removed := removedDirEntryOf(5)
	r.wfs.noteRemovedDir("/sub", removed, time.Now().UnixNano())
	seenNs, another := r.wfs.inodeToPath.ListedAnother("/sub", 77)
	if !another {
		t.Fatal("the listed directory is not another one")
	}
	r.wfs.inodeToPath.ForgetFileInode("/sub", removed.Attributes.Inode)
	if !r.wfs.inodeToPath.FoundDirectory("/sub", seenNs, 77, 0, 0) {
		t.Error("the listing did not note the directory it found")
	}
	if r.wfs.removedDirEntry(r.sub) != nil {
		t.Error("the removed directory is still remembered")
	}
}

// What is remembered of a removed directory goes as the later one is entered in the
// table. The next removal can come right after that, and is remembered.
func TestRemovalRightAfterADirectoryIsFound(t *testing.T) {
	later := removedDirEntryOf(9)
	later.Attributes.Inode = 77
	for name, find := range map[string]func(r *removedDirTest){
		"listed": func(r *removedDirTest) {
			seenNs, _ := r.wfs.inodeToPath.ListedAnother("/sub", 77)
			r.wfs.inodeToPath.FoundDirectory("/sub", seenNs, 77, 0, 0)
		},
		"looked up or made": func(r *removedDirTest) {
			r.wfs.inodeToPath.Lookup("/sub", 9, true, false, 77, true)
		},
	} {
		r := newRemovedDirTest(t, false)
		r.open()
		r.remove()
		if r.wfs.removedDirEntry(r.sub) == nil {
			t.Fatalf("%s: the removal is not remembered", name)
		}
		find(r)
		if r.wfs.removedDirEntry(r.sub) != nil {
			t.Errorf("%s: the removed directory is still remembered", name)
		}
		r.tell(&filer_pb.EventNotification{OldEntry: later, DeleteChunks: true})
		if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != 9 {
			t.Errorf("%s: stat after the next removal: %v, %d links, mtime %d", name, code, attr.Nlink, attr.Mtime)
		}
	}
}

// What is remembered of a directory is not about a later one at its name: neither
// when that one is found or made after the event, nor when it was found before.
func TestLaterDirectoryIsNotTheRemovedOne(t *testing.T) {
	removal := &filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), DeleteChunks: true}
	find := func(r *removedDirTest) uint64 {
		later := removedDirEntryOf(9)
		later.Attributes.Inode = 77
		r.srv.mu.Lock()
		r.srv.records["sub"] = later
		r.srv.mu.Unlock()
		return r.lookup("sub")
	}
	for _, tc := range []struct {
		name  string
		later func(r *removedDirTest) uint64
	}{
		{"found after the event", func(r *removedDirTest) uint64 {
			r.tell(removal)
			return find(r)
		}},
		{"listed after the event", func(r *removedDirTest) uint64 {
			r.tell(removal)
			later := removedDirEntryOf(9)
			later.Attributes.Inode = 77
			r.srv.mu.Lock()
			r.srv.records["sub"] = later
			r.srv.mu.Unlock()
			return r.list(77)
		}},
		{"found before the event", func(r *removedDirTest) uint64 {
			inode := find(r)
			r.tell(removal)
			return inode
		}},
		{"made after the event", func(r *removedDirTest) uint64 {
			r.tell(removal)
			var out fuse.EntryOut
			if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "sub", &out); code != fuse.OK {
				t.Fatal(code)
			}
			return out.NodeId
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRemovedDirTest(t, false)
			r.open()
			r.removeOnFiler()
			if inode := tc.later(r); inode != r.sub {
				t.Fatalf("the later directory has inode %d, not %d: the case is gone", inode, r.sub)
			}
			// A mount that takes over cannot tell the two directories apart.
			if entry := r.wfs.removedDirEntry(r.sub); entry != nil {
				t.Errorf("still remembered: %v", entry)
			}

			// Another client renames it. Until the event comes, only the filer says
			// that the name is gone.
			r.srv.mu.Lock()
			was := r.srv.records["sub"]
			moved := proto.Clone(was).(*filer_pb.Entry)
			moved.Name = "moved"
			delete(r.srv.records, "sub")
			r.srv.records["moved"] = moved
			r.srv.mu.Unlock()
			told := make(chan struct{})
			time.AfterFunc(100*time.Millisecond, func() {
				defer close(told)
				r.tell(&filer_pb.EventNotification{OldEntry: was, NewEntry: moved, NewParentPath: "/"})
			})
			if attr, code := r.stat(); code != fuse.OK || attr.Nlink == 0 || int64(attr.Mtime) != was.Attributes.Mtime {
				t.Errorf("stat before the event of its rename: %v, %+v", code, attr)
			}
			<-told
		})
	}
}

// Directories stored before entries had a number all have the number 0.
func TestLaterDirectoryWithoutANumberIsNotTheRemovedOne(t *testing.T) {
	r := newRemovedDirTest(t, false)
	old, later := removedDirEntryOf(5), removedDirEntryOf(9)
	old.Attributes.Inode, later.Attributes.Inode = 0, 0
	r.srv.mu.Lock()
	r.srv.records["sub"] = old
	r.srv.mu.Unlock()
	r.lookup("sub")
	r.open()
	r.removeOnFiler()
	r.tell(&filer_pb.EventNotification{OldEntry: old, DeleteChunks: true})
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 {
		t.Errorf("stat of the removed directory: %v, %d links", code, attr.Nlink)
	}
	r.srv.mu.Lock()
	r.srv.records["sub"] = later
	r.srv.mu.Unlock()
	r.lookup("sub")
	if entry := r.wfs.removedDirAt(r.sub, "/sub"); entry != nil {
		t.Errorf("the later directory counts as the removed one: %v", entry)
	}
}

// A file can have taken the name before the event of the removal comes.
func TestFileAtTheNameOfARemovedDirectoryIsNotRemembered(t *testing.T) {
	r := newRemovedDirTest(t, false)
	r.wfs.Forget(r.sub, 1)
	r.srv.mu.Lock()
	r.srv.records["sub"] = &filer_pb.Entry{Name: "sub", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 9, Crtime: 9, Inode: 77}}
	r.srv.mu.Unlock()
	inode := r.lookup("sub")
	r.tell(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), DeleteChunks: true})
	if entry := r.wfs.removedDirEntry(inode); entry != nil {
		t.Errorf("remembered for the file: %v", entry)
	}
}

// The kernel answers a mkdir of a name it holds a lookup of by itself: EEXIST. And
// a stat by path finds the removed directory while a program has it open.
func TestRemovalEventDropsTheKernelsLookupOfADirectory(t *testing.T) {
	r := newRemovedDirTest(t, true)
	dropped := recordKernelDrops(t, r.wfs)
	r.tell(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), Signatures: []int32{r.wfs.signature}})
	if names := dropped(); len(names) != 0 {
		t.Errorf("dropped %v for a removal of this mount's own", names)
	}
	r.remove()
	if names := dropped(); !slices.Contains(names, "sub") {
		t.Errorf("dropped %v, want sub", names)
	}
}

// By the time the event comes, or is handled, another directory can have the name. The
// kernel would drop that one, and a program that works in it would lose its working
// directory. If it went along with the renamed one here, what the program creates would
// be stored in there.
func TestEventOfAnEarlierDirectoryLeavesALaterOne(t *testing.T) {
	gone := removedDirEntryOf(5)
	gone.Name = "gone"
	mkdir := func(r *removedDirTest) {
		if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "sub", &fuse.EntryOut{}); code != fuse.OK {
			r.Fatal(code)
		}
	}
	another := removedDirEntryOf(9)
	another.Attributes.Inode = 77
	knownForLong := func(r *removedDirTest) {
		r.store("other", another)
		r.lookup("other")
		r.wfs.inodeToPath.dirStateOf("/other").fileInodeNs = time.Now().Add(-time.Hour).UnixNano()
	}
	for what, event := range map[string]*filer_pb.EventNotification{
		"removed": {OldEntry: removedDirEntryOf(5), DeleteChunks: true},
		"renamed": {OldEntry: removedDirEntryOf(5), NewEntry: gone, NewParentPath: "/"},
	} {
		for later, happen := range map[string]func(r *removedDirTest){
			"no other": func(r *removedDirTest) { r.tell(event) },
			"made": func(r *removedDirTest) {
				mkdir(r)
				r.tell(event)
			},
			"made before the event is handled": func(r *removedDirTest) {
				handle := make(chan struct{})
				r.wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) { <-handle })
				r.apply(event)
				mkdir(r)
				close(handle)
				r.wfs.metaCache.WaitForEntryInvalidations()
			},
			"being made": func(r *removedDirTest) {
				r.srv.afterCreate = func() error {
					r.tell(event)
					return nil
				}
				mkdir(r)
			},
			"found": func(r *removedDirTest) {
				r.store("sub", another)
				r.lookup("sub")
				r.tell(event)
			},
			"renamed to there": func(r *removedDirTest) {
				knownForLong(r)
				if code := r.wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: 1}, "other", "sub"); code != fuse.OK {
					r.Fatal(code)
				}
				r.tell(event)
			},
			// by way of another filer, whose events are here first
			"renamed to there by a third client": func(r *removedDirTest) {
				knownForLong(r)
				r.store("sub", another)
				was := proto.Clone(another).(*filer_pb.Entry)
				was.Name = "other"
				r.tell(&filer_pb.EventNotification{OldEntry: was, NewEntry: another, NewParentPath: "/"})
				r.tell(event)
			},
		} {
			for _, known := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s, known %v", what, later, known), func(t *testing.T) {
					r := newRemovedDirTest(t, false)
					if !known {
						r.wfs.Forget(r.sub, 1)
					}
					dropped := recordKernelDrops(t, r.wfs)
					r.removeOnFiler()
					happen(r)
					want := 0
					switch later {
					case "no other": // the kernel is not told of a rename of what it does not hold
						if known || what == "removed" {
							want = 1
						}
					case "renamed to there by a third client": // over the directory the kernel holds
						if known {
							want = 1
						}
					}
					drops := 0
					for _, name := range dropped() {
						if name == "sub" {
							drops++
						}
					}
					if drops != want {
						t.Errorf("the kernel dropped the name %d times, want %d", drops, want)
					}
					if _, found := r.wfs.inodeToPath.GetInode("/sub"); !found && later != "no other" {
						t.Error("the later directory does not have the name any more")
					}
				})
			}
		}
	}
}

// Another client can remove a directory before the mkdir that made it has its answer.
// The kernel drops the name once the mkdir is done, or the next one fails with EEXIST.
func TestRemovalOfADirectoryBeingMadeDropsItsName(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("an earlier one known %v", known), func(t *testing.T) {
			r := newRemovedDirTest(t, false)
			if !known {
				r.wfs.Forget(r.sub, 1)
			}
			r.removeOnFiler()
			dropped := recordKernelDrops(t, r.wfs)
			r.srv.afterCreate = func() error {
				made := proto.Clone(r.srv.records["sub"]).(*filer_pb.Entry)
				delete(r.srv.records, "sub")
				r.tell(&filer_pb.EventNotification{OldEntry: made, DeleteChunks: true})
				return nil
			}
			if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "sub", &fuse.EntryOut{}); code != fuse.OK {
				t.Fatal(code)
			}
			if names := dropped(); !slices.Contains(names, "sub") {
				t.Errorf("the kernel dropped %v, want the removed directory", names)
			}
		})
	}
}

// One below a renamed directory that no filer answers for counts as moved, and stays
// the one it was.
func TestRenameWithoutANumberKeepsTheOneKnown(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	inode := wfs.inodeToPath.Lookup("/dir", 1, true, false, 7, true)
	wfs.moveRenamedLocally("/dir", "/moved", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{}}, inode, "", nil, 0)
	if !wfs.inodeToPath.IsOtherDirectory(inode, 8) {
		t.Error("the mount does not know any more which directory it is")
	}
}

// What is remembered of a removed directory goes with the kernel's inode, and a
// directory that was renamed is not a removed one.
func TestOnlyARemovedDirectoryIsRemembered(t *testing.T) {
	moved := removedDirEntryOf(5)
	moved.Name = "moved"
	for _, rename := range [][]*filer_pb.EventNotification{
		{{OldEntry: removedDirEntryOf(5), NewEntry: moved, NewParentPath: "/"}},
		// the two events of a filer before 4.18
		{{NewEntry: moved, NewParentPath: "/"}, {OldEntry: removedDirEntryOf(5)}},
	} {
		r := newRemovedDirTest(t, true)
		remembered := func() int {
			r.wfs.removedDirMu.Lock()
			defer r.wfs.removedDirMu.Unlock()
			return len(r.wfs.removedDirs)
		}
		for _, change := range rename {
			r.tell(change)
		}
		if n := remembered(); n != 0 {
			t.Errorf("%d directories remembered after a rename in %d events", n, len(rename))
		}
		r.tell(&filer_pb.EventNotification{OldEntry: moved, DeleteChunks: true})
		if n := remembered(); n != 1 {
			t.Errorf("%d directories remembered after the removal", n)
		}
		r.wfs.Forget(r.sub, 1)
		if n := remembered(); n != 0 {
			t.Errorf("%d directories remembered without an inode", n)
		}
		// an inode that only this mount has, for a listing it cached
		r.wfs.inodeToPath.Lookup("/moved", 5, true, false, 0, false)
		r.tell(&filer_pb.EventNotification{OldEntry: moved, DeleteChunks: true})
		if n := remembered(); n != 0 {
			t.Errorf("%d directories remembered that the kernel does not hold", n)
		}
	}
}

// The kernel can hold the directory by two inodes: a lookup found the new name
// before the event of a rename. The one a program has it open by, from before the
// rename, goes on with the removed directory when a later one takes the name.
func TestRemovedDirectoryIsRememberedForItsEarlierInode(t *testing.T) {
	r := newRemovedDirTest(t, false)
	moved := removedDirEntryOf(5)
	moved.Name = "moved"
	put := func(name string, entry *filer_pb.Entry) {
		r.srv.mu.Lock()
		defer r.srv.mu.Unlock()
		if entry == nil {
			delete(r.srv.records, name)
		} else {
			r.srv.records[name] = entry
		}
	}
	r.open()
	put("sub", nil)
	put("moved", moved)
	now := r.lookup("moved")
	r.tell(&filer_pb.EventNotification{OldEntry: removedDirEntryOf(5), NewEntry: moved, NewParentPath: "/"})
	if path, _ := r.wfs.inodeToPath.GetPath(r.sub); path != "/moved" || now == r.sub {
		t.Fatalf("inode %d goes by %q, and inode %d has the name: the case is gone", r.sub, path, now)
	}

	put("moved", nil)
	r.tell(&filer_pb.EventNotification{OldEntry: moved, DeleteChunks: true})
	later := removedDirEntryOf(9)
	later.Name, later.Attributes.Inode = "moved", 77
	put("moved", later)
	r.lookup("moved")
	if attr, code := r.stat(); code != fuse.OK || attr.Nlink != 0 || attr.Mtime != 5 {
		t.Errorf("stat: %v, %d links, mtime %d", code, attr.Nlink, attr.Mtime)
	}
	if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: r.sub}, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.ENOENT {
		t.Errorf("mkdir in it: %v", code)
	}
	if entry := r.wfs.removedDirEntry(now); entry != nil {
		t.Errorf("remembered for the later directory: %v", entry)
	}
}

// By the time the event of a rename comes, what it brought to the new name can have
// left that again, and another directory be there. A program that works in this one goes
// by its inode, which keeps the name.
func TestRenameToTheNameOfALaterDirectoryLeavesThatOne(t *testing.T) {
	other := removedDirEntryOf(9)
	other.Name, other.Attributes.Inode = "other", 77
	file := &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 9, Crtime: 9, Inode: 77}}
	for what, entry := range map[string]*filer_pb.Entry{"directory": other, "file": file} {
		for later, take := range map[string]func(r *removedDirTest) uint64{
			"made": func(r *removedDirTest) uint64 {
				var out fuse.EntryOut
				if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "sub", &out); code != fuse.OK {
					r.Fatal(code)
				}
				return out.NodeId
			},
			"found": func(r *removedDirTest) uint64 {
				found := removedDirEntryOf(9)
				found.Attributes.Inode, found.CommitTsNs = 88, time.Now().UnixNano()
				r.store("sub", found)
				return r.lookup("sub")
			},
		} {
			for _, left := range []string{"removed", "removed at once", "renamed on"} {
				for _, known := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s, %s, %s, known %v", what, later, left, known), func(t *testing.T) {
						r := newRemovedDirTest(t, false)
						if !known {
							r.wfs.Forget(r.sub, 1)
						}
						r.store("other", entry)
						renamed := r.lookup("other")
						if entry.IsDirectory {
							if code := r.wfs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: renamed}}, &fuse.OpenOut{}); code != fuse.OK {
								t.Fatal(code)
							}
						}
						at := proto.Clone(entry).(*filer_pb.Entry)
						at.Name, at.CommitTsNs = "sub", time.Now().UnixNano()
						r.srv.mu.Lock()
						delete(r.srv.records, "sub")
						delete(r.srv.records, "other")
						r.srv.stamp = at.CommitTsNs
						r.srv.mu.Unlock()
						on := proto.Clone(entry).(*filer_pb.Entry)
						on.Name, on.CommitTsNs = "on", at.CommitTsNs+1
						if left == "renamed on" {
							r.store("on", on)
						}
						inode := take(r)
						dropped := recordKernelDrops(t, r.wfs)

						second := &filer_pb.EventNotification{OldEntry: at, DeleteChunks: true}
						if left == "renamed on" {
							second = &filer_pb.EventNotification{OldEntry: at, NewEntry: on, NewParentPath: "/"}
						}
						handle := make(chan struct{})
						if left == "removed at once" {
							r.wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) { <-handle })
						} else {
							close(handle)
						}
						r.apply(&filer_pb.EventNotification{OldEntry: entry, NewEntry: at, NewParentPath: "/"})
						if left != "removed at once" {
							r.wfs.metaCache.WaitForEntryInvalidations()
							if now, _ := r.wfs.inodeToPath.GetInode("/sub"); now != inode {
								t.Errorf("after the rename the name has inode %d, not %d", now, inode)
							}
						}
						r.apply(second)
						if left == "removed at once" {
							close(handle)
						}
						r.wfs.metaCache.WaitForEntryInvalidations()

						if path, _ := r.wfs.inodeToPath.GetPath(inode); path != "/sub" {
							t.Errorf("the later directory is at %q", path)
						}
						if code := r.wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: inode}}, &fuse.AttrOut{}); code != fuse.OK {
							t.Errorf("stat of the later directory: %v", code)
						}
						if r.wfs.inodeToPath.OpenedByLostName(inode, 7) {
							t.Error("the later directory counts as one that lost its name")
						}
						if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: inode}, Mode: 0o755}, "in", &fuse.EntryOut{}); code != fuse.OK {
							t.Errorf("mkdir in it: %v", code)
						}
						names := dropped()
						if slices.Contains(names, "sub") || !slices.Contains(names, "other") {
							t.Errorf("the kernel dropped %v, want other and not sub", names)
						}
						if !entry.IsDirectory {
							return
						}
						r.sub = renamed
						attr, code := r.stat()
						if code != fuse.OK || attr.Nlink == 0 != (left != "renamed on") {
							t.Errorf("stat of the renamed directory: %v, %d links", code, attr.Nlink)
						}
						if path, _ := r.wfs.inodeToPath.GetPath(renamed); left == "renamed on" && path != "/on" {
							t.Errorf("the renamed directory is at %q", path)
						}
					})
				}
			}
		}
	}
}

// One that the filer stored there before the rename was replaced by it. A listing can
// have told of the renamed directory by the new name, with a later stamp.
func TestRenameToTheNameOfAnEarlierDirectoryTakesTheName(t *testing.T) {
	for _, listed := range []bool{false, true} {
		r := newRemovedDirTest(t, false)
		other := removedDirEntryOf(9)
		other.Name, other.Attributes.Inode = "other", 77
		r.store("other", other)
		renamed := r.lookup("other")
		moved := proto.Clone(other).(*filer_pb.Entry)
		moved.Name, moved.CommitTsNs = "sub", time.Now().UnixNano()
		if listed {
			table := r.wfs.inodeToPath
			table.LookupListed(1, "/sub", 9, true, false, 77, moved.CommitTsNs+1, table.DirMoves())
		}
		dropped := recordKernelDrops(t, r.wfs)
		r.tell(&filer_pb.EventNotification{OldEntry: other, NewEntry: moved, NewParentPath: "/"})
		if inode, _ := r.wfs.inodeToPath.GetInode("/sub"); inode != renamed {
			t.Errorf("listed %v: the name has inode %d, not %d", listed, inode, renamed)
		}
		if names := dropped(); !slices.Contains(names, "sub") {
			t.Errorf("listed %v: the kernel dropped %v, want sub as well", listed, names)
		}
	}
}

// That can be one whose mkdir has entered it here and is not done yet.
func TestRenameOverADirectoryJustMadeDropsTheKernelsLookup(t *testing.T) {
	r := newRemovedDirTest(t, false)
	other := removedDirEntryOf(9)
	other.Name, other.Attributes.Inode = "other", 77
	r.store("other", other)
	renamed := r.lookup("other")
	moved := proto.Clone(other).(*filer_pb.Entry)
	moved.Name, moved.CommitTsNs = "sub", time.Now().UnixNano()
	dropped := recordKernelDrops(t, r.wfs)
	r.wfs.metaCache.BeginNewDirectory("/sub", 42)
	r.tell(&filer_pb.EventNotification{OldEntry: other, NewEntry: moved, NewParentPath: "/"})
	if inode, _ := r.wfs.inodeToPath.GetInode("/sub"); inode != renamed {
		t.Errorf("the name has inode %d, not %d", inode, renamed)
	}
	if names := dropped(); !slices.Contains(names, "sub") {
		t.Errorf("the kernel dropped %v, want sub as well", names)
	}
}

// An NFS server finds a directory by its handle, which the kernel can have forgotten.
func TestRenameToTheNameOfALaterDirectoryFoundByItsHandle(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		r := newRemovedDirTest(t, false)
		table := r.wfs.inodeToPath
		renamedNs := time.Now().UnixNano()
		if forgotten {
			table.Forget(r.sub, 1, nil, nil)
		}
		if !table.LookupHandle("/sub", 42, true, renamedNs+1, table.DirMoves()) {
			t.Fatal("the handle is refused")
		}
		table.Lookup("/other", 9, true, false, 77, true)
		table.MoveDirectory(77, "/other", "/sub", 77, renamedNs, renamedNs)
		if path, _ := table.GetPath(42); path != "/sub" {
			t.Errorf("forgotten %v: the later directory is at %q", forgotten, path)
		}
	}
}

// The kernel drops a name once the mkdir of it is done, and would drop the directory
// that was made.
func TestRenameToTheNameOfADirectoryBeingMadeLeavesTheKernelsLookup(t *testing.T) {
	r := newRemovedDirTest(t, false)
	other := removedDirEntryOf(9)
	other.Name, other.Attributes.Inode = "other", 77
	r.store("other", other)
	r.lookup("other")
	moved := proto.Clone(other).(*filer_pb.Entry)
	moved.Name, moved.CommitTsNs = "sub", time.Now().UnixNano()
	r.srv.stamp = moved.CommitTsNs
	r.removeOnFiler()
	dropped := recordKernelDrops(t, r.wfs)
	r.srv.afterCreate = func() error {
		r.tell(&filer_pb.EventNotification{OldEntry: other, NewEntry: moved, NewParentPath: "/"})
		return nil
	}
	var out fuse.EntryOut
	if code := r.wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "sub", &out); code != fuse.OK {
		t.Fatal(code)
	}
	r.tell(&filer_pb.EventNotification{OldEntry: moved, DeleteChunks: true})
	if names := dropped(); slices.Contains(names, "sub") {
		t.Errorf("the kernel dropped %v", names)
	}
	if path, _ := r.wfs.inodeToPath.GetPath(out.NodeId); path != "/sub" {
		t.Errorf("the directory that was made is at %q", path)
	}
}
