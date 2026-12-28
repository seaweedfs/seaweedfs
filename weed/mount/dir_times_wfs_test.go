//go:build !freebsd

package mount

import (
	"context"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// newDirTimesWFS returns a mount with the directory /dir, cached as the filer
// holds it, the directory's inode, and the filer, which refuses an update made
// from a stale copy of the entry. Directory times are saved when a test says:
// the filer runs a rename again that such a save collides with.
func newDirTimesWFS(t *testing.T) (*WFS, *attributeCASFiler, uint64) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	wfs.dirTimes = newDirTimes(wfs.saveDirTimesHeld, time.Hour)
	wfs.filerCapsNow.Store(&filerCapabilities{names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain)}, readAt: time.Now()})
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir"), 100, true, false, 0, true)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath("/"))
	dir := &filer_pb.Entry{
		Name:        "dir",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mtime: 100, Ctime: 100, Crtime: 100},
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", dir), 1); err != nil {
		t.Fatal(err)
	}
	cached, _, status := wfs.maybeLoadEntry(context.Background(), util.FullPath("/dir"))
	if status != fuse.OK {
		t.Fatalf("load /dir: %v", status)
	}
	fake := &attributeCASFiler{entry: cached}
	startFakeFiler(t, wfs, fake)
	return wfs, fake, inode
}

func dirAttr(t *testing.T, wfs *WFS, inode uint64) fuse.Attr {
	t.Helper()
	in := &fuse.GetAttrIn{}
	in.NodeId = inode
	var out fuse.AttrOut
	if status := wfs.GetAttr(nil, in, &out); status != fuse.OK {
		t.Fatalf("GetAttr: %v", status)
	}
	return out.Attr
}

func storedDir(fake *attributeCASFiler) (*filer_pb.Entry, int) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	return proto.Clone(fake.entry).(*filer_pb.Entry), fake.updates
}

func saveDirTimesNow(t *testing.T, wfs *WFS) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := wfs.dirTimes.saveNow(ctx); err != nil {
		t.Fatalf("save directory times: %v", err)
	}
}

// A change in a directory does not wait for the filer: the mount shows the
// directory's new times at once, and the filer gets them in the background.
func TestDirTimesAreSavedInTheBackground(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	before := time.Now()
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	if _, updates := storedDir(fake); updates != 0 {
		t.Fatalf("the change sent %d updates, want none before the save", updates)
	}
	shown := dirAttr(t, wfs, inode)
	if shown.Mtime < uint64(before.Unix()) || shown.Ctime != shown.Mtime || shown.Ctimensec != shown.Mtimensec {
		t.Fatalf("the mount shows mtime %d.%d ctime %d.%d, want both at the change", shown.Mtime, shown.Mtimensec, shown.Ctime, shown.Ctimensec)
	}

	saveDirTimesNow(t, wfs)
	stored, updates := storedDir(fake)
	if updates != 1 {
		t.Fatalf("%d updates, want 1", updates)
	}
	attr := stored.Attributes
	if uint64(attr.Mtime) != shown.Mtime || uint32(attr.MtimeNs) != shown.Mtimensec || attr.Ctime != attr.Mtime || attr.CtimeNs != attr.MtimeNs {
		t.Fatalf("filer has mtime %d.%d ctime %d.%d, want both %d.%d", attr.Mtime, attr.MtimeNs, attr.Ctime, attr.CtimeNs, shown.Mtime, shown.Mtimensec)
	}
	if attr.FileMode != uint32(os.ModeDir|0755) {
		t.Fatalf("filer has mode %o, want it kept", attr.FileMode)
	}
	if got := dirAttr(t, wfs, inode); got.Mtime != shown.Mtime || got.Mtimensec != shown.Mtimensec {
		t.Fatalf("after the save the mount shows mtime %d.%d, want %d.%d", got.Mtime, got.Mtimensec, shown.Mtime, shown.Mtimensec)
	}
}

// An older filer fails the rename of a directory that a save collides with, and
// another mount may ask for one as soon as it sees a change. So the change
// leaves nothing to save behind.
func TestDirTimesAreSavedAtOnceWithAnOlderFiler(t *testing.T) {
	for name, caps := range map[string]*filerCapabilities{
		"an older filer":                   {names: []string{filer_pb.CapabilityRenameNoReplace}, readAt: time.Now()},
		"an older filer after a newer one": {names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain)}, readAt: time.Now().Add(-filerCapsRecheck)},
		"a filer that does not tell":       nil,
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, inode := newDirTimesWFS(t)
			wfs.filerCapsNow.Store(caps)
			wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
			stored, updates := storedDir(fake)
			if updates != 1 || wfs.dirTimes.unsaved() != 0 {
				t.Fatalf("%d updates, %d directories left to save, want 1 and none", updates, wfs.dirTimes.unsaved())
			}
			attr, shown := stored.Attributes, dirAttr(t, wfs, inode)
			if attr.Mtime == 100 || uint64(attr.Mtime) != shown.Mtime || uint32(attr.MtimeNs) != shown.Mtimensec {
				t.Fatalf("filer has mtime %d.%d, the mount shows %d.%d", attr.Mtime, attr.MtimeNs, shown.Mtime, shown.Mtimensec)
			}
		})
	}
}

// creatingCASFiler is an attributeCASFiler that takes creates as well.
type creatingCASFiler struct {
	*attributeCASFiler
	created chan string
}

func (f creatingCASFiler) CreateEntry(_ context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.created <- r.Entry.Name
	return &filer_pb.CreateEntryResponse{}, nil
}

// newCreateDirTimesWFS is newDirTimesWFS for a filer of the capabilities caps
// that takes creates in /dir, which holds nothing yet.
func newCreateDirTimesWFS(t *testing.T, caps ...string) (*WFS, creatingCASFiler, uint64) {
	t.Helper()
	wfs, dirFiler, dir := newDirTimesWFS(t)
	wfs.filerCapsNow.Store(&filerCapabilities{names: caps, readAt: time.Now()})
	wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
	fake := creatingCASFiler{dirFiler, make(chan string, 4)}
	startFakeFiler(t, wfs, fake)
	return wfs, fake, dir
}

// createOpenFile creates the file f in the directory inode dir, and leaves it open.
func createOpenFile(t *testing.T, wfs *WFS, dir uint64) (header fuse.InHeader, fh uint64) {
	t.Helper()
	in, out := &fuse.CreateIn{Mode: 0o644, Flags: uint32(os.O_WRONLY)}, &fuse.CreateOut{}
	in.NodeId = dir
	if status := wfs.Create(nil, in, "f", out); status != fuse.OK {
		t.Fatalf("Create = %v", status)
	}
	return fuse.InHeader{NodeId: out.NodeId}, out.Fh
}

// A new file is on the filer from its first flush on. With an older filer the
// save of its directory's times runs beside its writes, and the flush waits for
// it. A filer that runs a rename again needs neither.
func TestFlushWaitsForTheDirectoryTimesOfTheCreate(t *testing.T) {
	flushes := map[string]func(*WFS, fuse.InHeader, uint64) fuse.Status{
		"close": func(wfs *WFS, header fuse.InHeader, fh uint64) fuse.Status {
			return wfs.Flush(nil, &fuse.FlushIn{InHeader: header, Fh: fh})
		},
		"fsync": func(wfs *WFS, header fuse.InHeader, fh uint64) fuse.Status {
			return wfs.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: fh})
		},
		"truncate": func(wfs *WFS, header fuse.InHeader, fh uint64) fuse.Status {
			in := &fuse.SetAttrIn{}
			in.InHeader, in.Valid, in.Fh, in.Size = header, fuse.FATTR_SIZE|fuse.FATTR_FH, fh, 8
			return wfs.SetAttr(nil, in, &fuse.AttrOut{})
		},
	}
	for name, flush := range flushes {
		t.Run(name+" with an older filer", func(t *testing.T) {
			wfs, fake, dir := newCreateDirTimesWFS(t)
			saving, release := make(chan struct{}), make(chan struct{})
			fake.beforeUpdate = func(int, *filer_pb.Entry) { close(saving); <-release }
			header, fh := createOpenFile(t, wfs, dir)
			select {
			case <-saving:
			case <-time.After(5 * time.Second):
				t.Fatal("the create did not start the save")
			}
			flushed := make(chan fuse.Status, 1)
			go func() { flushed <- flush(wfs, header, fh) }()
			if got := <-fake.created; got != "f" {
				t.Fatalf("created %s", got)
			}
			waitAttributeReadFrame(t, ".awaitDirSaved(", ".awaitDirSaved(")
			select {
			case status := <-flushed:
				t.Fatalf("the flush ended before the save: %v", status)
			default:
			}
			close(release)
			if status := <-flushed; status != fuse.OK {
				t.Fatalf("flush = %v", status)
			}
			if stored, updates := storedDir(fake.attributeCASFiler); updates != 1 || stored.Attributes.Mtime == 100 || wfs.dirTimes.unsaved() != 0 {
				t.Fatalf("%d updates, mtime %d, %d directories left to save", updates, stored.Attributes.Mtime, wfs.dirTimes.unsaved())
			}
			if status := flush(wfs, header, fh); status != fuse.OK {
				t.Fatalf("another flush = %v", status)
			}
		})
		t.Run(name+" with a filer that runs a rename again", func(t *testing.T) {
			wfs, fake, dir := newCreateDirTimesWFS(t, filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain))
			header, fh := createOpenFile(t, wfs, dir)
			if status := flush(wfs, header, fh); status != fuse.OK {
				t.Fatalf("flush = %v", status)
			}
			if _, updates := storedDir(fake.attributeCASFiler); updates != 0 || wfs.dirTimes.unsaved() != 1 {
				t.Fatalf("%d updates, %d directories left to save, want 0 and 1", updates, wfs.dirTimes.unsaved())
			}
		})
	}
}

// A close waits for the directory's times after it let go of the owner's locks:
// the file is stored, and another process may take them.
func TestFlushReleasesTheLocksBeforeItWaitsForTheDirectoryTimes(t *testing.T) {
	wfs, fake, dir := newCreateDirTimesWFS(t)
	wfs.posixLocks = NewPosixLockTable()
	saving, release := make(chan struct{}), make(chan struct{})
	fake.beforeUpdate = func(int, *filer_pb.Entry) { close(saving); <-release }
	released := sync.OnceFunc(func() { close(release) })
	t.Cleanup(released)
	header, fh := createOpenFile(t, wfs, dir)
	<-saving
	const owner = uint64(42)
	if st := wfs.posixLocks.SetLk(header.NodeId, lockRange{Start: 0, End: math.MaxUint64, Typ: f_WRLCK, Owner: owner}); st != fuse.OK {
		t.Fatalf("take lock: %v", st)
	}
	flushed := make(chan fuse.Status, 1)
	go func() { flushed <- wfs.Flush(nil, &fuse.FlushIn{InHeader: header, Fh: fh, LockOwner: owner}) }()
	<-fake.created
	waitAttributeReadFrame(t, ".awaitDirSaved(", ".awaitDirSaved(")
	if wfs.posixLocks.HasPosixOwner(header.NodeId, owner) {
		t.Fatal("the owner keeps its locks while the flush waits for the directory")
	}
	released()
	if status := <-flushed; status != fuse.OK {
		t.Fatalf("flush = %v", status)
	}
}

// A truncate waits for the directory's times after it let go of the file's name:
// their save can be behind a rename of the directory that waits for the name.
func TestTruncateReleasesTheNameBeforeItWaitsForTheDirectoryTimes(t *testing.T) {
	wfs, fake, dir := newCreateDirTimesWFS(t)
	saving, release := make(chan struct{}), make(chan struct{})
	first := sync.OnceFunc(func() { close(saving); <-release })
	fake.beforeUpdate = func(int, *filer_pb.Entry) { first() }
	wfs.dirTimes.touchNow(dir, util.FullPath("/dir"), time.Now()) // for another file
	<-saving

	header, fh := createOpenFile(t, wfs, dir) // the save for this one is next
	truncated := make(chan fuse.Status, 1)
	go func() {
		in := &fuse.SetAttrIn{}
		in.InHeader, in.Valid, in.Fh, in.Size = header, fuse.FATTR_SIZE|fuse.FATTR_FH, fh, 8
		truncated <- wfs.SetAttr(nil, in, &fuse.AttrOut{})
	}()
	waitAttributeReadFrame(t, ".awaitDirSaved(", ".awaitDirSaved(")
	go func() { wfs.lockDirRename(util.FullPath("/dir"))() }()
	waitAttributeReadFrame(t, ".lockDirRename(", ".AcquireLock(")
	close(release)
	select {
	case status := <-truncated:
		if status != fuse.OK {
			t.Fatalf("truncate = %v", status)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the truncate and the rename wait for each other")
	}
}

// A save that fails does not fail the flush: the file is stored.
func TestFlushSucceedsWhenTheDirectoryTimesOfTheCreateAreNotSaved(t *testing.T) {
	wfs, fake, dir := newCreateDirTimesWFS(t)
	fake.updateErr = status.Error(codes.PermissionDenied, "read only")
	header, fh := createOpenFile(t, wfs, dir)
	if status := wfs.Flush(nil, &fuse.FlushIn{InHeader: header, Fh: fh}); status != fuse.OK {
		t.Fatalf("Flush = %v", status)
	}
	if _, updates := storedDir(fake.attributeCASFiler); updates == 0 || wfs.dirTimes.unsaved() != 0 {
		t.Fatalf("%d updates, %d directories left to save, want some and none", updates, wfs.dirTimes.unsaved())
	}
}

// A READDIRPLUS reply shows a directory's new times as stat does.
func TestReadDirPlusShowsDirectoryTimesBeforeTheirSave(t *testing.T) {
	wfs, _, inode := newDirTimesWFS(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	shown := dirAttr(t, wfs, inode)

	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)
	sink := &benchSink{plus: true, sinkLimit: 16}
	if status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: 1},
		Fh:       uint64(dhid),
		Size:     1 << 20,
	}, sink, true); status != fuse.OK {
		t.Fatalf("readdirplus: %v", status)
	}
	for _, out := range sink.attrs {
		if out.NodeId != inode {
			continue
		}
		if out.Attr.Mtime != shown.Mtime || out.Attr.Mtimensec != shown.Mtimensec {
			t.Fatalf("readdirplus shows mtime %d.%d, stat %d.%d", out.Attr.Mtime, out.Attr.Mtimensec, shown.Mtime, shown.Mtimensec)
		}
		return
	}
	t.Fatal("readdirplus did not list /dir")
}

// A change of the directory after the one being saved wins. Here another mount
// set an explicit, earlier mtime, as tar and rsync -a do once they have filled
// a directory: the save leaves it, and so does the mount's view.
func TestDirTimesLeaveALaterChangeAlone(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	later := time.Now().Add(time.Second)
	fake.mu.Lock()
	fake.entry.Attributes.Mtime, fake.entry.Attributes.MtimeNs = 50, 0
	fake.entry.Attributes.Ctime, fake.entry.Attributes.CtimeNs = later.Unix(), int32(later.Nanosecond())
	fake.mu.Unlock()
	// as the metadata subscription tells the mount
	stored, _ := storedDir(fake)
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", stored), 2); err != nil {
		t.Fatal(err)
	}
	if shown := dirAttr(t, wfs, inode); shown.Mtime != 50 {
		t.Fatalf("the mount shows mtime %d, want 50", shown.Mtime)
	}

	saveDirTimesNow(t, wfs)
	if stored, updates := storedDir(fake); updates != 0 || stored.Attributes.Mtime != 50 {
		t.Fatalf("%d updates, filer mtime %d; want none, and the explicit 50 kept", updates, stored.Attributes.Mtime)
	}
}

// The same when the mount has not heard of the later change yet: the save,
// made from the mount's stale copy, is refused, and the filer's entry, read
// again, has the later change.
func TestDirTimesLeaveALaterChangeTheMountMissedAlone(t *testing.T) {
	wfs, fake, _ := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	later := time.Now().Add(time.Second)
	fake.mu.Lock()
	fake.entry.Attributes.Mtime, fake.entry.Attributes.MtimeNs = 50, 0
	fake.entry.Attributes.Ctime, fake.entry.Attributes.CtimeNs = later.Unix(), int32(later.Nanosecond())
	fake.mu.Unlock()

	saveDirTimesNow(t, wfs)
	stored, updates := storedDir(fake)
	fake.mu.Lock()
	conflicts := fake.conflicts
	fake.mu.Unlock()
	if updates != 1 || conflicts != 1 || stored.Attributes.Mtime != 50 {
		t.Fatalf("%d updates, %d refused, filer mtime %d; want the stale one refused and the explicit 50 kept", updates, conflicts, stored.Attributes.Mtime)
	}
}

// A chmod of the directory after a change in it keeps the mtime of the change:
// the SetAttr saves it along, and leaves nothing for the save in the background.
func TestSetAttrKeepsTheMtimeOfAChangeInTheDirectory(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	shown := dirAttr(t, wfs, inode)

	in := &fuse.SetAttrIn{}
	in.NodeId = inode
	in.Valid = fuse.FATTR_MODE
	in.Mode = 0700
	var out fuse.AttrOut
	if status := wfs.SetAttr(nil, in, &out); status != fuse.OK {
		t.Fatalf("chmod: %v", status)
	}
	if out.Mtime != shown.Mtime || out.Mtimensec != shown.Mtimensec {
		t.Fatalf("chmod replied mtime %d.%d, want the change's %d.%d", out.Mtime, out.Mtimensec, shown.Mtime, shown.Mtimensec)
	}
	saveDirTimesNow(t, wfs)
	stored, updates := storedDir(fake)
	if updates != 1 {
		t.Fatalf("%d updates, want only the chmod's", updates)
	}
	if stored.Attributes.FileMode&0777 != 0700 || uint64(stored.Attributes.Mtime) != shown.Mtime || uint32(stored.Attributes.MtimeNs) != shown.Mtimensec {
		t.Fatalf("filer has mode %o mtime %d.%d, want 700 and the change's %d.%d", stored.Attributes.FileMode&0777, stored.Attributes.Mtime, stored.Attributes.MtimeNs, shown.Mtime, shown.Mtimensec)
	}
	if got := dirAttr(t, wfs, inode); got.Mtime != shown.Mtime || got.Mtimensec != shown.Mtimensec {
		t.Fatalf("the mount shows mtime %d.%d, want %d.%d", got.Mtime, got.Mtimensec, shown.Mtime, shown.Mtimensec)
	}
}

// An mtime set after a change in the directory, as tar and rsync -a set once
// they have filled it, is what the filer keeps and the mount shows.
func TestSetAttrMtimeOfADirectoryWinsOverAChangeBefore(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))

	in := &fuse.SetAttrIn{}
	in.NodeId = inode
	in.Valid = fuse.FATTR_MTIME
	in.Mtime = 50
	var out fuse.AttrOut
	if status := wfs.SetAttr(nil, in, &out); status != fuse.OK {
		t.Fatalf("utimes: %v", status)
	}
	if got := dirAttr(t, wfs, inode); got.Mtime != 50 {
		t.Fatalf("the mount shows mtime %d, want 50", got.Mtime)
	}
	saveDirTimesNow(t, wfs)
	stored, updates := storedDir(fake)
	if updates != 1 || stored.Attributes.Mtime != 50 {
		t.Fatalf("%d updates, filer mtime %d; want only the utimes', and 50", updates, stored.Attributes.Mtime)
	}
}

// A directory renamed before its save is saved under its new name.
func TestDirTimesFollowARename(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))

	// the rename as this mount applies it
	moved, _ := storedDir(fake)
	moved.Name = "moved"
	if err := wfs.metaCache.AtomicUpdateEntryFromFiler(context.Background(), util.FullPath("/dir"), filer.FromPbEntry("/", moved)); err != nil {
		t.Fatal(err)
	}
	wfs.inodeToPath.MovePath(util.FullPath("/dir"), util.FullPath("/moved"), 0)
	fake.mu.Lock()
	fake.entry = proto.Clone(moved).(*filer_pb.Entry)
	fake.mu.Unlock()

	saveDirTimesNow(t, wfs)
	stored, updates := storedDir(fake)
	if updates != 1 || stored.Name != "moved" || stored.Attributes.Mtime == 100 {
		t.Fatalf("%d updates, filer has %s with mtime %d; want /moved saved once with the change's times", updates, stored.Name, stored.Attributes.Mtime)
	}
	if path, _ := wfs.inodeToPath.GetPath(inode); path != "/moved" {
		t.Fatalf("inode at %s", path)
	}
}

// A directory the kernel forgot before its save is saved under the name it had.
func TestDirTimesOfAForgottenDirectoryAreSavedUnderItsName(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	wfs.Forget(inode, 1)
	if wfs.inodeToPath.HasInode(inode) {
		t.Fatal("the inode is still known")
	}
	saveDirTimesNow(t, wfs)
	if stored, updates := storedDir(fake); updates != 1 || stored.Attributes.Mtime == 100 {
		t.Fatalf("%d updates, filer mtime %d; want the change's times saved", updates, stored.Attributes.Mtime)
	}
}

// A directory the kernel forgot is not saved under its old name once that names
// another directory: a rename moved it, and moved an older one there.
func TestDirTimesOfAForgottenDirectoryLeaveAnotherAtItsNameAlone(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	ctx := context.Background()

	moved, _ := storedDir(fake)
	moved.Name = "old"
	if err := wfs.metaCache.AtomicUpdateEntryFromFiler(ctx, util.FullPath("/dir"), filer.FromPbEntry("/", moved)); err != nil {
		t.Fatal(err)
	}
	wfs.inodeToPath.MovePath(util.FullPath("/dir"), util.FullPath("/old"), 0)
	wfs.Forget(inode, 1)
	other := &filer_pb.Entry{
		Name:        "dir",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mtime: 10, Ctime: 10, Crtime: 10},
	}
	if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", other), 2); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.entry = proto.Clone(other).(*filer_pb.Entry)
	fake.mu.Unlock()

	saveDirTimesNow(t, wfs)
	if stored, updates := storedDir(fake); updates != 0 || stored.Attributes.Mtime != 10 {
		t.Fatalf("%d updates, the other directory has mtime %d; want it left alone", updates, stored.Attributes.Mtime)
	}
}

// A directory removed before its save is not saved, though it is still open.
func TestDirTimesSkipARemovedDirectory(t *testing.T) {
	wfs, fake, _ := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	// as Rmdir removes it
	removed, _ := storedDir(fake)
	wfs.inodeToPath.RemovePath(util.FullPath("/dir"), func(inode uint64) { wfs.rememberRemovedDir(inode, removed) })
	if err := wfs.metaCache.DeleteEntry(context.Background(), util.FullPath("/dir")); err != nil {
		t.Fatal(err)
	}
	saveDirTimesNow(t, wfs)
	if _, updates := storedDir(fake); updates != 0 {
		t.Fatalf("%d updates of a removed directory", updates)
	}
}

// A save the filer refuses is not retried, and the mount keeps showing the
// times it could not save, as with -writebackCache.
func TestDirTimesAreTriedOnce(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	fake.updateErr = status.Error(codes.Unknown, "write conflict")
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	shown := dirAttr(t, wfs, inode)
	saveDirTimesNow(t, wfs)
	if stored, updates := storedDir(fake); updates != 1 || stored.Attributes.Mtime != 100 {
		t.Fatalf("%d updates, filer mtime %d; want 1 refused, and 100", updates, stored.Attributes.Mtime)
	}
	if got := dirAttr(t, wfs, inode); got.Mtime != shown.Mtime || got.Mtimensec != shown.Mtimensec {
		t.Fatalf("after the save failed the mount shows mtime %d.%d, want the change's %d.%d", got.Mtime, got.Mtimensec, shown.Mtime, shown.Mtimensec)
	}
}

// Saves of one directory that fail out of order leave the later time shown.
func TestDirTimesKeptAfterFailuresAreTheLatest(t *testing.T) {
	wfs, _, inode := newDirTimesWFS(t)
	t1 := time.Now()
	t2 := t1.Add(time.Millisecond)
	wfs.setDirMtime(inode, t2)
	wfs.setDirMtime(inode, t1)
	if got, ok := wfs.dirMtimeOverlay(inode); !ok || !got.Equal(t2) {
		t.Fatalf("overlay %v %v, want %v", got, ok, t2)
	}
}

// A directory that cannot be read when its save comes keeps showing its times.
func TestDirTimesAreKeptWhenTheDirectoryCannotBeRead(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	shown, _ := wfs.dirMtimeOverlay(inode)
	// The mount's copy is gone, and the filer fails to read the entry.
	if err := wfs.metaCache.DeleteEntry(context.Background(), util.FullPath("/dir")); err != nil {
		t.Fatal(err)
	}
	wfs.inodeToPath.InvalidateChildrenCache(util.FullPath("/"))
	fake.mu.Lock()
	fake.lookupErr = status.Error(codes.Internal, "store read failed")
	fake.mu.Unlock()

	saveDirTimesNow(t, wfs)
	if _, updates := storedDir(fake); updates != 0 {
		t.Fatalf("%d updates", updates)
	}
	if got, ok := wfs.dirMtimeOverlay(inode); !ok || !got.Equal(shown) {
		t.Fatalf("the mount shows %v %v, want the change's %v kept", got, ok, shown)
	}
}

// A directory renamed while its change waits keeps the change under its new
// name, for the save of a directory the kernel forgets.
func TestRenameKeepsTheNameOfAWaitingDirectoryCurrent(t *testing.T) {
	wfs, fake, checkpoints, _ := newRenameRaceWFS(t)
	fake.mu.Lock()
	fake.entries["/checkpoints/run"] = &filer_pb.Entry{
		Name:        "run",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0o777 | 1<<31), Uid: 123, Gid: 456, Mtime: 1, Crtime: 1},
	}
	fake.mu.Unlock()
	run := wfs.inodeToPath.Lookup("/checkpoints/run", time.Now().Unix(), true, false, 0, true)
	saves := make(chan savedDirTimes, 16)
	wfs.dirTimes = newDirTimes(recordSaves(saves), time.Hour)
	wfs.dirTimes.touch(run, "/checkpoints/run", time.Now())

	if code := renameFile(wfs, checkpoints, checkpoints, "run", "done"); code != fuse.OK {
		t.Fatalf("rename: %v", code)
	}
	if err := wfs.dirTimes.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	for {
		if s := receiveSave(t, saves); s.inode == run {
			if s.path != "/checkpoints/done" {
				t.Fatalf("saved under %s, want /checkpoints/done", s.path)
			}
			return
		}
	}
}

// Past dirTimesMaxPending directories waiting, a change saves its directory
// before it returns, as every change did before.
func TestDirTimesPastTheLimitAreSavedByTheChange(t *testing.T) {
	wfs, fake, _ := newDirTimesWFS(t)
	for i := range dirTimesMaxPending {
		wfs.dirTimes.touch(uint64(1000+i), "/elsewhere", time.Now())
	}
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	if stored, updates := storedDir(fake); updates != 1 || stored.Attributes.Mtime == 100 {
		t.Fatalf("%d updates, filer mtime %d; want the change's times saved at once", updates, stored.Attributes.Mtime)
	}
}

// Once the mount is going away, a change saves its directory before it returns,
// and a last save leaves nothing behind.
func TestDirTimesAfterStopAreSavedByTheChange(t *testing.T) {
	wfs, fake, _ := newDirTimesWFS(t)
	wfs.dirTimes.stop()
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	if stored, updates := storedDir(fake); updates != 1 || stored.Attributes.Mtime == 100 {
		t.Fatalf("%d updates, filer mtime %d; want the change's times saved at once", updates, stored.Attributes.Mtime)
	}
	if n := wfs.dirTimes.unsaved(); n != 0 {
		t.Fatalf("%d left unsaved", n)
	}
}

// Unmounting saves the directory times still waiting.
func TestWaitForAsyncFlushSavesDirectoryTimes(t *testing.T) {
	wfs, fake, _ := newDirTimesWFS(t)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	wfs.WaitForAsyncFlush()
	if stored, updates := storedDir(fake); updates != 1 || stored.Attributes.Mtime == 100 {
		t.Fatalf("%d updates, filer mtime %d; want the change's times saved", updates, stored.Attributes.Mtime)
	}
}

// With -writebackCache the mount is the only writer and keeps directory times
// to itself.
func TestWritebackCacheKeepsDirectoryTimesLocal(t *testing.T) {
	wfs, fake, inode := newDirTimesWFS(t)
	wfs.option.WritebackCache = true
	wfs.dirMtimeMap = make(map[uint64]time.Time)
	before := time.Now()
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	saveDirTimesNow(t, wfs)
	if _, updates := storedDir(fake); updates != 0 {
		t.Fatalf("%d updates, want none", updates)
	}
	if shown := dirAttr(t, wfs, inode); shown.Mtime < uint64(before.Unix()) {
		t.Fatalf("the mount shows mtime %d, want the change's", shown.Mtime)
	}
}

// A save that outlasts the wait holds one flush only: a truncate's two flushes
// share the wait, as do the file's later closes.
func TestAwaitDirSavedWaitsOnceForASaveThatDoesNotEnd(t *testing.T) {
	saved := metadataFlushTimeout
	metadataFlushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { metadataFlushTimeout = saved })
	fh := &FileHandle{}
	fh.dirSaved.Store((<-chan struct{})(make(chan struct{})))
	start := time.Now()
	fh.awaitDirSaved()
	if waited := time.Since(start); waited < metadataFlushTimeout {
		t.Fatalf("the first wait took %v", waited)
	}
	start = time.Now()
	fh.awaitDirSaved()
	if waited := time.Since(start); waited >= metadataFlushTimeout {
		t.Fatalf("the second wait took %v", waited)
	}
}
