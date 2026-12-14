package mount

import (
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// addRenameRaceDir stores the directory dir on the fake filer and returns the
// inode the mount gives it.
func addRenameRaceDir(wfs *WFS, fake *renameRaceFiler, dir util.FullPath) uint64 {
	_, name := dir.DirAndName()
	fake.mu.Lock()
	fake.entries[dir] = &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0o777 | 1<<31), Uid: 123, Gid: 456, Mtime: 1, Crtime: 1},
	}
	fake.mu.Unlock()
	return wfs.inodeToPath.Lookup(dir, time.Now().Unix(), true, false, 0, true)
}

func checkMovedWithDirectory(t *testing.T, fake *renameRaceFiler, size uint64) {
	t.Helper()
	stored := fake.stored("/checkpoints/run.done/model.bin")
	if stored == nil || stored.GetAttributes().GetFileSize() != size {
		t.Fatalf("/checkpoints/run.done/model.bin = %v, want the file with size %d (writes %+v)", stored, size, fake.recorded())
	}
	if fake.stored("/checkpoints/run/model.bin") != nil || fake.stored("/checkpoints/run") != nil {
		t.Fatalf("the old directory still holds entries (writes %+v)", fake.recorded())
	}
}

// A file created in a directory and not published yet (the create is deferred
// to the first flush) is on no filer when the directory is renamed: the filer
// moved the directory without it, and the flush that followed put the file
// where the filer had to make its directory again, or under a name with none.
// The rename publishes it first, so it moves with the directory.
func TestRenameOfDirectoryPublishesDeferredCreatesBelow(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	checkNoWriteDuringRename(t, fake)
	checkMovedWithDirectory(t, fake, 0)

	// The handle went along: what it writes now is published under the new name.
	markWritten(wfs, out, 4096)
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	checkMovedWithDirectory(t, fake, 4096)
}

// The same file while an fsync is publishing it: the rename waits for that
// create to land instead of having the filer move the directory under it.
func TestRenameOfDirectoryWaitsForFlushInFlightBelow(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")
	createArrived, releaseCreate := fake.holdCreate(t, "model.bin")

	flushed := make(chan fuse.Status, 1)
	go func() { flushed <- flushHandle(wfs, out) }()
	waitFor(t, "the flush reaching the filer", createArrived)

	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	if !stillWaiting(renamed) || fake.renames.Load() != 0 {
		t.Fatal("the rename went ahead while a create below the directory was in flight")
	}
	releaseCreate()

	if st := waitStatus(t, "Flush", flushed); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	checkNoWriteDuringRename(t, fake)
	checkMovedWithDirectory(t, fake, 0)
	var creates int
	for _, w := range fake.recorded() {
		if w.op == "create" {
			creates++
		}
	}
	if creates != 1 {
		t.Fatalf("CreateEntry calls = %d, want the deferred create published once (writes %+v)", creates, fake.recorded())
	}
}

// A flush of a file below the directory that starts while the filer moves the
// directory waits for the rename, then publishes under the new name.
func TestFlushBelowDirectoryDuringRenamePublishesUnderNewName(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	renameArrived, releaseRename := fake.holdRename(t)

	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename reaching the filer", renameArrived)

	markWritten(wfs, out, 4096)
	flushed := make(chan fuse.Status, 1)
	go func() { flushed <- flushHandle(wfs, out) }()
	if !stillWaiting(flushed) {
		t.Fatal("the flush returned while the rename was in flight")
	}
	checkNoWriteDuringRename(t, fake)
	releaseRename()

	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if st := waitStatus(t, "Flush", flushed); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	checkMovedWithDirectory(t, fake, 4096)
}

// A file created in the directory while the filer moves it waits for the
// rename and lands under the new name. Created under the old name, it was in
// no publication of the rename, and its flush wrote where the rename had left
// nothing.
func TestCreateBelowDirectoryDuringRenameLandsUnderNewName(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	renameArrived, releaseRename := fake.holdRename(t)

	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename reaching the filer", renameArrived)

	out := &fuse.CreateOut{}
	created := make(chan fuse.Status, 1)
	go func() {
		created <- wfs.Create(make(chan struct{}), &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: runInode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Flags:    syscall.O_RDWR | syscall.O_CREAT,
			Mode:     0o600,
		}, "model.bin", out)
	}()
	if !stillWaiting(created) {
		t.Fatal("the create returned while the rename of its directory was in flight")
	}
	releaseRename()

	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if st := waitStatus(t, "Create", created); st != fuse.OK {
		t.Fatalf("Create = %v, want OK", st)
	}
	markWritten(wfs, out, 4096)
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	checkMovedWithDirectory(t, fake, 4096)
}

// A closed writeback file whose release has not run yet is still open when
// the rename publishes it. The release that comes during that publication
// must leave the handle to it instead of tearing it down under the upload.
func TestRenameOfDirectoryKeepsHandleItPublishes(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	wfs.option.WritebackCache = true
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")
	// The close defers its flush to the release.
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	createArrived, releaseCreate := fake.holdCreate(t, "model.bin")

	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename's publication reaching the filer", createArrived)

	wfs.ReleaseHandle(FileHandleId(out.Fh))
	if _, found := wfs.fhMap.FindFileHandle(out.NodeId); !found {
		t.Fatal("the release tore the handle down while the rename was publishing it")
	}
	releaseCreate()

	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if _, found := wfs.fhMap.FindFileHandle(out.NodeId); found {
		t.Fatal("the handle outlived its last release")
	}
	checkMovedWithDirectory(t, fake, 0)
}

func TestRenameOfDirectoryLeavesFailedPublicationToTheDrain(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	wfs.option.WritebackCache = true
	wfs.pendingAsyncFlush = map[uint64]chan struct{}{}
	wfs.asyncFlushCh = make(chan *asyncFlushItem, 1)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	createArrived, releaseCreate := fake.holdCreate(t, "model.bin")

	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename's publication reaching the filer", createArrived)

	wfs.ReleaseHandle(FileHandleId(out.Fh))
	fake.mu.Lock()
	fake.failCreate = status.Error(codes.PermissionDenied, "refused")
	fake.mu.Unlock()
	releaseCreate()

	if st := waitStatus(t, "Rename", renamed); st == fuse.OK {
		t.Fatal("Rename = OK, want the publication's failure")
	}
	select {
	case item := <-wfs.asyncFlushCh:
		if item.fh.inode != out.NodeId {
			t.Fatalf("drain got inode %d, want %d", item.fh.inode, out.NodeId)
		}
	default:
		t.Fatal("the closed file was torn down instead of left to the drain")
	}
}
