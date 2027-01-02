package mount

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// heldFileFiler serves one regular file whose -dlm lock another mount holds.
type heldFileFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (heldFileFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: 99, Crtime: 1}}}, nil
}

func (heldFileFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: "lock already owned by other"}, nil
}

// A write open waiting under -dlm for another mount's writer stops when the
// open is interrupted, and leaves no handle behind.
func TestDlmWriteOpenStopsWaitingWhenInterrupted(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.DefaultPermissions = true
	startFakeFiler(t, wfs, heldFileFiler{})
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), 1, false, false, 0, false)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, _, st := wfs.AcquireHandle(ctx, inode, syscall.O_WRONLY, 0, 0)
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("open returned %v after it was interrupted", elapsed)
	}
	if st != fuse.EINTR {
		t.Fatalf("open = %v, want EINTR", st)
	}
	if _, found := wfs.fhMap.FindFileHandle(inode); found {
		t.Fatal("the interrupted open left its handle")
	}
}

// wholeFileLocks is a filer that grants the lock of a file to one holder and
// refuses all others, those of the same mount too, until it is given back.
type wholeFileLocks struct {
	*createEntryTestServer
	mu       sync.Mutex
	held     map[string]string
	given    int
	refused  chan string
	granting func(name string) // runs before a lock is given
	renaming func()            // runs in a rename, which then fails
	noServer bool              // no lock server is there
}

func (f *wholeFileLocks) DistributedLock(ctx context.Context, r *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	if f.noServer {
		return &filer_pb.LockResponse{Error: "no lock server found"}, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	token, held := f.held[r.Name]
	if held && token != r.RenewToken {
		select {
		case f.refused <- r.Name:
		default:
		}
		return &filer_pb.LockResponse{Error: "lock already owned by " + r.Owner, LockOwner: r.Owner}, nil
	}
	if !held {
		f.given++
		token = fmt.Sprintf("token %d", f.given)
		f.held[r.Name] = token
		if f.granting != nil {
			f.mu.Unlock()
			f.granting(r.Name)
			f.mu.Lock()
		}
	}
	return &filer_pb.LockResponse{RenewToken: token, LockOwner: r.Owner}, nil
}

func (f *wholeFileLocks) DistributedUnlock(ctx context.Context, r *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.held[r.Name] == r.RenewToken {
		delete(f.held, r.Name)
	}
	return &filer_pb.UnlockResponse{}, nil
}

func (f *wholeFileLocks) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	f.renaming()
	return status.Error(codes.PermissionDenied, "no rename here")
}

func (f *wholeFileLocks) holds(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held[name] != ""
}

func newWholeFileLocks(t *testing.T, files ...string) (*WFS, *wholeFileLocks) {
	wfs, server := newCreateTestWFS(t)
	wfs.option.DefaultPermissions = true
	server.lookupEntry = func(r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
		for i, name := range files {
			if r.Name == name {
				return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: name,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: uint64(90 + i), Crtime: 1}}}, nil
			}
		}
		return nil, filer_pb.ErrNotFound
	}
	filer := &wholeFileLocks{createEntryTestServer: server, held: map[string]string{}, refused: make(chan string, 1)}
	startFakeFiler(t, wfs, filer)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	return wfs, filer
}

// openToWrite opens inode in the background. The open ends with the test.
func openToWrite(t *testing.T, wfs *WFS, inode uint64) chan FileHandleId {
	ctx, cancel := context.WithCancel(context.Background())
	opened, ended := make(chan FileHandleId, 1), make(chan struct{})
	t.Cleanup(func() { cancel(); <-ended })
	go func() {
		defer close(ended)
		if _, openFh, code := wfs.AcquireHandle(ctx, inode, syscall.O_RDWR, 0, 0); code == fuse.OK {
			opened <- openFh
		} else if ctx.Err() == nil {
			t.Errorf("open: %v", code)
		}
	}()
	return opened
}

func mustOpen(t *testing.T, opened chan FileHandleId) FileHandleId {
	t.Helper()
	select {
	case openFh := <-opened:
		return openFh
	case <-time.After(5 * time.Second):
		t.Fatal("an open waits for a lock that its own file handle holds")
		return 0
	}
}

// Two write opens of a file that come together share one handle, and its lock is
// given back at the last close. The second one asked the filer for the lock that
// the first had got meanwhile, and waited for its own close.
func TestDlmWriteOpensThatComeTogether(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	var second chan FileHandleId
	filer.granting = func(string) {
		second = openToWrite(t, wfs, inode)
		select {
		case <-filer.refused:
		case <-time.After(300 * time.Millisecond):
		}
	}
	first := mustOpen(t, openToWrite(t, wfs, inode))
	other := mustOpen(t, second)
	wfs.ReleaseHandle(first)
	if !filer.holds("/file") {
		t.Fatal("the lock was given back with the file still open for writing")
	}
	wfs.ReleaseHandle(other)
	if filer.holds("/file") {
		t.Fatal("the lock was not given back at the last close")
	}
}

// A create takes the lock before the file has a handle, and puts it on the
// handle after others can open the file.
func TestDlmWriteOpenOfAFileBeingCreated(t *testing.T) {
	wfs, filer := newWholeFileLocks(t)
	var second chan FileHandleId
	applyWhenCreateHandleIsVisible(t, func(fh *FileHandle) {
		second = openToWrite(t, wfs, fh.inode)
		<-filer.refused
	})
	fh := createForWrite(t, wfs, "file")
	wfs.ReleaseHandle(mustOpen(t, second))
	if !filer.holds("/file") {
		t.Fatal("the lock was given back with the file still open for writing")
	}
	wfs.ReleaseHandle(fh.fh)
}

// A rename over an open file borrows the lock of its handle, and gives it back
// when the filer refuses the rename.
func TestDlmWriteOpenWhileARenameHasTheLock(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file", "other")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	wfs.inodeToPath.Lookup("/other", 1, false, false, 91, false)
	first := mustOpen(t, openToWrite(t, wfs, inode))
	var second chan FileHandleId
	filer.renaming = func() {
		if second == nil {
			second = openToWrite(t, wfs, inode)
			<-filer.refused
		}
	}
	if code := wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: 1}, "other", "file"); code == fuse.OK || second == nil {
		t.Fatalf("rename = %v, want the filer's refusal", code)
	}
	wfs.ReleaseHandle(mustOpen(t, second))
	wfs.ReleaseHandle(first)
}

// A rename takes the lock of a handle along to the new path while a create there
// has that path's lock: the create gives its own back, and the rename gets it.
func TestDlmCreateWhereARenameTakesTheLock(t *testing.T) {
	wfs, filer := newWholeFileLocks(t)
	moved := make(chan struct{})
	applyWhenCreateHandleIsVisible(t, func(fh *FileHandle) {
		wfs.inodeToPath.AddPath(fh.inode, "/old")
		fh.dlmLock.Store(wfs.lockClient.NewBlockingLongLivedLock("/old", "mount", time.Minute))
		go func() {
			defer close(moved)
			wfs.moveRenamedLocally("/old", "/file", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644}}}, fh.inode, "", nil, 0)
		}()
		<-filer.refused
	})
	created := make(chan *FileHandle, 1)
	go func() { created <- createForWrite(t, wfs, "file") }()
	select {
	case fh := <-created:
		<-moved
		if filer.holds("/old") || !filer.holds("/file") {
			t.Fatal("the lock did not go along with the file")
		}
		wfs.ReleaseHandle(fh.fh)
		if filer.holds("/file") {
			t.Fatal("the lock was not given back at the last close")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the create waits for the rename, which waits for the lock of the create")
	}
}

// A write open can find a file at its new path, and lock it there, before the
// rename that moved it comes to the handle's lock.
func TestDlmRenameOfAFileLockedAtItsNewPath(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	openFh := mustOpen(t, openToWrite(t, wfs, inode))
	wfs.inodeToPath.AddPath(inode, "/old")
	moved := make(chan struct{})
	go func() {
		defer close(moved)
		wfs.moveRenamedLocally("/old", "/file", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0100644}}}, inode, "", nil, 0)
	}()
	select {
	case <-moved:
	case <-time.After(5 * time.Second):
		t.Fatal("the rename waits for a lock that the file handle holds")
	}
	if !filer.holds("/file") {
		t.Fatal("the rename gave the lock back with the file still open for writing")
	}
	wfs.ReleaseHandle(openFh)
	if filer.holds("/file") {
		t.Fatal("the lock was not given back at the last close")
	}
}

// Without a lock server, the opens that wait for the one that asks fail with it,
// not one after the other.
func TestDlmWriteOpensWithoutALockServerFailTogether(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	filer.noServer = true
	wfs.lockClient.NoServerWait = 2 * time.Second
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	started := time.Now()
	codes := make(chan fuse.Status, 4)
	for range cap(codes) {
		go func() {
			_, _, code := wfs.AcquireHandle(context.Background(), inode, syscall.O_RDWR, 0, 0)
			codes <- code
		}()
	}
	for range cap(codes) {
		if code := <-codes; code != fuse.Status(syscall.EAGAIN) {
			t.Errorf("open = %v, want EAGAIN", code)
		}
	}
	if took := time.Since(started); took > 4*time.Second {
		t.Fatalf("the opens took %v, one after the other", took)
	}
}

// The open that gets the lock reads the entry after it, for what the mount that
// had the lock before wrote. Another open does not go on without that.
func TestDlmWriteOpenWaitsForTheEntryAfterTheLock(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	lookup := filer.lookupEntry
	var second chan FileHandleId
	early := false
	filer.lookupEntry = func(r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
		if r.Name == "file" && filer.holds("/file") && second == nil {
			second = openToWrite(t, wfs, inode)
			select {
			case openFh := <-second:
				early = true
				second <- openFh
			case <-time.After(300 * time.Millisecond):
			}
		}
		return lookup(r)
	}
	first := mustOpen(t, openToWrite(t, wfs, inode))
	if second == nil {
		t.Fatal("the entry was not read after the lock")
	}
	wfs.ReleaseHandle(mustOpen(t, second))
	wfs.ReleaseHandle(first)
	if early {
		t.Fatal("the second open went on with the entry from before the lock")
	}
}

// An interrupted open ends while a read has the handle.
func TestDlmInterruptedWriteOpenDoesNotWaitForARead(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	fh, readFh, code := wfs.AcquireHandle(context.Background(), inode, syscall.O_RDONLY, 0, 0)
	if code != fuse.OK {
		t.Fatalf("open to read: %v", code)
	}
	defer wfs.ReleaseHandle(readFh)
	filer.mu.Lock()
	filer.held["/file"] = "another mount"
	filer.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ended := make(chan fuse.Status, 1)
	go func() {
		_, _, code := wfs.AcquireHandle(ctx, inode, syscall.O_RDWR, 0, 0)
		ended <- code
	}()
	<-filer.refused
	reading := wfs.fhLockTable.AcquireLock("read", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, reading)
	cancel()
	select {
	case code := <-ended:
		if code != fuse.EINTR {
			t.Fatalf("open = %v, want EINTR", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the interrupted open waits for the read")
	}
}

// An open that is interrupted while it reads the entry after the lock leaves that
// to the open that waits for it.
func TestDlmInterruptedReadAfterTheLock(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lookup := filer.lookupEntry
	opened := make(chan chan FileHandleId, 1)
	var reads atomic.Int32
	filer.lookupEntry = func(r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
		if r.Name == "file" && filer.holds("/file") && reads.Add(1) == 1 {
			opened <- openToWrite(t, wfs, inode)
			time.Sleep(300 * time.Millisecond) // the second open waits for the first
			cancel()
		}
		return lookup(r)
	}
	if _, _, code := wfs.AcquireHandle(ctx, inode, syscall.O_RDWR, 0, 0); code != fuse.EINTR {
		t.Errorf("interrupted open = %v, want EINTR", code)
	}
	second := mustOpen(t, <-opened)
	if reads.Load() < 2 {
		t.Error("the second open went on with the entry from before the lock")
	}
	wfs.ReleaseHandle(second)
	if filer.holds("/file") {
		t.Error("the lock was not given back at the last close")
	}
}

// A rename that comes before or during the read after the lock takes the file to
// another path. What the old one names by then is not read into the handle.
func TestDlmReadAfterTheLockOfARenamedFile(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(fmt.Sprintf("during the read %v", during), func(t *testing.T) {
			wfs, filer := newWholeFileLocks(t, "file")
			inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			rename := func() {
				wfs.moveRenamedLocally("/file", "/moved", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "moved",
					Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: 90, Crtime: 1}}}, inode, "", nil, 0)
			}
			opened := make(chan chan FileHandleId, 1)
			var reads atomic.Int32
			filer.lookupEntry = func(r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
				size, version := uint64(10), int64(1)
				if filer.holds("/file") || filer.holds("/moved") {
					size, version = 20, 2
					switch reads.Add(1) {
					case 1:
						opened <- openToWrite(t, wfs, inode)
						time.Sleep(300 * time.Millisecond) // the second open waits for the first
						if !during {
							rename()
						}
						cancel()
					case 2:
						if during {
							rename()
						}
					}
					if r.Name == "file" {
						size, version = 99, 3 // another file took the name
					}
				}
				return &filer_pb.LookupDirectoryEntryResponse{LogTsNs: version, Entry: &filer_pb.Entry{Name: r.Name,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: 90, Crtime: 1, FileSize: size}}}, nil
			}
			if _, _, code := wfs.AcquireHandle(ctx, inode, syscall.O_RDWR, 0, 0); code != fuse.EINTR {
				t.Errorf("interrupted open = %v, want EINTR", code)
			}
			second := mustOpen(t, <-opened)
			if size := wfs.GetHandle(second).GetEntry().GetEntry().Attributes.FileSize; size != 20 {
				t.Errorf("the handle has a file of %d bytes, want the 20 of the renamed one", size)
			}
			wfs.ReleaseHandle(second)
			if filer.holds("/file") || filer.holds("/moved") {
				t.Error("a lock was not given back at the last close")
			}
		})
	}
}

// A rename finds no lock to take along while a write open waits for another mount's.
// The open locks the file where it is by then, not where it was.
func TestDlmWriteOpenThatWaitsDuringARename(t *testing.T) {
	for _, peer := range []bool{false, true} {
		t.Run(fmt.Sprintf("by another mount %v", peer), func(t *testing.T) {
			wfs, filer := newWholeFileLocks(t, "file", "moved")
			inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
			filer.held["/file"] = "another mount"
			opened := openToWrite(t, wfs, inode)
			<-filer.refused
			if peer {
				wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/file", RenamedTo: "/moved", TsNs: 5, Inode: 90, Crtime: 1})
			} else {
				moveFileLocally(wfs, inode)
			}
			filer.mu.Lock()
			delete(filer.held, "/file")
			filer.mu.Unlock()
			closeWithLockAtMoved(t, wfs, filer, mustOpen(t, opened))
		})
	}
}

// A rename that has moved the file, and comes to its lock only after the open was
// given the one of the old path, takes that along or finds none. The handle has the
// lock of the new path either way.
func TestDlmWriteOpenAndRenameMeetAtTheLock(t *testing.T) {
	wfs, filer := newWholeFileLocks(t, "file", "moved")
	inode := wfs.inodeToPath.Lookup("/file", 1, false, false, 90, false)
	fh, readFh, code := wfs.AcquireHandle(context.Background(), inode, syscall.O_RDONLY, 0, 0)
	if code != fuse.OK {
		t.Fatalf("open to read: %v", code)
	}
	defer wfs.ReleaseHandle(readFh)
	moved := make(chan struct{})
	var reading *util.ActiveLock
	filer.granting = func(name string) {
		if name != "/file" {
			return
		}
		reading = wfs.fhLockTable.AcquireLock("read", fh.fh, util.SharedLock)
		go func() {
			defer close(moved)
			moveFileLocally(wfs, inode)
		}()
		for fh.FullPath() != "/moved" {
			time.Sleep(time.Millisecond)
		}
	}
	opened := openToWrite(t, wfs, inode)
	for fh.dlmLock.Load() == nil {
		time.Sleep(time.Millisecond)
	}
	wfs.fhLockTable.ReleaseLock(fh.fh, reading)
	openFh := mustOpen(t, opened)
	select {
	case <-moved:
	case <-time.After(5 * time.Second):
		t.Fatal("the rename waits for a lock that the file handle holds")
	}
	if key := fh.dlmLock.Load().Key(); key != "/moved" || filer.holds("/file") || !filer.holds("/moved") {
		t.Errorf("the handle has the lock of %s, want /moved", key)
	}
	wfs.ReleaseHandle(openFh)
}

func moveFileLocally(wfs *WFS, inode uint64) {
	wfs.moveRenamedLocally("/file", "/moved", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "moved",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: 90, Crtime: 1}}}, inode, "", nil, 0)
}

func closeWithLockAtMoved(t *testing.T, wfs *WFS, filer *wholeFileLocks, openFh FileHandleId) {
	t.Helper()
	if filer.holds("/file") || !filer.holds("/moved") {
		t.Errorf("lock on /file %v, on /moved %v, want the one of the file's path", filer.holds("/file"), filer.holds("/moved"))
	}
	wfs.ReleaseHandle(openFh)
	if filer.holds("/file") || filer.holds("/moved") {
		t.Error("a lock was not given back at the last close")
	}
}
