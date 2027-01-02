package mount

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An unsettled handle has work for a handover: it is not idle.
func TestUnsettledHandleHasUnflushedState(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	flushAppendHandle(wfs, fh)
	if !fh.appendUnsettled {
		t.Fatal("setup: the handle is not unsettled")
	}
	if !wfs.hasUnflushedState(fh) {
		t.Fatal("an unsettled handle reads as having nothing to flush")
	}
}

// copy_file_range that stops partway (here a source read fails after the
// first bytes are buffered) still marks the handle: the buffered bytes are
// not a record.
func TestPartialCopyFileRangeLeavesAppendPath(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.copyBufferPool.New = func() any { return make([]byte, 3) }
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/dir/src"), time.Now().Unix(), false, false, 0, false)
	src, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 6, Inode: srcInode},
		Chunks:     []*filer_pb.FileChunk{{FileId: "9,01637037d6", Offset: 3, Size: 3, ModifiedTsNs: 1}},
	}, 0, 0, false)
	src.RememberPath(util.FullPath("/dir/src"))
	t.Cleanup(func() { wfs.ReleaseHandle(src.fh) })
	if _, err := src.dirtyPages.AddPage(0, []byte("abc"), true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	written, code := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: uint64(fh.fh), OffIn: 0, OffOut: 0, Len: 6})
	if code == fuse.OK && written == 6 {
		t.Fatal("setup: the copy did not stop partway")
	}
	if !fh.dirtyPages.HasWrites() {
		t.Fatalf("setup: the copy buffered nothing (%d, %v)", written, code)
	}
	wantNoAppendCall(t, wfs, fh, fake, "a copy_file_range that stopped partway")
}

// Whether the filer checks the append's conditions cannot be read: the flush
// neither appends nor takes the ordinary path, and the handle keeps its bytes
// for a later flush.
func TestAppendFlushWithUnreadableCapabilitiesKeepsBytes(t *testing.T) {
	quickFlushRetries(t)
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.failConfig.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close with the capabilities unreadable = %v, want EIO", got)
	}
	if a, c := fake.appends.Load(), fake.creates.Load(); a != 0 || c != 0 {
		t.Fatalf("AppendToEntry calls = %d, CreateEntry calls = %d, want none", a, c)
	}
	if !fh.dirtyContent {
		t.Fatal("the handle gave its bytes up")
	}
	fake.failConfig.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush once the capabilities read = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// The flush that could not read them asks again.
func TestAppendFlushReadsTheCapabilitiesAgain(t *testing.T) {
	shortFilerRetry(t)
	quickFlushRetries(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.failConfig.Store(true)
	metadataFlushSleep = func(context.Context, time.Duration) { fake.failConfig.Store(false) } // the filer is back
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// Under -dlm, an O_APPEND open whose filer capabilities cannot be read takes
// the handle lock: without it, its flush may go the ordinary way unlocked.
func TestAppendOpenUnderDlmWithUnreadableCapabilitiesTakesHandleLock(t *testing.T) {
	shortFilerRetry(t)
	wfs, _, fake := newAppendFlush(t, true)
	wfs.option.DefaultPermissions = true
	fake.failConfig.Store(true)
	filers := wfs.option.FilerAddresses
	startFakeFiler(t, wfs, grantingLockFiler{})
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.option.FilerAddresses = filers

	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/other"), time.Now().Unix(), false, false, 0, false)
	fake.mu.Lock()
	fake.stored.Name = "other"
	fake.mu.Unlock()
	fh, _, st := wfs.AcquireHandle(context.Background(), inode, syscall.O_WRONLY|syscall.O_APPEND, 0, 0)
	if st != fuse.OK {
		t.Fatalf("open = %v, want OK", st)
	}
	defer wfs.ReleaseHandle(fh.fh)
	if fh.dlmLock.Load() == nil {
		t.Fatal("O_APPEND open with the filer's capabilities unreadable took no handle lock")
	}
}
