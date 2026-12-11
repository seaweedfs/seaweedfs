package mount

import (
	"context"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Under -dlm an O_APPEND open on a filer that checks the append conditions
// holds no handle lock. A change through it that is not an append publishes
// through the ordinary flush, which needs the lock: the handle publishes its
// records through the append path first, takes the lock, reads the stored
// entry, then makes the change. No flush is refused, and the other mount's
// record and this one's are both in the file.

// newDlmAppendFlush is newAppendFlush with -dlm on: the handle holds no lock,
// as an O_APPEND open against a filer with the append conditions.
func newDlmAppendFlush(t *testing.T) (*WFS, *FileHandle, *appendFiler) {
	t.Helper()
	wfs, fh, fake := newAppendFlush(t, true)
	filers := wfs.option.FilerAddresses
	startFakeFiler(t, wfs, grantingLockFiler{})
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.option.FilerAddresses = filers
	if fh.dlmLock != nil {
		t.Fatal("setup: the O_APPEND handle holds a lock")
	}
	t.Cleanup(func() {
		if fh.dlmLock != nil {
			fh.dlmLock.Stop()
		}
	})
	return wfs, fh, fake
}

func wantRecordsThenSize(t *testing.T, fake *appendFiler, size uint64) {
	t.Helper()
	stored := fake.entry()
	if len(stored.Chunks) != 3 || stored.Chunks[1].GetFileIdString() != peerChunkFid {
		t.Fatalf("stored chunks = %v, want the first record, the peer's, then this mount's", stored.Chunks)
	}
	if got := stored.Attributes.FileSize; got != size {
		t.Fatalf("stored size = %d, want %d", got, size)
	}
}

func TestDlmAppendHandleGrowingFallocateTakesLock(t *testing.T) {
	wfs, fh, fake := newDlmAppendFlush(t)
	records := uint64(len(firstRecord) + len(peerRecord) + len(ownRecord))
	in := &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Length: records + 4096}
	if code := wfs.Fallocate(nil, in); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	if fh.dlmLock == nil {
		t.Fatal("the handle took no lock before its change that is not an append")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: the record goes through the append", got)
	}
	wantRecordsThenSize(t, fake, records+4096)
}

func TestDlmAppendHandleTruncateTakesLock(t *testing.T) {
	wfs, fh, fake := newDlmAppendFlush(t)
	records := uint64(len(firstRecord) + len(peerRecord) + len(ownRecord))
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Fh, in.Valid, in.Size = fh.inode, uint64(fh.fh), fuse.FATTR_SIZE|fuse.FATTR_FH, records+100
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("ftruncate = %v", code)
	}
	if fh.dlmLock == nil {
		t.Fatal("the handle took no lock before its change that is not an append")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	wantRecordsThenSize(t, fake, records+100)
}

// Without -dlm there is no lock to take: the growing fallocate leaves the
// append path as before.
func TestAppendHandleWithoutDlmTakesNoLockForChange(t *testing.T) {
	wfs, fh, _ := newAppendFlush(t, true)
	size := filer.FileSize(fh.GetEntry().GetEntry())
	if code := wfs.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Length: size + 4096}); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	if fh.dlmLock != nil {
		t.Fatal("a lock was taken without -dlm")
	}
}

// A write without O_APPEND or a copy_file_range comes through an open without
// the flag, and that open takes the lock for the shared handle.
func TestDlmOpenWithoutAppendLocksSharedHandle(t *testing.T) {
	wfs, fh, _ := newDlmAppendFlush(t)
	wfs.option.DefaultPermissions = true
	path, _ := wfs.inodeToPath.GetPath(fh.inode)
	if path != util.FullPath("/dir/file") {
		t.Fatalf("setup: path %q", path)
	}
	other, _, st := wfs.AcquireHandle(context.Background(), fh.inode, syscall.O_WRONLY, 0, 0)
	if st != fuse.OK {
		t.Fatalf("open = %v", st)
	}
	defer wfs.ReleaseHandle(other.fh)
	if other != fh {
		t.Fatal("setup: the open did not share the handle")
	}
	if fh.dlmLock == nil {
		t.Fatal("an open without O_APPEND under -dlm left the shared handle without the lock")
	}
}
