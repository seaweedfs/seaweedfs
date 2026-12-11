package mount

import (
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Data that is not an append, reaching an O_APPEND handle by another call,
// takes the handle off the append path: AppendToEntry would move it to the
// stored end.

func wantNoAppendCall(t *testing.T, wfs *WFS, fh *FileHandle, fake *appendFiler, what string) {
	t.Helper()
	code := flushAppendHandle(wfs, fh)
	if got := fake.appends.Load(); got != 0 {
		t.Fatalf("after %s, AppendToEntry calls = %d, want 0: it places the data at the stored end", what, got)
	}
	if got := fake.creates.Load(); got == 0 {
		t.Fatalf("after %s, close = %v with no CreateEntry: the ordinary flush did not run", what, code)
	}
}

// A write without O_APPEND past the end (pwrite on another open of the file).
func TestFlaglessWritePastEndLeavesAppendPath(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	end := int64(filer.FileSize(fh.GetEntry().GetEntry()))
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: uint64(end + 100), Size: 4, Flags: syscall.O_WRONLY}
	if _, code := wfs.Write(nil, in, []byte("hole")); code != fuse.OK {
		t.Fatalf("write = %v", code)
	}
	wantNoAppendCall(t, wfs, fh, fake, "a write without O_APPEND past the end")
}

// copy_file_range into the file, here over its first bytes.
func TestCopyFileRangeIntoAppendHandleLeavesAppendPath(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.copyBufferPool.New = func() any { return make([]byte, 1024) }
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/dir/src"), time.Now().Unix(), false, false, 0, false)
	src, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name: "src", Content: []byte("abcdef"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 6, Inode: srcInode},
	}, 0, 0, false)
	src.RememberPath(util.FullPath("/dir/src"))
	t.Cleanup(func() { wfs.ReleaseHandle(src.fh) })
	written, code := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: uint64(fh.fh), OffIn: 0, OffOut: 0, Len: 3})
	if code != fuse.OK || written != 3 {
		t.Fatalf("copy_file_range = %d, %v", written, code)
	}
	wantNoAppendCall(t, wfs, fh, fake, "copy_file_range")
}

// fallocate that grows the file: the size it sets is not a record.
func TestGrowingFallocateLeavesAppendPath(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	size := filer.FileSize(fh.GetEntry().GetEntry())
	in := &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: 0, Length: size + 4096}
	if code := wfs.Fallocate(nil, in); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	wantNoAppendCall(t, wfs, fh, fake, "a growing fallocate")
}

// fallocate with KEEP_SIZE changes no byte and no size: the record still goes
// through the append.
func TestKeepSizeFallocateKeepsAppendPath(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	size := filer.FileSize(fh.GetEntry().GetEntry())
	in := &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: 0, Length: size + 4096, Mode: FALLOC_FL_KEEP_SIZE}
	if code := wfs.Fallocate(nil, in); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}
