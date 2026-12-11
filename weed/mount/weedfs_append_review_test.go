package mount

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func chmodHandle(t *testing.T, wfs *WFS, fh *FileHandle, mode uint32) {
	t.Helper()
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mode = fh.inode, fuse.FATTR_MODE, mode
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("fchmod = %v", code)
	}
}

// The append is placed, and the read of the stored entry after it fails: a
// chmod made before the close is not lost. Nothing goes to the filer until
// the stored entry is read and adopted; the next flush then publishes the
// mode over it.
func TestAppendChmodSurvivesFailedReadback(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	chmodHandle(t, wfs, fh, 0600)
	fake.failLookups.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close with the readback failing = %v, want EIO", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d before the stored entry was adopted, want 0", got)
	}
	fake.failLookups.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush once the entry reads = %v, want OK", got)
	}
	if mode := fake.entry().GetAttributes().GetFileMode() & 0777; mode != 0600 {
		t.Fatalf("stored mode = %o, want 600: the chmod was dropped with the unknown outcome", mode)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// After an append of unknown outcome, a growing fallocate and a chmod on the
// handle: the settle cannot keep a size set over an entry the handle did not
// know, so the flush reports it instead of returning OK with nothing stored.
func TestUnsettledAppendThenFallocateAndChmodIsReported(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	size := filer.FileSize(fh.GetEntry().GetEntry())
	if code := wfs.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Length: size + 4096}); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	chmodHandle(t, wfs, fh, 0600)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO: the size and mode set after the unknown outcome were not stored", got)
	}
}

// A peer replaces the file right after this mount's record is placed. The
// close reports the append's own success: the record was placed in the file
// the handle had open. The handle keeps that file's identity, so its next
// append is refused, and the new file is not touched.
func TestAppendThenReplaceKeepsHandleIdentity(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	replacement := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: appendFileInode + 200}}
	fake.mu.Lock()
	fake.replaceAfterAppend = replacement
	fake.mu.Unlock()
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record was placed", got)
	}
	end := int64(filer.FileSize(fh.GetEntry().GetEntry()))
	if _, err := fh.dirtyPages.AddPage(end, laterRecord, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileSize = uint64(end) + uint64(len(laterRecord)) })
	fh.dirtyMetadata, fh.dirtyContent = true, true
	if got := flushAppendHandle(wfs, fh); got == fuse.OK {
		t.Fatal("the next append through the replaced file's handle succeeded")
	}
	if stored := fake.entry(); !proto.Equal(stored, replacement) {
		t.Fatalf("the replacement file changed: %v", stored)
	}
	if got := fake.lastAppend.GetExpectedInode(); got != appendFileInode {
		t.Fatalf("the next append expected inode %d, want the opened file's %d", got, appendFileInode)
	}
}

// A setxattr through the handle, while a peer adds one key and removes
// another: the stored entry keeps the peer's changes and gets this handle's.
func TestAppendSetxattrKeepsPeerXattrChanges(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	withXattrs := func() *filer_pb.Entry {
		e := appendBaseEntry()
		e.Extended = map[string][]byte{XATTR_PREFIX + "user.e": []byte("old")}
		return e
	}
	fake.mu.Lock()
	fake.stored = withXattrs()
	fake.mu.Unlock()
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, withXattrs(), 4000, 0, true)
	fh.setAuthoritativeBase(withXattrs())
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })
	fake.mu.Lock()
	fake.stored.Extended = map[string][]byte{XATTR_PREFIX + "user.b": []byte("peer")}
	fake.mu.Unlock()
	peerAppends(fake)
	writeOwnRecord(t, fh)
	if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, "user.a", []byte("mine")); code != fuse.OK {
		t.Fatalf("fsetxattr = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	got := fake.entry().GetExtended()
	if string(got[XATTR_PREFIX+"user.a"]) != "mine" {
		t.Fatalf("stored xattrs %v lack this handle's user.a", got)
	}
	if string(got[XATTR_PREFIX+"user.b"]) != "peer" {
		t.Fatalf("stored xattrs %v lost the peer's user.b", got)
	}
	if _, ok := got[XATTR_PREFIX+"user.e"]; ok {
		t.Fatalf("stored xattrs %v put back user.e, which the peer removed", got)
	}
}

// A chown through a dirty handle may clear set-id bits, a mode change: it is
// noted with the ownership so it is put back over the adopted entry.
func TestDeferredChownNotesMode(t *testing.T) {
	wfs, fh, _ := newAppendFlush(t, true)
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Gid = fh.inode, fuse.FATTR_GID, 456
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("fchown = %v", code)
	}
	if fh.pendingAttrs&fuse.FATTR_MODE == 0 {
		t.Fatalf("pending attributes %#x lack the mode a chown can change", fh.pendingAttrs)
	}
}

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

// The append is placed and the read after it hangs: the read has its own
// bound, so the close returns (as an unknown outcome) instead of holding the
// handle's lock for the filer's retries.
func TestAppendReadbackIsBounded(t *testing.T) {
	prev := appendReadbackWait
	appendReadbackWait = 300 * time.Millisecond
	t.Cleanup(func() { appendReadbackWait = prev })
	wfs, fh, fake := newAppendFlush(t, true)
	fake.hangLookups.Store(true)
	start := time.Now()
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close with the readback hanging = %v, want EIO", got)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("close took %v with the readback hanging, want it bounded near %v", took, appendReadbackWait)
	}
	if !fh.appendUnsettled {
		t.Fatal("the handle is not unsettled after a readback that did not answer")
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
	if fh.dlmLock == nil {
		t.Fatal("O_APPEND open with the filer's capabilities unreadable took no handle lock")
	}
}
