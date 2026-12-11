package mount

import (
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An attribute change made through an O_APPEND handle with bytes not yet
// flushed waits for the flush, which publishes the record through
// AppendToEntry. The record lands after the peer's, once, and the change is
// in the stored entry too.

func wantNoOrdinaryRecord(t *testing.T, fake *appendFiler) {
	t.Helper()
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: the record goes through the append", got)
	}
}

func TestAppendWithChmodKeepsRecordAndMode(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mode = fh.inode, fuse.FATTR_MODE, 0600
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("fchmod = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	wantNoOrdinaryRecord(t, fake)
	if mode := fake.entry().GetAttributes().GetFileMode() & 0777; mode != 0600 {
		t.Fatalf("stored mode = %o, want 600", mode)
	}
}

// The filer's append does not move a ctime ahead of its clock back, and
// neither does the replay of a chmod made on a mount whose clock is ahead.
func TestAppendWithChmodKeepsLaterCtime(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fchmodAppendHandle(t, wfs, fh, 0600)
	ahead := time.Now().Add(time.Hour)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Attributes.Ctime, e.Attributes.CtimeNs = ahead.Unix(), int32(ahead.Nanosecond())
	})
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	if a := fake.entry().GetAttributes(); a.GetCtime() != ahead.Unix() || a.GetCtimeNs() != int32(ahead.Nanosecond()) {
		t.Fatalf("stored ctime = %d.%09d, want the chmod's %d.%09d", a.GetCtime(), a.GetCtimeNs(), ahead.Unix(), ahead.Nanosecond())
	}
}

func TestAppendWithUtimesKeepsRecordAndMtime(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	const set = 1600000000
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mtime = fh.inode, fuse.FATTR_MTIME, set
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("futimens = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	wantNoOrdinaryRecord(t, fake)
	if mtime := fake.entry().GetAttributes().GetMtime(); mtime != set {
		t.Fatalf("stored mtime = %d, want %d (set after the write)", mtime, set)
	}
}

func TestAppendWithSetxattrKeepsRecordAndXattr(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, "user.k", []byte("v")); code != fuse.OK {
		t.Fatalf("fsetxattr = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	wantNoOrdinaryRecord(t, fake)
	if v := string(fake.entry().GetExtended()[XATTR_PREFIX+"user.k"]); v != "v" {
		t.Fatalf("stored xattr user.k = %q, want %q", v, "v")
	}
}

func fchmodAppendHandle(t *testing.T, wfs *WFS, fh *FileHandle, mode uint32) {
	t.Helper()
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mode = fh.inode, fuse.FATTR_MODE, mode
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("fchmod = %v", code)
	}
}

func wantStoredMode(t *testing.T, fake *appendFiler, want uint32) {
	t.Helper()
	if mode := fake.entry().GetAttributes().GetFileMode() & 0777; mode != want {
		t.Fatalf("stored mode = %o, want %o", mode, want)
	}
}

// The record is placed and the entry cannot be read after it: the mode
// changed before the flush waits for the settling flush, which publishes it
// over the stored entry.
func TestAppendWithChmodAndUnreadableEntryKeepsMode(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fchmodAppendHandle(t, wfs, fh, 0600)
	fake.failLookups.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	fake.failLookups.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush after the filer came back = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	wantNoOrdinaryRecord(t, fake)
	wantStoredMode(t, fake, 0600)
}

// A mode changed after an append of unknown outcome is published by the
// flush that settles the handle.
func TestUnsettledAppendKeepsLaterChmod(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	fchmodAppendHandle(t, wfs, fh, 0600)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush after the filer came back = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	wantNoOrdinaryRecord(t, fake)
	wantStoredMode(t, fake, 0600)
}

// A size set by a growing fallocate after an append of unknown outcome is
// given up with an error, as bytes written then are.
func TestUnsettledAppendGivesUpLaterFallocate(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	in := &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: 0, Length: 4096}
	if code := wfs.Fallocate(nil, in); code != fuse.OK {
		t.Fatalf("fallocate = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush after the filer came back = %v, want EIO: the size set since is given up", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// An xattr set through the handle goes out after the record over the stored
// entry, which another mount changed since: the one it added stays, and the
// one it removed is not brought back.
func TestAppendWithSetxattrKeepsPeerXattrChanges(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	gone := XATTR_PREFIX + "user.e"
	base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	base.Extended = map[string][]byte{gone: []byte("e")}
	fh.setAuthoritativeBase(base)
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Extended = map[string][]byte{gone: []byte("e")} })
	fake.mu.Lock()
	fake.stored.Extended = map[string][]byte{XATTR_PREFIX + "user.b": []byte("b")}
	fake.mu.Unlock()

	if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, "user.a", []byte("a")); code != fuse.OK {
		t.Fatalf("fsetxattr = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	got := fake.entry().GetExtended()
	if string(got[XATTR_PREFIX+"user.a"]) != "a" || string(got[XATTR_PREFIX+"user.b"]) != "b" {
		t.Fatalf("stored xattrs = %v, want user.a and the peer's user.b", got)
	}
	if _, found := got[gone]; found {
		t.Fatalf("stored xattrs = %v: the one the peer removed came back", got)
	}
}

// Where a chown by a user clears the set-id bits itself, a group change made
// through the handle goes out with the cleared mode, not over the stored one.
func TestAppendWithChgrpKeepsSetIdCleared(t *testing.T) {
	if !chownKillsSetId(runtime.GOOS, 1000, false) {
		t.Skip("the kernel sends the cleared mode with the chown here")
	}
	wfs, fh, fake := newAppendFlush(t, true)
	fake.mu.Lock()
	fake.stored.Attributes.FileMode = 0102755
	fake.mu.Unlock()
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0102755 })
	base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	base.Attributes.FileMode = 0102755
	fh.setAuthoritativeBase(base)

	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Gid = fh.inode, fuse.FATTR_GID, 2000
	in.Caller.Uid = 1000
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("fchown = %v", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	stored := fake.entry().GetAttributes()
	if stored.GetGid() != 2000 || stored.GetFileMode()&0o6000 != 0 {
		t.Fatalf("stored gid %d mode %o, want gid 2000 without the set-id bits", stored.GetGid(), stored.GetFileMode())
	}
}
