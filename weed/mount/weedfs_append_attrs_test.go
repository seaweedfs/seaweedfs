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
	fake.bareReply = true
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

// A chown that clears the set-ID bits is no chmod: the permission bits that a peer took
// away before the append stay away.
func TestAppendWithChgrpKeepsAPeersChmod(t *testing.T) {
	for name, tc := range map[string]struct{ valid, want uint32 }{
		"chgrp":        {fuse.FATTR_GID | fuse.FATTR_MODE, 0o600},
		"chgrp, chmod": {fuse.FATTR_MODE, 0o666},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, true)
			base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
			base.Attributes.FileMode = 0102666
			fh.setAuthoritativeBase(base)
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0102666 })
			fake.mu.Lock()
			fake.stored.Attributes.FileMode = 0102600
			fake.mu.Unlock()
			for _, valid := range []uint32{fuse.FATTR_GID | fuse.FATTR_MODE, tc.valid} {
				in := &fuse.SetAttrIn{}
				in.NodeId, in.Valid, in.Gid, in.Mode = fh.inode, valid, 2000, 0o666
				if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
					t.Fatalf("setattr = %v", code)
				}
			}
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("close = %v, want OK", got)
			}
			wantFileOfThreeRecords(t, fh, fake)
			if stored := fake.entry().GetAttributes(); stored.GetGid() != 2000 || stored.GetFileMode()&0o7777 != tc.want {
				t.Fatalf("stored gid %d mode %o, want gid 2000 mode %o", stored.GetGid(), stored.GetFileMode(), tc.want)
			}
		})
	}
}
