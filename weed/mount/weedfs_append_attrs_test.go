package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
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
