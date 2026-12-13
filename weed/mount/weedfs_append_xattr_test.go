//go:build !freebsd

package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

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
