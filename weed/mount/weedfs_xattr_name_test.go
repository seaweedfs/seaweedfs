//go:build !freebsd

package mount

import (
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// A name that is not valid UTF-8 is refused at once. Accepted, it would make
// the filer calls that save the file fail, and the unwritten data with them.
func TestSetxattrNameNotUTF8KeepsUnwrittenData(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	in := &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}
	if code := wfs.SetXAttr(nil, in, "user.name\xe9", []byte("v")); code != fuse.Status(syscall.EILSEQ) {
		t.Errorf("fsetxattr = %v, want EILSEQ", code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}
