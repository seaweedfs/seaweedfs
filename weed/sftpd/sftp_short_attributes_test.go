package sftpd

import (
	"errors"
	"io"
	"testing"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A setstat whose attributes end before all that its flags name is refused
// whole, for a stored file, an open upload and a name that does not exist.
func TestSetstatWithShortAttributes(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/plain":   {Name: "plain", IsDirectory: true},
		"/buckets/plain/f": {Name: "f", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: 1}},
	})
	w, err := fs.newFileWriter(uploadRequest("/plain/open"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer w.(io.Closer).Close()
	const size, uidGid, permissions, times, extended = 0x1, 0x2, 0x4, 0x8, 0x80000000
	for _, name := range []string{"/plain/f", "/plain/open", "/plain/missing"} {
		for _, c := range []struct {
			flags uint32
			attrs []uint32
		}{
			{flags: size},
			{size, []uint32{0}},
			{flags: uidGid},
			{uidGid, []uint32{1}},
			{flags: permissions},
			{flags: times},
			{times, []uint32{1}},
			{permissions | times, []uint32{0100600}},
			{flags: extended},
			{permissions | extended, []uint32{0100600, 1}},
		} {
			if err := fs.dispatchCmd(setstatRequest(t, name, c.flags, c.attrs...)); !errors.Is(err, sftp.ErrSSHFxBadMessage) {
				t.Errorf("setstat of %s with flags %#x and %d words = %v, want %v", name, c.flags, len(c.attrs), err, sftp.ErrSSHFxBadMessage)
			}
		}
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.lastUpdate != nil {
		t.Errorf("stored %v", fake.lastUpdate.Entry)
	}
	if queued := w.(*SeaweedSftpFileWriter).setStats; len(queued) != 0 {
		t.Errorf("queued %v for the open upload", queued)
	}
}
