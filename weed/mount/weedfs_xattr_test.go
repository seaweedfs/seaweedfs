//go:build !freebsd

package mount

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// TestSetXAttrCopiesValueBuffer reproduces the bug from
// https://github.com/seaweedfs/seaweedfs/discussions/9275 where `cp -a`
// of a file with an extended attribute leaves the destination with a
// corrupted value. The root cause is that go-fuse hands SetXAttr a
// `data` slice that aliases the per-request input buffer; when the
// buffer is returned to the pool and reused for another FUSE request,
// any reference still held by entry.Extended sees garbage.
//
// The bug only manifested when the file was open during setxattr (the
// open-fh path defers persistence to flush). We simulate that by
// mutating the caller-supplied buffer after SetXAttr returns.
func TestSetXAttrCopiesValueBuffer(t *testing.T) {
	wfs := newCopyRangeTestWFS()

	path := util.FullPath("/aaa.txt")
	inode := wfs.inodeToPath.Lookup(path, 1, false, false, 0, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
		Name: "aaa.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			Inode:    inode,
		},
	}, 0, 0)
	fh.RememberPath(path)
	// Model a newly copied file whose data has not reached the filer yet;
	// this is the deferred persistence path whose buffer ownership we test.
	fh.dirtyMetadata.Store(true)

	// Caller buffer aliases a pool that the kernel will overwrite on
	// the very next request. SetXAttr must defensively copy.
	buf := []byte("test,in")
	status := wfs.SetXAttr(make(chan struct{}), &fuse.SetXAttrIn{
		InHeader: fuse.InHeader{NodeId: inode},
	}, "user.xtags", buf)
	if status != fuse.OK {
		t.Fatalf("SetXAttr status = %v, want OK", status)
	}

	// Simulate the request buffer being recycled and reused for an
	// unrelated payload.
	for i := range buf {
		buf[i] = 0xff
	}

	dest := make([]byte, 64)
	n, status := wfs.GetXAttr(make(chan struct{}), &fuse.InHeader{NodeId: inode}, "user.xtags", dest)
	if status != fuse.OK {
		t.Fatalf("GetXAttr status = %v, want OK", status)
	}
	if got := string(dest[:n]); got != "test,in" {
		t.Fatalf("GetXAttr value = %q, want %q (buffer aliasing leaked into stored xattr)", got, "test,in")
	}
}

// Incremental backups find a file whose extended attributes changed by its ctime.
func TestXAttrChangeMovesCtime(t *testing.T) {
	for name, change := range map[string]func(*WFS) fuse.Status{"set": staleSetXAttr, "remove": staleRemoveXAttr} {
		for _, open := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s open=%v", name, open), func(t *testing.T) {
				entry := attributeAppendEntry(1)
				entry.Attributes.Ctime = 10
				wfs, fake := staleEntryMount(t, entry, proto.Clone(entry).(*filer_pb.Entry))
				var fh *FileHandle
				if open { // with a write that is not flushed
					fh, _, _, _ = wfs.fhMap.AcquireFileHandle(wfs, 42, proto.Clone(entry).(*filer_pb.Entry), 0, 0)
					fh.RememberPath("/dir/file")
					fh.dirtyMetadata.Store(true)
				}
				if code := change(wfs); code != fuse.OK {
					t.Fatal(code)
				}
				changed := fake.entry
				if open {
					changed = fh.GetEntry().GetEntry()
				}
				if a := changed.Attributes; a.Ctime == 10 || a.Mtime != 10 {
					t.Errorf("ctime %d, mtime %d; want a new ctime and the mtime as it was", a.Ctime, a.Mtime)
				}
			})
		}
	}
}

// A write that comes while the filer stores the attribute has a later ctime, which stays.
func TestAttributeChangeKeepsTheCtimeOfALaterWrite(t *testing.T) {
	later := time.Now().Add(time.Hour).Unix()
	for name, change := range map[string]func(*WFS) fuse.Status{"set": staleSetXAttr, "remove": staleRemoveXAttr, "chmod": func(wfs *WFS) fuse.Status {
		in := &fuse.SetAttrIn{}
		in.NodeId, in.Valid, in.Mode = 42, fuse.FATTR_MODE, 0600
		return wfs.SetAttr(nil, in, &fuse.AttrOut{})
	}} {
		t.Run(name, func(t *testing.T) {
			entry := attributeAppendEntry(1)
			wfs, fake := staleEntryMount(t, entry, proto.Clone(entry).(*filer_pb.Entry))
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, 42, proto.Clone(entry).(*filer_pb.Entry), 0, 0)
			fh.RememberPath("/dir/file")
			fake.beforeUpdate = func(int, *filer_pb.Entry) {
				fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.Ctime = later })
				fh.dirtyMetadata.Store(true)
			}
			if code := change(wfs); code != fuse.OK {
				t.Fatal(code)
			}
			if got := fh.GetEntry().GetEntry().Attributes.Ctime; got != later {
				t.Errorf("ctime %d, want %d of the write", got, later)
			}
		})
	}
}

// The time that a directory shows since a name was made in it is stored with the
// attribute, whose own time hides it.
func TestXAttrKeepsTheTimeOfADirectory(t *testing.T) {
	for name, change := range map[string]func(*WFS) fuse.Status{"set": staleSetXAttr, "remove": staleRemoveXAttr} {
		t.Run(name, func(t *testing.T) {
			entry := attributeAppendEntry(0)
			entry.IsDirectory, entry.Attributes.FileMode = true, uint32(os.ModeDir)|0700
			wfs, fake := staleEntryMount(t, entry, proto.Clone(entry).(*filer_pb.Entry))
			wfs.setDirMtime(42, time.Unix(100, 5))
			if code := change(wfs); code != fuse.OK {
				t.Fatal(code)
			}
			if e := fake.entry.Attributes; e.Mtime != 100 || e.MtimeNs != 5 || e.Ctime <= 100 {
				t.Errorf("stored mtime %d.%d, ctime %d", e.Mtime, e.MtimeNs, e.Ctime)
			}
		})
	}
}
