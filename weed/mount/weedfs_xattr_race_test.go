//go:build !freebsd

package mount

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// raceDuration is how long a reader and a writer run against each other. The
// unguarded map access this covers fails within milliseconds: Go aborts the
// whole process on a concurrent map read and write, and -race reports it.
const raceDuration = 300 * time.Millisecond

// openXAttrRaceHandle opens a file with some extended attributes and no name,
// as an unlinked file that is still open: every operation on it works on the
// handle's own entry and none goes to the filer.
func openXAttrRaceHandle(t *testing.T, content []byte) (*WFS, *FileHandle) {
	t.Helper()
	wfs := newCopyRangeTestWFS()
	const inode = 42
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
		Name:       "x.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: uint64(len(content)), Inode: inode},
		Content:    content,
		Extended: map[string][]byte{
			XATTR_PREFIX + "user.a": []byte("1"),
			XATTR_PREFIX + "user.b": []byte("2"),
		},
	}, 0, 0)
	t.Cleanup(fh.dirtyPages.Destroy)
	fh.dirtyMetadata.Store(true)
	return wfs, fh
}

// runXAttrRace runs one writer and several readers until the time is up.
func runXAttrRace(writer func(i int), readers ...func(i int)) {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, fn := range append([]func(int){writer}, readers...) {
		wg.Add(1)
		go func(fn func(int)) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				fn(i)
			}
		}(fn)
	}
	time.Sleep(raceDuration)
	close(stop)
	wg.Wait()
}

func getXAttrReader(t *testing.T, wfs *WFS, inode uint64, name string) func(int) {
	dest := make([]byte, 64)
	return func(int) {
		n, code := wfs.GetXAttr(nil, &fuse.InHeader{NodeId: inode}, name, dest)
		if code == fuse.OK && n == 0 {
			t.Errorf("GetXAttr(%q) = OK with no bytes", name)
		}
	}
}

func listXAttrReader(wfs *WFS, inode uint64) func(int) {
	dest := make([]byte, 4096)
	return func(int) { wfs.ListXAttr(nil, &fuse.InHeader{NodeId: inode}, dest) }
}

// SetXAttr and RemoveXAttr on an open file change its entry's Extended map in
// place while GetXAttr and ListXAttr read it.
func TestXAttrReadsAgainstSetAndRemoveOnOpenFile(t *testing.T) {
	wfs, fh := openXAttrRaceHandle(t, nil)
	inode := fh.inode
	runXAttrRace(func(i int) {
		// each name is set and then removed, so every removal deletes a key
		name := fmt.Sprintf("user.k%d", (i/2)%64)
		if i%2 == 0 {
			if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: inode}}, name, []byte("v")); code != fuse.OK {
				t.Errorf("SetXAttr(%q) = %v", name, code)
			}
		} else if code := wfs.RemoveXAttr(nil, &fuse.InHeader{NodeId: inode}, name); code != fuse.OK {
			t.Errorf("RemoveXAttr(%q) = %v", name, code)
		}
	}, getXAttrReader(t, wfs, inode, "user.a"), getXAttrReader(t, wfs, inode, "security.capability"), listXAttrReader(wfs, inode))
}

// Truncating an open file to zero removes its S3 encryption attributes from
// the same map.
func TestXAttrReadsAgainstTruncateToZeroOnOpenFile(t *testing.T) {
	wfs, fh := openXAttrRaceHandle(t, []byte("payload"))
	inode := fh.inode
	runXAttrRace(func(int) {
		// put the keys back so that every truncate deletes something
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Extended[s3_constants.AmzServerSideEncryption] = []byte("AES256")
			e.Extended[s3_constants.SeaweedFSSSEIV] = []byte("iv")
		})
		in := &fuse.SetAttrIn{}
		in.NodeId, in.Valid, in.Size = inode, fuse.FATTR_SIZE, 0
		if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
			t.Errorf("truncate = %v", code)
		}
	}, getXAttrReader(t, wfs, inode, "user.a"), listXAttrReader(wfs, inode))
}

// A flush that merged a peer's change gives the handle the merged entry's
// attributes, Extended among them.
func TestXAttrReadsAgainstFlushMergeOnOpenFile(t *testing.T) {
	wfs, fh := openXAttrRaceHandle(t, nil)
	inode := fh.inode
	runXAttrRace(func(i int) {
		merged := &filer_pb.Entry{
			Name:       "x.txt",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: inode},
			Extended: map[string][]byte{
				XATTR_PREFIX + "user.a":                     []byte("1"),
				XATTR_PREFIX + fmt.Sprintf("user.m%d", i%8): []byte("m"),
			},
		}
		fh.rebaseEntry(merged, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}})
	}, getXAttrReader(t, wfs, inode, "user.a"), listXAttrReader(wfs, inode))
}

// The reply carries the value as it was when it was read, in the caller's
// buffer.
func TestGetXAttrReturnsCopyOfOpenFileValue(t *testing.T) {
	wfs, fh := openXAttrRaceHandle(t, nil)
	dest := make([]byte, 8)
	n, code := wfs.GetXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, "user.a", dest)
	if code != fuse.OK || string(dest[:n]) != "1" {
		t.Fatalf("GetXAttr = %q, %v; want \"1\", OK", dest[:n], code)
	}
	dest[0] = 'x'
	if got := fh.entry.Entry.Extended[XATTR_PREFIX+"user.a"]; string(got) != "1" {
		t.Fatalf("the handle's value changed through the caller's buffer: %q", got)
	}
	if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, "user.a", []byte("22")); code != fuse.OK {
		t.Fatalf("SetXAttr = %v", code)
	}
	if n, code = wfs.GetXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, "user.a", dest); code != fuse.OK || string(dest[:n]) != "22" {
		t.Fatalf("GetXAttr after SetXAttr = %q, %v; want \"22\", OK", dest[:n], code)
	}
}
