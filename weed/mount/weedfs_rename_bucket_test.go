//go:build !freebsd

package mount

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func TestInDifferentBuckets(t *testing.T) {
	wfs := &WFS{option: &Option{FilerBucketsPath: "/buckets"}}
	for _, tt := range []struct {
		oldDir, newDir util.FullPath
		want           bool
	}{
		{"/buckets/a", "/buckets/a/b/c", false},
		{"/buckets/a/x", "/buckets/b/x", true},
		{"/buckets/a", "/buckets/ab", true},
		{"/x", "/buckets/a", true},
		{"/buckets/a", "/x", true},
		{"/x", "/bucketsy/a", false},
		{"/buckets", "/buckets", false},
	} {
		if got := wfs.inDifferentBuckets(tt.oldDir, tt.newDir); got != tt.want {
			t.Errorf("inDifferentBuckets(%s, %s) = %v, want %v", tt.oldDir, tt.newDir, got, tt.want)
		}
	}
}

type renameRefusingFiler struct {
	*hardLinkFiler
	asked atomic.Int32
}

func (f *renameRefusingFiler) StreamRenameEntry(*filer_pb.StreamRenameEntryRequest, filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	f.asked.Add(1)
	return errors.New("can not move across collection")
}

func newBucketsTestWFS(t *testing.T) (*WFS, *renameRefusingFiler, map[util.FullPath]uint64) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath, wfs.option.FilerBucketsPath = "/", "/buckets"
	refusing := &renameRefusingFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, refusing)
	inodes := map[util.FullPath]uint64{}
	for i, dir := range []util.FullPath{"/", "/buckets", "/buckets/a", "/buckets/b", "/buckets/sticky"} {
		mode := os.ModeDir | 0777
		if dir == "/buckets/sticky" {
			mode |= 0o1000
		}
		attr := filer.Attr{Mode: mode, Uid: 1, Inode: uint64(100 + i)}
		if dir != "/" {
			if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{FullPath: dir, Attr: attr}, 0); err != nil {
				t.Fatal(err)
			}
			inodes[dir] = wfs.inodeToPath.Lookup(dir, 1, true, false, attr.Inode, true)
		}
		wfs.inodeToPath.MarkChildrenCached(dir)
	}
	for _, file := range []util.FullPath{"/buckets/a/f", "/buckets/sticky/f", "/buckets/f"} {
		if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{FullPath: file, Attr: filer.Attr{Mode: 0666, Uid: 1, Inode: 200}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	return wfs, refusing, inodes
}

func TestRenameBetweenBucketsIsCrossDevice(t *testing.T) {
	wfs, refusing, inodes := newBucketsTestWFS(t)
	for _, tt := range []struct {
		from util.FullPath
		name string
		want fuse.Status
	}{
		{"/buckets/a", "f", fuse.Status(syscall.EXDEV)},
		{"/buckets", "f", fuse.Status(syscall.EXDEV)},
		{"/buckets/a", "missing", fuse.ENOENT},
		// refused before mv has copied anything
		{"/buckets/sticky", "f", fuse.EPERM},
	} {
		in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: inodes[tt.from], Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000}}}, Newdir: inodes["/buckets/b"]}
		if got := wfs.Rename(make(chan struct{}), in, tt.name, tt.name); got != tt.want || got == fuse.OK {
			t.Errorf("rename %s/%s: %v, want %v", tt.from, tt.name, got, tt.want)
		}
	}
	// mv must not copy a whole bucket and delete it
	in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: inodes["/buckets"], Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000}}}, Newdir: inodes["/buckets/b"]}
	if got := wfs.Rename(make(chan struct{}), in, "a", "a"); got == fuse.Status(syscall.EXDEV) || got == fuse.OK || refusing.asked.Load() != 1 {
		t.Errorf("rename of a bucket: %v, filer asked %d times", got, refusing.asked.Load())
	}
}

func TestLinkBetweenBucketsIsCrossDevice(t *testing.T) {
	wfs, refusing, inodes := newBucketsTestWFS(t)
	file := wfs.inodeToPath.Lookup("/buckets/a/f", 1, false, false, 200, true)
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: inodes["/buckets/b"], Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1}}}, Oldnodeid: file}
	if got := wfs.Link(make(chan struct{}), in, "f", &fuse.EntryOut{}); got != fuse.Status(syscall.EXDEV) {
		t.Errorf("link between buckets: %v, want EXDEV", got)
	}
	if entry, _, err := wfs.metaCache.FindEntry(context.Background(), "/buckets/a/f"); err != nil || len(entry.HardLinkId) != 0 || len(refusing.records) != 0 {
		t.Errorf("link between buckets changed the source: %v, %d records", err, len(refusing.records))
	}
}

func TestRenameOntoWriteOnceFile(t *testing.T) {
	wfs, refusing, inodes := newBucketsTestWFS(t)
	wfs.FilerConf = filer.NewFilerConf()
	if err := wfs.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", Worm: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	for i, file := range []util.FullPath{"/buckets/a/new", "/buckets/a/final"} {
		entry := &filer.Entry{FullPath: file, Attr: filer.Attr{Mode: 0666, Uid: 1, Inode: uint64(300 + i)}, WORMEnforcedAtTsNs: int64(i)}
		if err := wfs.metaCache.InsertEntry(context.Background(), entry, 0); err != nil {
			t.Fatal(err)
		}
	}
	in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: inodes["/buckets/a"], Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1}}}, Newdir: inodes["/buckets/a"]}
	if got := wfs.Rename(make(chan struct{}), in, "new", "final"); got != fuse.EPERM || refusing.asked.Load() != 0 {
		t.Errorf("rename over a write-once file: %v, filer asked %d times", got, refusing.asked.Load())
	}
}
