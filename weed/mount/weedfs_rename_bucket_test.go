//go:build !freebsd

package mount

import (
	"context"
	"os"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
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

func TestRenameBetweenBucketsIsCrossDevice(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath, wfs.option.FilerBucketsPath = "/", "/buckets"
	startFakeFiler(t, wfs, &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}})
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
	for _, file := range []util.FullPath{"/buckets/a/f", "/buckets/sticky/f"} {
		if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{FullPath: file, Attr: filer.Attr{Mode: 0666, Uid: 1, Inode: 200}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		from util.FullPath
		name string
		want fuse.Status
	}{
		{"/buckets/a", "f", fuse.Status(syscall.EXDEV)},
		{"/buckets/a", "missing", fuse.ENOENT},
		// refused before mv has copied anything
		{"/buckets/sticky", "f", fuse.EPERM},
	} {
		in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: inodes[tt.from], Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000}}}, Newdir: inodes["/buckets/b"]}
		if got := wfs.Rename(make(chan struct{}), in, tt.name, tt.name); got != tt.want || got == fuse.OK {
			t.Errorf("rename %s/%s: %v, want %v", tt.from, tt.name, got, tt.want)
		}
	}
}
