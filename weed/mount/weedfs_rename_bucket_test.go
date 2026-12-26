//go:build !freebsd

package mount

import (
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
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
	a := wfs.inodeToPath.Lookup("/buckets/a", 1, true, false, 101, true)
	b := wfs.inodeToPath.Lookup("/buckets/b", 1, true, false, 102, true)
	in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: a}, Newdir: b}
	if status := wfs.Rename(make(chan struct{}), in, "f", "f"); status != fuse.Status(syscall.EXDEV) {
		t.Fatalf("rename between buckets: %v, want EXDEV", status)
	}
}
