//go:build !freebsd

package mount

import (
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// Another client makes a file in a directory, and this mount renames the directory
// before the event of that is here. The event has the old name, and finds nothing
// there. So the kernel gives up its listing of the directory with the rename.
func TestRenameDropsTheKernelListingOfTheDirectory(t *testing.T) {
	m := newMovedDirTest(t, 0)
	dropped := make(chan uint64, 100)
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(*fuse.Server, uint64, string) fuse.Status { return fuse.OK }
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, off, _ int64) fuse.Status {
		if off == 0 {
			dropped <- inode
		}
		return fuse.OK
	}
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	m.wfs.fuseServer = &fuse.Server{}

	made := m.event("", oldDirName+"/late", &filer_pb.Entry{Name: "late", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 1, Crtime: 1, Inode: 2000}})
	renamedHere(t, m.wfs, oldDirName, newDirName, dirNumber, true)
	made()
	for timeout := time.After(10 * time.Second); ; {
		select {
		case inode := <-dropped:
			if inode == m.dir {
				return
			}
		case <-timeout:
			t.Fatal("the kernel keeps the listing from before the rename")
		}
	}
}
