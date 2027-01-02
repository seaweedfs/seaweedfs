package mount

import (
	"sync"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// recordKernelDrops has the test take the names whose lookup the mount tells
// the kernel to drop from here on.
func recordKernelDrops(t *testing.T, wfs *WFS) (dropped func() []string) {
	t.Helper()
	var mu sync.Mutex
	var names []string
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(_ *fuse.Server, _ uint64, name string) fuse.Status {
		mu.Lock()
		defer mu.Unlock()
		names = append(names, name)
		return fuse.OK
	}
	kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	wfs.fuseServer = &fuse.Server{}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), names...)
	}
}
