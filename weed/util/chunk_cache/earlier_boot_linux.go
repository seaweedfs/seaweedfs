package chunk_cache

import (
	"os"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// lockDir waits until no other cache is opening its files in dir. A file is
// unlocked for a moment while it is emptied, and a cache that opened it then
// would lose its index to the one that empties it.
func lockDir(dir string) (unlock func()) {
	d, err := os.Open(dir)
	if err != nil {
		return func() {}
	}
	for {
		err = syscall.Flock(int(d.Fd()), syscall.LOCK_EX)
		if err != syscall.EINTR {
			break
		}
	}
	if err != nil {
		glog.V(1).Infof("chunk cache %s: opens without a lock on the directory: %v", dir, err)
	}
	return func() { d.Close() }
}
