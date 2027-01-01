package mount

import (
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// shareFileLocks has a WFS that a test has put together share its file locks with
// other mounts, as -dlm does. Its filer is known by then.
func shareFileLocks(wfs *WFS) {
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.posixLocks, wfs.posixOwn = NewPosixLockTable(), posixlock.NewManager()
	wfs.posixHolderTurns, wfs.posixKeyTurns = util.NewLockTable[lockHolder](), util.NewLockTable[string]()
	wfs.posixSid = randomPosixSid()
}
