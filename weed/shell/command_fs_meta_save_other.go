//go:build !linux && !windows

package shell

import (
	"os"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func metaPermissionsChanged(before, after os.FileInfo) bool {
	uid, gid := util.GetFileUidGid(before)
	newUID, newGID := util.GetFileUidGid(after)
	return before.Mode() != after.Mode() || uid != newUID || gid != newGID
}

func publishNewMetaFile(tmp, name string) error {
	return os.Link(tmp, name)
}
