//go:build !linux

package command

import (
	"os"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func sameDownloadMetadata(before, after os.FileInfo) bool {
	uid, gid := util.GetFileUidGid(before)
	newUID, newGID := util.GetFileUidGid(after)
	return uid == newUID && gid == newGID
}

func copyDownloadACL(_, _ *os.File) error {
	return nil
}
